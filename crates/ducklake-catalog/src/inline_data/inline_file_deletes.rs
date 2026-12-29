use std::collections::{BTreeMap, BTreeSet};

#[cfg(feature = "runtime-metrics")]
use crate::runtime_metrics::record_runtime_method_elapsed;
use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogOrderKind, CatalogResult, DataFileId,
    InlineTableFlush, KvBatch, MutableCatalogKv, OrderedCatalogKv, RangeDirection, RangeItem,
    TableId, ValidityWindow,
    conflict_watermarks::stage_max_file_id_watermark,
    inline_change_feed::{decode_deletion_runs, inline_row_deletion_entries},
    keys::{
        KeyFamily, family_prefix, inline_file_deletion_file_prefix, inline_file_deletion_key,
        inline_file_deletion_table_prefix,
    },
    rows::{STORED_ORDER_LEN, decode_stored_order, encode_stored_order},
    runtime_metrics::RuntimeMetricStage,
    store::{
        latest_snapshot, snapshot_by_raw_sequence, snapshot_row_for_next_sequence, stage_snapshot,
    },
};

const MAX_FILE_SCOPED_INLINE_DELETION_PREFIX_SCANS: usize = 8;

#[cfg(feature = "runtime-metrics")]
fn record_inline_file_deletes_stage(operation: &'static str, started: RuntimeMetricStage) {
    record_runtime_method_elapsed(operation, started.elapsed_micros());
}

#[cfg(not(feature = "runtime-metrics"))]
#[inline]
fn record_inline_file_deletes_stage(_operation: &'static str, _started: RuntimeMetricStage) {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineFileDeletionRow {
    pub table_id: TableId,
    pub data_file_id: DataFileId,
    pub row_id: u64,
    pub validity: ValidityWindow,
}

impl InlineFileDeletionRow {
    #[must_use]
    pub const fn new(
        table_id: TableId,
        data_file_id: DataFileId,
        row_id: u64,
        begin_order: CatalogOrderId,
    ) -> Self {
        Self {
            table_id,
            data_file_id,
            row_id,
            validity: ValidityWindow::new(begin_order, None),
        }
    }
}

/// The stored form of rows that one commit deleted from a data file. They end
/// together, so runs of row ids share one key and one validity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InlineFileDeletionEntry {
    pub(crate) table_id: TableId,
    pub(crate) data_file_id: DataFileId,
    pub(crate) validity: ValidityWindow,
    first_row_id: u64,
    runs: Vec<u8>,
}

impl InlineFileDeletionEntry {
    const VERSION: u8 = 3;
    const HEADER_LEN: usize = 1 + STORED_ORDER_LEN + 1 + STORED_ORDER_LEN;
    #[cfg(feature = "foundationdb")]
    pub(crate) const END_ORDER_BYTES_OFFSET: usize = 1 + STORED_ORDER_LEN + 1 + 1;

    /// Packs rows. The same rows of a commit always give the same entries.
    pub(crate) fn from_rows(rows: &[InlineFileDeletionRow]) -> Vec<Self> {
        let mut grouped = BTreeMap::<_, BTreeSet<u64>>::new();
        for row in rows {
            let ValidityWindow {
                begin_order,
                end_order,
            } = row.validity;
            grouped
                .entry((row.table_id, row.data_file_id, begin_order, end_order))
                .or_default()
                .insert(row.row_id);
        }
        grouped
            .into_iter()
            .flat_map(
                |((table_id, data_file_id, begin_order, end_order), row_ids)| {
                    inline_row_deletion_entries(&row_ids).into_iter().map(
                        move |(first_row_id, runs)| Self {
                            table_id,
                            data_file_id,
                            validity: ValidityWindow::new(begin_order, end_order),
                            first_row_id,
                            runs,
                        },
                    )
                },
            )
            .collect()
    }

    pub(crate) fn key(&self, catalog: CatalogId) -> Vec<u8> {
        inline_file_deletion_key(
            catalog,
            self.table_id,
            self.data_file_id,
            self.validity.begin_order,
            self.first_row_id,
        )
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(Self::HEADER_LEN + self.runs.len());
        out.push(Self::VERSION);
        encode_stored_order(&mut out, self.validity.begin_order);
        out.push(u8::from(self.validity.end_order.is_some()));
        encode_stored_order(
            &mut out,
            self.validity
                .end_order
                .unwrap_or_else(|| CatalogOrderId::uuid_v7(0)),
        );
        out.extend_from_slice(&self.runs);
        out
    }

    pub(crate) fn decode(catalog: CatalogId, item: &RangeItem) -> CatalogResult<Self> {
        let invalid =
            |reason: &str| CatalogError::Decode(format!("inline file deletion entry {reason}"));
        let (header, runs) = item
            .value
            .split_first_chunk::<{ Self::HEADER_LEN }>()
            .ok_or_else(|| invalid("is truncated"))?;
        if header[0] != Self::VERSION {
            return Err(invalid(&format!("has unsupported version {}", header[0])));
        }
        let (begin, end) = header[1..].split_at(STORED_ORDER_LEN);
        let end_order = match end[0] {
            0 => None,
            1 => Some(decode_stored_order(&end[1..], "inline deletion end order")?),
            flag => return Err(invalid(&format!("has unsupported end flag {flag}"))),
        };
        let begin_order = decode_stored_order(begin, "inline deletion begin order")?;
        let (table_id, data_file_id, begin_order, first_row_id) =
            decode_entry_key(catalog, &item.key, begin_order)
                .ok_or_else(|| invalid("has an invalid key"))?;
        Ok(Self {
            table_id,
            data_file_id,
            validity: ValidityWindow::new(begin_order, end_order),
            first_row_id,
            runs: runs.to_vec(),
        })
    }

    pub(crate) fn rows(&self) -> CatalogResult<impl Iterator<Item = InlineFileDeletionRow>> {
        let (table_id, data_file_id, validity) = (self.table_id, self.data_file_id, self.validity);
        Ok(decode_deletion_runs(self.first_row_id, &self.runs)?
            .into_iter()
            .flatten()
            .map(move |row_id| InlineFileDeletionRow {
                table_id,
                data_file_id,
                row_id,
                validity,
            }))
    }
}

/// The table, file, begin order and first row id of an entry key. The key has
/// the order that the commit got; the value only tells its kind.
fn decode_entry_key(
    catalog: CatalogId,
    key: &[u8],
    value_order: CatalogOrderId,
) -> Option<(TableId, DataFileId, CatalogOrderId, u64)> {
    let tail =
        key.strip_prefix(family_prefix(catalog, KeyFamily::InlineFileDeletion).as_slice())?;
    let (table_id, tail) = tail.split_first_chunk::<8>()?;
    let (data_file_id, tail) = tail.strip_prefix(b"/")?.split_first_chunk::<8>()?;
    let (order, tail) = tail
        .strip_prefix(b"/")?
        .split_first_chunk::<{ CatalogOrderId::LEN }>()?;
    let first_row_id = tail.strip_prefix(b"/")?.try_into().ok()?;
    let kind = if value_order.as_bytes() == *order {
        value_order.kind()
    } else {
        CatalogOrderKind::FdbVersionstamp
    };
    Some((
        TableId(u64::from_be_bytes(*table_id)),
        DataFileId(u64::from_be_bytes(*data_file_id)),
        CatalogOrderId::from_bytes(kind, *order),
        u64::from_be_bytes(first_row_id),
    ))
}

/// The deletions under a key prefix, by table, file and row.
pub(crate) fn scan_inline_file_deletions(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    prefix: &[u8],
) -> CatalogResult<Vec<InlineFileDeletionRow>> {
    let mut rows = Vec::new();
    for item in kv.scan_prefix(prefix, RangeDirection::Forward, usize::MAX)? {
        rows.extend(InlineFileDeletionEntry::decode(catalog, &item)?.rows()?);
    }
    rows.sort_by_key(|row| {
        (
            row.table_id,
            row.data_file_id,
            row.row_id,
            row.validity.begin_order,
        )
    });
    Ok(rows)
}

pub fn commit_inline_file_deletions(
    kv: &mut impl MutableCatalogKv,
    catalog: CatalogId,
    mut rows: Vec<InlineFileDeletionRow>,
) -> CatalogResult<Vec<InlineFileDeletionRow>> {
    if rows.is_empty() {
        return Ok(rows);
    }
    let latest = latest_snapshot(kv, catalog)?;
    let order = kv.generated_order_id()?;
    let snapshot = snapshot_row_for_next_sequence(latest, order);
    let mut batch = KvBatch::new();
    stage_snapshot(&mut batch, catalog, &snapshot);
    for row in &mut rows {
        row.validity = ValidityWindow::new(order, None);
    }
    stage_inline_file_deletions(&mut batch, catalog, &rows);
    stage_max_file_id_watermark(kv, &mut batch, catalog, snapshot.sequence.0)?;
    kv.commit(batch)?;
    crate::store::invalidate_runtime_read_context(catalog);
    Ok(rows)
}

pub fn list_inline_file_deletions_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    snapshot_order: CatalogOrderId,
) -> CatalogResult<BTreeMap<DataFileId, BTreeSet<u64>>> {
    let started = RuntimeMetricStage::start();
    let mut grouped = BTreeMap::<DataFileId, BTreeSet<u64>>::new();
    for row in list_inline_file_deletion_rows_for_table_at(kv, catalog, table_id, snapshot_order)? {
        grouped
            .entry(row.data_file_id)
            .or_default()
            .insert(row.row_id);
    }
    record_inline_file_deletes_stage(
        "method.inline_file_deletes.list_inline_file_deletions_at",
        started,
    );
    Ok(grouped)
}

pub(crate) fn list_inline_file_deletions_for_data_files_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    snapshot_order: CatalogOrderId,
    data_file_ids: &BTreeSet<DataFileId>,
) -> CatalogResult<BTreeMap<DataFileId, BTreeSet<u64>>> {
    if data_file_ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    let mut grouped = BTreeMap::<DataFileId, BTreeSet<u64>>::new();
    for row in list_inline_file_deletion_rows_for_data_files_at(
        kv,
        catalog,
        table_id,
        snapshot_order,
        data_file_ids,
    )? {
        grouped
            .entry(row.data_file_id)
            .or_default()
            .insert(row.row_id);
    }
    Ok(grouped)
}

fn list_inline_file_deletion_rows_for_data_files_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    snapshot_order: CatalogOrderId,
    data_file_ids: &BTreeSet<DataFileId>,
) -> CatalogResult<Vec<InlineFileDeletionRow>> {
    if data_file_ids.is_empty() {
        return Ok(Vec::new());
    }
    if data_file_ids.len() > MAX_FILE_SCOPED_INLINE_DELETION_PREFIX_SCANS {
        return Ok(list_inline_file_deletion_rows_for_table_at(
            kv,
            catalog,
            table_id,
            snapshot_order,
        )?
        .into_iter()
        .filter(|row| data_file_ids.contains(&row.data_file_id))
        .collect());
    }
    let mut rows = Vec::new();
    for data_file_id in data_file_ids {
        rows.extend(list_inline_file_deletion_rows_for_data_file_at_uncached(
            kv,
            catalog,
            table_id,
            *data_file_id,
            snapshot_order,
        )?);
    }
    rows.sort_by_key(|row| (row.data_file_id, row.row_id, row.validity.begin_order));
    Ok(rows)
}

pub(crate) fn list_inline_file_deletion_rows_for_table_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    snapshot_order: CatalogOrderId,
) -> CatalogResult<Vec<InlineFileDeletionRow>> {
    list_inline_file_deletion_rows_for_table_at_uncached(kv, catalog, table_id, snapshot_order)
}

pub(crate) fn list_inline_file_deletion_rows_for_table_at_uncached(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    snapshot_order: CatalogOrderId,
) -> CatalogResult<Vec<InlineFileDeletionRow>> {
    Ok(
        list_all_inline_file_deletion_rows_for_table_uncached(kv, catalog, table_id)?
            .into_iter()
            .filter(|row| row.validity.is_visible_at(snapshot_order))
            .collect(),
    )
}

pub(crate) fn list_all_inline_file_deletion_rows_for_table_uncached(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
) -> CatalogResult<Vec<InlineFileDeletionRow>> {
    let started = RuntimeMetricStage::start();
    let result = scan_inline_file_deletions(
        kv,
        catalog,
        &inline_file_deletion_table_prefix(catalog, table_id),
    )?;
    record_inline_file_deletes_stage("method.inline_file_deletes.list_rows_for_table_at", started);
    Ok(result)
}

pub(crate) fn list_inline_file_deletion_rows_for_data_file_at_uncached(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    data_file_id: DataFileId,
    snapshot_order: CatalogOrderId,
) -> CatalogResult<Vec<InlineFileDeletionRow>> {
    let mut rows = scan_inline_file_deletions(
        kv,
        catalog,
        &inline_file_deletion_file_prefix(catalog, table_id, data_file_id),
    )?;
    rows.retain(|row| row.validity.is_visible_at(snapshot_order));
    Ok(rows)
}

pub(crate) fn inline_file_deletion_rows_for_flush(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    flush: InlineTableFlush,
) -> CatalogResult<Vec<InlineFileDeletionRow>> {
    let started = RuntimeMetricStage::start();
    let Some(flush_snapshot) =
        snapshot_by_raw_sequence(kv, catalog, flush.flush_snapshot_sequence)?
    else {
        return Err(CatalogError::InvalidMutation(format!(
            "inline file deletion flush references missing snapshot {}",
            flush.flush_snapshot_sequence
        )));
    };
    let rows = list_inline_file_deletion_rows_for_table_at(
        kv,
        catalog,
        flush.table_id,
        flush_snapshot.order,
    )?;
    record_inline_file_deletes_stage("method.inline_file_deletes.rows_for_flush", started);
    Ok(rows)
}

pub(crate) fn stage_flush_inline_file_deletions(
    kv: &impl OrderedCatalogKv,
    batch: &mut KvBatch,
    catalog: CatalogId,
    flush: InlineTableFlush,
    end_order: CatalogOrderId,
) -> CatalogResult<usize> {
    let started = RuntimeMetricStage::start();
    let mut rows = inline_file_deletion_rows_for_flush(kv, catalog, flush)?;
    for row in &mut rows {
        row.validity.end_order = Some(end_order);
    }
    stage_inline_file_deletions(batch, catalog, &rows);
    record_inline_file_deletes_stage("method.inline_file_deletes.stage_flush", started);
    Ok(rows.len())
}

pub fn list_inline_file_deletions_between(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    start_order: CatalogOrderId,
    end_order: CatalogOrderId,
) -> CatalogResult<Vec<InlineFileDeletionRow>> {
    let started = RuntimeMetricStage::start();
    let mut rows = scan_inline_file_deletions(
        kv,
        catalog,
        &inline_file_deletion_table_prefix(catalog, table_id),
    )?;
    rows.retain(|row| (start_order..=end_order).contains(&row.validity.begin_order));
    rows.sort_by_key(|row| (row.validity.begin_order, row.data_file_id, row.row_id));
    record_inline_file_deletes_stage("method.inline_file_deletes.list_between", started);
    Ok(rows)
}

pub(crate) fn inline_file_deletion_changed_table_ids_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    order: CatalogOrderId,
) -> CatalogResult<BTreeSet<TableId>> {
    let mut tables = BTreeSet::new();
    for item in kv.scan_prefix(
        &family_prefix(catalog, KeyFamily::InlineFileDeletion),
        RangeDirection::Forward,
        usize::MAX,
    )? {
        let entry = InlineFileDeletionEntry::decode(catalog, &item)?;
        if entry.validity.begin_order == order {
            tables.insert(entry.table_id);
        }
    }
    Ok(tables)
}

pub(crate) fn stage_inline_file_deletions(
    batch: &mut KvBatch,
    catalog: CatalogId,
    rows: &[InlineFileDeletionRow],
) {
    for entry in InlineFileDeletionEntry::from_rows(rows) {
        batch.put(entry.key(catalog), entry.encode());
    }
}

#[cfg(test)]
#[path = "inline_file_deletes_tests.rs"]
mod inline_file_deletes_tests;
