use std::{
    collections::{BTreeMap, BTreeSet},
    ops::RangeInclusive,
};

#[cfg(feature = "runtime-metrics")]
use crate::runtime_metrics::record_runtime_method_elapsed;
use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogOrderKind, CatalogResult, KvBatch,
    OrderedCatalogKv, RangeDirection, RangeItem, SchemaId, TableId,
    inline_data::inline_payloads_between,
    keys::{
        inline_row_deletion_key, inline_row_deletion_prefix, inline_row_deletion_scan_end,
        inline_row_deletion_scan_start, inline_table_change_key, prefix_end,
    },
    runtime_metrics::RuntimeMetricStage,
    table_rows::{decode_varint, encode_varint},
};

/// A deletion entry takes no more runs once its value has this many bytes. The
/// value then stays well below the size limit of a value.
const DELETION_ENTRY_BYTES: usize = 32_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InlineRowChangeKind {
    Inserted,
    Deleted,
}

impl InlineRowChangeKind {
    #[must_use]
    pub const fn code(self) -> u8 {
        match self {
            Self::Inserted => b'i',
            Self::Deleted => b'd',
        }
    }

    pub fn from_code(code: u8) -> CatalogResult<Self> {
        match code {
            b'i' => Ok(Self::Inserted),
            b'd' => Ok(Self::Deleted),
            _ => Err(CatalogError::InvalidKey(format!(
                "unknown inline row change kind 0x{code:02x}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineRowChange {
    pub table_id: TableId,
    pub schema_id: SchemaId,
    pub order: CatalogOrderId,
    pub kind: InlineRowChangeKind,
    pub row_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineRowPayloadChange {
    pub change: InlineRowChange,
    pub payload: Vec<u8>,
}

/// Records that the table received the rows of `payload`. The rows themselves
/// are read from the payload.
pub(crate) fn stage_inline_insertion(
    batch: &mut KvBatch,
    catalog: CatalogId,
    table_id: TableId,
    order: CatalogOrderId,
    payload: &[u8],
) -> CatalogResult<()> {
    if !optional_inline_payload_rows(payload)?.is_empty() {
        stage_inline_table_change(
            batch,
            catalog,
            table_id,
            order,
            InlineRowChangeKind::Inserted,
        );
    }
    Ok(())
}

pub(crate) fn optional_inline_payload_rows(payload: &[u8]) -> CatalogResult<Vec<(u64, Vec<u8>)>> {
    match inline_payload_rows(payload) {
        Ok(rows) => Ok(rows),
        Err(CatalogError::Decode(message))
            if message.starts_with("inline payload is not utf-8")
                || message.starts_with("inline payload row has invalid shape") =>
        {
            Ok(Vec::new())
        }
        Err(error) => Err(error),
    }
}

pub(crate) fn inline_payload_rows(payload: &[u8]) -> CatalogResult<Vec<(u64, Vec<u8>)>> {
    inline_payload_text(payload)?
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| Ok((inline_row_id(line)?, line.as_bytes().to_vec())))
        .collect()
}

pub(crate) fn stage_inline_row_deletions(
    batch: &mut KvBatch,
    catalog: CatalogId,
    table_id: TableId,
    schema_id: SchemaId,
    order: CatalogOrderId,
    row_ids: &BTreeSet<u64>,
) {
    if row_ids.is_empty() {
        return;
    }
    stage_inline_table_change(
        batch,
        catalog,
        table_id,
        order,
        InlineRowChangeKind::Deleted,
    );
    for (first_row_id, value) in inline_row_deletion_entries(row_ids) {
        batch.put(
            inline_row_deletion_key(catalog, table_id, schema_id, order, first_row_id),
            value,
        );
    }
}

/// The ranges of consecutive ids among `row_ids`.
pub(crate) fn consecutive_row_ids(row_ids: &BTreeSet<u64>) -> Vec<RangeInclusive<u64>> {
    let mut runs = Vec::<RangeInclusive<u64>>::new();
    for row_id in row_ids {
        match runs.last_mut() {
            Some(run) if run.end().checked_add(1) == Some(*row_id) => {
                *run = *run.start()..=*row_id;
            }
            _ => runs.push(*row_id..=*row_id),
        }
    }
    runs
}

/// The entries that record the deletion of `row_ids`: the first row id of each
/// entry, for its key, and its value. A value holds the length of the first run
/// of consecutive ids, then for each further run the number of ids skipped
/// before it and its length.
pub(crate) fn inline_row_deletion_entries(row_ids: &BTreeSet<u64>) -> Vec<(u64, Vec<u8>)> {
    let mut entries = Vec::<(u64, Vec<u8>)>::new();
    let mut previous_end = None;
    for run in consecutive_row_ids(row_ids) {
        let length = (run.end() - run.start()).saturating_add(1);
        match (entries.last_mut(), previous_end) {
            (Some((_, value)), Some(end)) if value.len() < DELETION_ENTRY_BYTES => {
                encode_varint(value, run.start() - end - 1);
                encode_varint(value, length);
            }
            _ => {
                let mut value = Vec::new();
                encode_varint(&mut value, length);
                entries.push((*run.start(), value));
            }
        }
        previous_end = Some(*run.end());
    }
    entries
}

pub(crate) fn stage_inline_table_change(
    batch: &mut KvBatch,
    catalog: CatalogId,
    table_id: TableId,
    order: CatalogOrderId,
    kind: InlineRowChangeKind,
) {
    batch.put(
        inline_table_change_key(catalog, order, kind, table_id),
        Vec::new(),
    );
}

pub fn list_inline_row_deletions(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    schema_id: SchemaId,
    start_order: CatalogOrderId,
    end_order: CatalogOrderId,
) -> CatalogResult<Vec<InlineRowChange>> {
    let started = RuntimeMetricStage::start();
    reject_reversed_range(start_order, end_order)?;
    let prefix = inline_row_deletion_prefix(catalog, table_id, schema_id);
    let order_kind = if start_order.kind() == end_order.kind() {
        end_order.kind()
    } else {
        CatalogOrderKind::UuidV7
    };
    let mut changes = Vec::new();
    for item in kv.scan_range(
        &inline_row_deletion_scan_start(catalog, table_id, schema_id, start_order),
        &inline_row_deletion_scan_end(catalog, table_id, schema_id, end_order),
        RangeDirection::Forward,
        usize::MAX,
    )? {
        let deletion = InlineRowDeletion::decode(&prefix, &item, order_kind)?;
        changes.extend(
            deletion
                .runs
                .into_iter()
                .flatten()
                .map(|row_id| InlineRowChange {
                    table_id,
                    schema_id,
                    order: deletion.order,
                    kind: InlineRowChangeKind::Deleted,
                    row_id,
                }),
        );
    }
    record_runtime_method_stage(
        "method.inline_change_feed.list_inline_row_deletions",
        started,
    );
    Ok(changes)
}

fn reject_reversed_range(
    start_order: CatalogOrderId,
    end_order: CatalogOrderId,
) -> CatalogResult<()> {
    if end_order < start_order {
        return Err(CatalogError::InvalidMutation(
            "inline change-feed end order cannot precede start order".to_owned(),
        ));
    }
    Ok(())
}

/// Whether a commit after `start_order` deleted inline rows of this schema.
pub(crate) fn has_inline_row_deletion_after(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    schema_id: SchemaId,
    start_order: CatalogOrderId,
) -> CatalogResult<bool> {
    let prefix = inline_row_deletion_prefix(catalog, table_id, schema_id);
    let last_change = kv.scan_range(&prefix, &prefix_end(&prefix), RangeDirection::Reverse, 1)?;
    let Some(item) = last_change.first() else {
        return Ok(false);
    };
    InlineRowDeletion::decode(&prefix, item, start_order.kind())
        .map(|deletion| deletion.order > start_order)
}

pub fn list_inline_row_payload_changes(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    schema_id: SchemaId,
    start_order: CatalogOrderId,
    end_order: CatalogOrderId,
    kind: InlineRowChangeKind,
) -> CatalogResult<Vec<InlineRowPayloadChange>> {
    let started = RuntimeMetricStage::start();
    reject_reversed_range(start_order, end_order)?;
    let rows = match kind {
        InlineRowChangeKind::Inserted => {
            inserted_rows(kv, catalog, table_id, schema_id, start_order..=end_order)?
        }
        InlineRowChangeKind::Deleted => {
            deleted_rows(kv, catalog, table_id, schema_id, start_order..=end_order)?
        }
    };
    crate::file_history::FileHistory::load(kv, catalog, end_order)?
        .reject_reclaimed_rows(kv, catalog, table_id)?;
    crate::file_history::reject_rows_removed_since_pin(kv, catalog, table_id, start_order)?;
    record_runtime_method_stage(
        "method.inline_change_feed.list_inline_row_payload_changes",
        started,
    );
    Ok(rows)
}

/// The rows inserted at the orders of the feed that are still inline at its
/// end. A flush moved the others to data files.
fn inserted_rows(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    schema_id: SchemaId,
    feed: RangeInclusive<CatalogOrderId>,
) -> CatalogResult<Vec<InlineRowPayloadChange>> {
    let mut changes = Vec::new();
    for (order, payload) in inline_payloads_between(kv, catalog, table_id, schema_id, feed)? {
        for (row_id, mut payload) in inline_payload_rows(&payload)? {
            payload.push(b'\n');
            changes.push(InlineRowPayloadChange {
                change: InlineRowChange {
                    table_id,
                    schema_id,
                    order,
                    kind: InlineRowChangeKind::Inserted,
                    row_id,
                },
                payload,
            });
        }
    }
    changes.sort_by_key(|row| (row.change.order, row.change.row_id));
    Ok(changes)
}

/// The rows deleted at the orders of the feed, with their last values. A row
/// that a flush moved to data and delete files is not among them.
fn deleted_rows(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    schema_id: SchemaId,
    feed: RangeInclusive<CatalogOrderId>,
) -> CatalogResult<Vec<InlineRowPayloadChange>> {
    let (start_order, end_order) = feed.into_inner();
    let deletions =
        list_inline_row_deletions(kv, catalog, table_id, schema_id, start_order, end_order)?;
    if deletions.is_empty() {
        return Ok(Vec::new());
    }
    let deleted_ids = deletions
        .iter()
        .map(|change| change.row_id)
        .collect::<BTreeSet<_>>();
    let oldest = CatalogOrderId::from_bytes(end_order.kind(), [0; CatalogOrderId::LEN]);
    let mut versions = BTreeMap::<(u64, CatalogOrderId), Vec<u8>>::new();
    for (order, payload) in
        inline_payloads_between(kv, catalog, table_id, schema_id, oldest..=end_order)?
    {
        for (row_id, mut payload) in inline_payload_rows(&payload)? {
            if deleted_ids.contains(&row_id) {
                payload.push(b'\n');
                versions.insert((row_id, order), payload);
            }
        }
    }
    Ok(deletions
        .into_iter()
        .filter_map(|change| {
            versions
                .range((change.row_id, oldest)..(change.row_id, change.order))
                .next_back()
                .map(|(_, payload)| payload.clone())
                .map(|payload| InlineRowPayloadChange { change, payload })
        })
        .collect())
}

fn inline_payload_text(payload: &[u8]) -> CatalogResult<&str> {
    std::str::from_utf8(payload)
        .map_err(|error| CatalogError::Decode(format!("inline payload is not utf-8: {error}")))
}

pub(crate) fn inline_row_id(line: &str) -> CatalogResult<u64> {
    let fields = line.split('\t').collect::<Vec<_>>();
    match fields.as_slice() {
        ["row", row_id, ..] => row_id.parse::<u64>().map_err(|error| {
            CatalogError::Decode(format!("inline row id {row_id} is invalid: {error}"))
        }),
        _ => Err(CatalogError::Decode(format!(
            "inline payload row has invalid shape: {line}"
        ))),
    }
}

/// The inline rows of one deletion entry, as runs of consecutive ids.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InlineRowDeletion {
    pub(crate) order: CatalogOrderId,
    pub(crate) runs: Vec<RangeInclusive<u64>>,
}

impl InlineRowDeletion {
    pub(crate) fn decode(
        prefix: &[u8],
        item: &RangeItem,
        order_kind: CatalogOrderKind,
    ) -> CatalogResult<Self> {
        let invalid =
            |reason: &str| CatalogError::InvalidKey(format!("inline row deletion key {reason}"));
        let tail = item
            .key
            .strip_prefix(prefix)
            .ok_or_else(|| invalid("has the wrong prefix"))?;
        let (order, tail) = tail
            .split_first_chunk::<{ CatalogOrderId::LEN }>()
            .ok_or_else(|| invalid("has a truncated order"))?;
        let first_row_id = tail
            .strip_prefix(b"/")
            .and_then(|row_id| row_id.try_into().ok())
            .map(u64::from_be_bytes)
            .ok_or_else(|| invalid("has an invalid row id"))?;
        Ok(Self {
            order: CatalogOrderId::from_bytes(order_kind, *order),
            runs: decode_deletion_runs(first_row_id, &item.value)?,
        })
    }
}

pub(crate) fn decode_deletion_runs(
    first_row_id: u64,
    value: &[u8],
) -> CatalogResult<Vec<RangeInclusive<u64>>> {
    let exceeded = || CatalogError::Decode("inline row deletion exceeds the row ids".to_owned());
    let mut runs = Vec::new();
    let mut offset = 0;
    let mut start = first_row_id;
    loop {
        let length = decode_varint(value, &mut offset, "inline row deletion length")?;
        let extent = length.checked_sub(1).ok_or_else(|| {
            CatalogError::Decode("inline row deletion has an empty run".to_owned())
        })?;
        let end = start.checked_add(extent).ok_or_else(exceeded)?;
        runs.push(start..=end);
        if offset == value.len() {
            return Ok(runs);
        }
        let skipped = decode_varint(value, &mut offset, "inline row deletion gap")?;
        start = end
            .checked_add(1)
            .and_then(|next| next.checked_add(skipped))
            .ok_or_else(exceeded)?;
    }
}

#[cfg(feature = "runtime-metrics")]
fn record_runtime_method_stage(operation: &str, started: RuntimeMetricStage) {
    record_runtime_method_elapsed(operation, started.elapsed_micros());
}

#[cfg(not(feature = "runtime-metrics"))]
#[inline]
fn record_runtime_method_stage(_operation: &str, _started: RuntimeMetricStage) {}

#[cfg(test)]
#[path = "inline_change_feed_tests.rs"]
mod inline_change_feed_tests;
