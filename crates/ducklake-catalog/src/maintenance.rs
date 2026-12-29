use std::collections::{BTreeMap, BTreeSet};

use crate::{
    CatalogId, CatalogOrderId, CatalogResult, DataFileId, DataFileRow, DeleteFileId, DeleteFileRow,
    KvBatch, MutableCatalogKv, OrderedCatalogKv, RangeDirection, SchemaId, SnapshotRow, TableId,
    file_history::{reclaimed_history_entry, reclaimed_history_value},
    file_partitions::delete_partition_values_for_data_file,
    file_stats::remove_cached_file_column_stats_for_data_file,
    inline_data::{
        InlineTableChunkRow, decode_inline_flush_watermark, decode_inline_table_item,
        inline_table_payload_prefix, inline_table_prefix,
    },
    keys::{
        InlineFlushWatermarkKey, KeyFamily, current_data_file_key, current_table_row_key,
        data_file_begin_key, data_file_end_key, data_file_key, delete_file_end_key,
        delete_file_key, delete_file_timeline_key, delete_file_timeline_order_from_key,
        delete_file_timeline_prefix, family_prefix, order_delete_file_change_key,
        scheduled_data_file_cleanup_key, scheduled_data_file_cleanup_prefix,
        scheduled_delete_file_cleanup_key, scheduled_delete_file_cleanup_prefix,
        table_delete_file_change_key, table_object_prefix, table_visibility_key,
    },
    rows::current_timestamp_micros,
    snapshot_expiry::ExpiryHistory,
    store::{invalidate_runtime_read_context, load_snapshots},
    table_store::list_table_rows,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteFileCleanupRow {
    pub delete_file: DeleteFileRow,
    pub table_id: TableId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledDataFileCleanupRow {
    pub data_file: DataFileRow,
    pub schedule_start_micros: i64,
    pub cleanup_kind: ScheduledDataFileCleanupKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduledDataFileCleanupKind {
    UnreachableOnly,
    CompactionReplacement,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledDeleteFileCleanupRow {
    pub delete_file: DeleteFileRow,
    pub table_id: TableId,
    pub schedule_start_micros: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeleteFilePhysicalCleanupDecision {
    NotCleanupCandidate,
    CleanupCandidateStillNeededByRetainedSnapshot,
    SafeToRemove,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct InlineTableCleanupId {
    pub table_id: TableId,
    pub schema_id: SchemaId,
    pub begin_order: CatalogOrderId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineTableCleanupRow {
    pub id: InlineTableCleanupId,
    pub chunk_count: usize,
}

/// Files that no longer belong to the catalog, as far as snapshots go.
pub(crate) struct RemovableFiles {
    pub(crate) data_files: Vec<Removable<DataFileRow>>,
    pub(crate) delete_files: Vec<Removable<DeleteFileCleanupRow>>,
}

pub(crate) struct Removable<T> {
    pub(crate) file: T,
    /// When the last snapshot that used the file expired, or when a merge
    /// replaced the file.
    pub(crate) unused_since_micros: i64,
    /// Whether a retained snapshot still lists the file, although a merged file
    /// answers it.
    pub(crate) is_listed: bool,
}

pub(crate) fn list_removable_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<RemovableFiles> {
    let read_ahead = kv.read_ahead(&[
        scheduled_data_file_cleanup_prefix(catalog),
        scheduled_delete_file_cleanup_prefix(catalog),
        family_prefix(catalog, KeyFamily::EndOrder),
        crate::keys::snapshot_timestamp_prefix(catalog),
        crate::snapshot_expiry::expired_run_prefix(catalog),
    ])?;
    let kv = read_ahead.as_ref().unwrap_or(kv);
    let schedules = scheduled_data_files(kv, catalog)?;
    let mut data_file_ids = schedules.keys().copied().collect::<BTreeSet<_>>();
    let mut delete_file_tables = scheduled_delete_files(kv, catalog)?;
    for item in kv.scan_prefix(
        &family_prefix(catalog, KeyFamily::EndOrder),
        RangeDirection::Forward,
        usize::MAX,
    )? {
        match decode_end_order_entry(catalog, &item.key)? {
            Some(EndOrderEntry::DataFile { data_file_id }) => {
                data_file_ids.insert(data_file_id);
            }
            Some(EndOrderEntry::DeleteFile {
                table_id,
                delete_file_id,
            }) => {
                delete_file_tables
                    .entry(delete_file_id)
                    .or_insert((table_id, 0));
            }
            None => {}
        }
    }
    let mut data_files = kv.batch_get(
        &data_file_ids
            .iter()
            .map(|id| data_file_key(catalog, *id))
            .chain(
                delete_file_tables
                    .keys()
                    .map(|id| delete_file_key(catalog, *id)),
            )
            .collect::<Vec<_>>(),
    )?;
    let delete_files = data_files.split_off(data_file_ids.len());
    let usage = SnapshotUsage {
        snapshots: load_snapshots(kv, catalog)?,
        expiries: ExpiryHistory::load(kv, catalog)?,
    };
    let mut removable = RemovableFiles {
        data_files: Vec::new(),
        delete_files: Vec::new(),
    };
    for value in data_files.into_iter().flatten() {
        let row = DataFileRow::decode(&value)?;
        if !row_is_unreachable(&row, &usage.snapshots) {
            continue;
        }
        let schedule = schedules.get(&row.data_file_id);
        let scheduled_at = schedule.map_or(0, |(_, micros)| *micros);
        removable.data_files.push(Removable {
            unused_since_micros: if row.replaced {
                scheduled_at
            } else {
                usage.unused_since(row.validity).unwrap_or(scheduled_at)
            },
            is_listed: false,
            file: row,
        });
    }
    for (value, (table_id, scheduled_at)) in delete_files
        .into_iter()
        .zip(delete_file_tables.into_values())
    {
        let Some(value) = value else {
            continue;
        };
        let row = DeleteFileRow::decode(&value)?;
        let replaced_at = schedules
            .get(&row.data_file_id)
            .filter(|(kind, _)| *kind == ScheduledDataFileCleanupKind::CompactionReplacement)
            .map(|(_, micros)| *micros);
        let decision = delete_file_physical_cleanup_decision(&row, &usage.snapshots);
        let is_removable = match decision {
            DeleteFilePhysicalCleanupDecision::NotCleanupCandidate => false,
            DeleteFilePhysicalCleanupDecision::CleanupCandidateStillNeededByRetainedSnapshot => {
                replaced_at.is_some()
            }
            DeleteFilePhysicalCleanupDecision::SafeToRemove => true,
        };
        if is_removable {
            removable.delete_files.push(Removable {
                unused_since_micros: replaced_at
                    .or_else(|| usage.unused_since(row.validity))
                    .unwrap_or(scheduled_at),
                is_listed: decision != DeleteFilePhysicalCleanupDecision::SafeToRemove,
                file: DeleteFileCleanupRow {
                    delete_file: row,
                    table_id,
                },
            });
        }
    }
    Ok(removable)
}

struct SnapshotUsage {
    snapshots: Vec<SnapshotRow>,
    expiries: ExpiryHistory,
}

impl SnapshotUsage {
    fn unused_since(&self, validity: crate::ValidityWindow) -> Option<i64> {
        self.expiries
            .last_expiry_between(validity.begin_order, validity.end_order?)
    }
}

fn scheduled_data_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<BTreeMap<DataFileId, (ScheduledDataFileCleanupKind, i64)>> {
    let prefix = scheduled_data_file_cleanup_prefix(catalog);
    kv.scan_prefix(&prefix, RangeDirection::Forward, usize::MAX)?
        .iter()
        .map(|item| {
            let id = scheduled_file_id(&prefix, &item.key)?;
            Ok((
                DataFileId(id),
                decode_scheduled_data_cleanup_value(&item.value)?,
            ))
        })
        .collect()
}

fn scheduled_delete_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<BTreeMap<DeleteFileId, (TableId, i64)>> {
    let prefix = scheduled_delete_file_cleanup_prefix(catalog);
    kv.scan_prefix(&prefix, RangeDirection::Forward, usize::MAX)?
        .iter()
        .map(|item| {
            let id = scheduled_file_id(&prefix, &item.key)?;
            Ok((
                DeleteFileId(id),
                decode_scheduled_delete_cleanup_value(&item.value)?,
            ))
        })
        .collect()
}

fn scheduled_file_id(prefix: &[u8], key: &[u8]) -> CatalogResult<u64> {
    key.strip_prefix(prefix)
        .and_then(|id| id.try_into().ok())
        .map(u64::from_be_bytes)
        .ok_or_else(|| {
            crate::CatalogError::InvalidKey("scheduled cleanup key has no file id".to_owned())
        })
}

pub fn list_old_data_files_for_cleanup(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<DataFileRow>> {
    Ok(list_removable_files(kv, catalog)?
        .data_files
        .into_iter()
        .map(|removable| removable.file)
        .collect())
}

pub fn list_old_delete_files_for_cleanup(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<DeleteFileCleanupRow>> {
    Ok(list_removable_files(kv, catalog)?
        .delete_files
        .into_iter()
        .map(|removable| removable.file)
        .collect())
}

pub fn list_old_inline_table_payloads_for_cleanup(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<InlineTableCleanupRow>> {
    let snapshots = load_snapshots(kv, catalog)?;
    let mut seen = BTreeSet::new();
    let mut rows = Vec::new();
    let order_kind = snapshots
        .last()
        .map_or_else(|| CatalogOrderId::uuid_v7(0), |snapshot| snapshot.order);
    let watermark_prefix = family_prefix(catalog, KeyFamily::InlineFlushWatermark);
    for item in kv.scan_prefix(&watermark_prefix, RangeDirection::Forward, usize::MAX)? {
        let Some((table_id, end_order, schema_id, max_begin_order)) =
            decode_inline_flush_watermark(&watermark_prefix, &item.key, order_kind)?
        else {
            continue;
        };
        let mut chunk_counts = std::collections::BTreeMap::new();
        for chunk in kv.scan_prefix(
            &inline_table_prefix(catalog, table_id, schema_id),
            RangeDirection::Forward,
            usize::MAX,
        )? {
            let row = decode_inline_table_item(catalog, &chunk.key, &chunk.value)?;
            if row.validity.begin_order <= max_begin_order {
                *chunk_counts
                    .entry(row.validity.begin_order)
                    .or_insert(0_usize) += 1;
            }
        }
        let Some((&min_begin_order, _)) = chunk_counts.first_key_value() else {
            continue;
        };
        let synthetic = InlineTableChunkRow {
            table_id,
            schema_id,
            validity: crate::ValidityWindow::new(min_begin_order, Some(end_order)),
            begin_sequence: crate::RawSnapshotSequence(0),
            chunk_index: 0,
            chunk_count: 1,
            payload: Vec::new(),
        };
        if !inline_chunks_are_unreachable(&[synthetic], &snapshots) {
            continue;
        }
        for (begin_order, chunk_count) in chunk_counts {
            let id = InlineTableCleanupId {
                table_id,
                schema_id,
                begin_order,
            };
            if seen.insert(id) {
                rows.push(InlineTableCleanupRow { id, chunk_count });
            }
        }
    }
    Ok(rows)
}

pub fn remove_old_data_files(
    kv: &mut impl MutableCatalogKv,
    catalog: CatalogId,
    data_file_ids: &[DataFileId],
) -> CatalogResult<Vec<DataFileRow>> {
    if data_file_ids.is_empty() {
        return Ok(Vec::new());
    }
    let cleanup_rows = list_old_data_files_for_cleanup(kv, catalog)?;
    let snapshots = load_snapshots(kv, catalog)?;
    let requested: BTreeSet<u64> = data_file_ids.iter().map(|id| id.0).collect();
    let rows: Vec<_> = cleanup_rows
        .into_iter()
        .filter(|row| requested.contains(&row.data_file_id.0))
        .collect();
    let affected_tables = rows.iter().map(|row| row.table_id).collect::<BTreeSet<_>>();
    let mut batch = KvBatch::new();
    for row in &rows {
        batch.delete(scheduled_data_file_cleanup_key(catalog, row.data_file_id));
        stage_remove_data_file_metadata(kv, &mut batch, catalog, row)?;
    }
    for table_id in affected_tables {
        stage_remove_unreachable_table_metadata(kv, &mut batch, catalog, table_id, &snapshots)?;
    }
    kv.commit(batch)?;
    invalidate_runtime_read_context(catalog);
    Ok(rows)
}

pub fn remove_old_delete_files(
    kv: &mut impl MutableCatalogKv,
    catalog: CatalogId,
    delete_file_ids: &[DeleteFileId],
) -> CatalogResult<Vec<DeleteFileCleanupRow>> {
    if delete_file_ids.is_empty() {
        return Ok(Vec::new());
    }
    let cleanup_rows = list_old_delete_files_for_cleanup(kv, catalog)?;
    let snapshots = load_snapshots(kv, catalog)?;
    let requested: BTreeSet<u64> = delete_file_ids.iter().map(|id| id.0).collect();
    let rows = cleanup_rows
        .into_iter()
        .filter(|row| requested.contains(&row.delete_file.delete_file_id.0))
        .collect::<Vec<_>>();
    let affected_tables = rows.iter().map(|row| row.table_id).collect::<BTreeSet<_>>();
    let mut batch = KvBatch::new();
    for row in &rows {
        for key in delete_file_metadata_keys(kv, catalog, row)? {
            batch.delete(key);
        }
    }
    for table_id in affected_tables {
        stage_remove_unreachable_table_metadata(kv, &mut batch, catalog, table_id, &snapshots)?;
    }
    kv.commit(batch)?;
    invalidate_runtime_read_context(catalog);
    Ok(rows)
}

pub fn remove_old_inline_table_payloads(
    kv: &mut impl MutableCatalogKv,
    catalog: CatalogId,
    inline_ids: &[InlineTableCleanupId],
) -> CatalogResult<Vec<InlineTableCleanupRow>> {
    if inline_ids.is_empty() {
        return Ok(Vec::new());
    }
    let cleanup_rows = list_old_inline_table_payloads_for_cleanup(kv, catalog)?;
    let requested: BTreeSet<_> = inline_ids.iter().copied().collect();
    let rows: Vec<_> = cleanup_rows
        .into_iter()
        .filter(|row| requested.contains(&row.id))
        .collect();
    let mut batch = KvBatch::new();
    for row in &rows {
        stage_remove_inline_table_payload(kv, &mut batch, catalog, row.id)?;
    }
    let removed_ids: BTreeSet<_> = rows.iter().map(|row| row.id).collect();
    let watermark_prefix = family_prefix(catalog, KeyFamily::InlineFlushWatermark);
    for item in kv.scan_prefix(&watermark_prefix, RangeDirection::Forward, usize::MAX)? {
        let Some((table_id, end_order, schema_id, max_begin_order)) =
            decode_inline_flush_watermark(
                &watermark_prefix,
                &item.key,
                rows.first()
                    .map_or_else(|| CatalogOrderId::uuid_v7(0), |row| row.id.begin_order),
            )?
        else {
            continue;
        };
        let mut covered = BTreeSet::new();
        for chunk in kv.scan_prefix(
            &inline_table_prefix(catalog, table_id, schema_id),
            RangeDirection::Forward,
            usize::MAX,
        )? {
            let row = decode_inline_table_item(catalog, &chunk.key, &chunk.value)?;
            if row.validity.begin_order <= max_begin_order {
                covered.insert(InlineTableCleanupId {
                    table_id,
                    schema_id,
                    begin_order: row.validity.begin_order,
                });
            }
        }
        if !covered.is_empty() && covered.is_subset(&removed_ids) {
            batch.delete(
                InlineFlushWatermarkKey {
                    table_id,
                    end_order,
                    schema_id,
                    max_begin_order,
                }
                .encode(catalog),
            );
        }
    }
    kv.commit(batch)?;
    invalidate_runtime_read_context(catalog);
    Ok(rows)
}

pub(crate) fn stage_scheduled_data_file_cleanup(
    batch: &mut KvBatch,
    catalog: CatalogId,
    data_file_id: DataFileId,
) {
    stage_scheduled_data_file_cleanup_with_kind(
        batch,
        catalog,
        data_file_id,
        ScheduledDataFileCleanupKind::UnreachableOnly,
    );
}

pub(crate) fn stage_scheduled_compacted_data_file_cleanup(
    batch: &mut KvBatch,
    catalog: CatalogId,
    data_file_id: DataFileId,
) {
    stage_scheduled_data_file_cleanup_with_kind(
        batch,
        catalog,
        data_file_id,
        ScheduledDataFileCleanupKind::CompactionReplacement,
    );
}

fn stage_scheduled_data_file_cleanup_with_kind(
    batch: &mut KvBatch,
    catalog: CatalogId,
    data_file_id: DataFileId,
    cleanup_kind: ScheduledDataFileCleanupKind,
) {
    batch.put(
        scheduled_data_file_cleanup_key(catalog, data_file_id),
        encode_scheduled_data_cleanup_value(cleanup_kind, current_timestamp_micros()),
    );
}

pub(crate) fn stage_scheduled_delete_file_cleanup(
    batch: &mut KvBatch,
    catalog: CatalogId,
    table_id: TableId,
    delete_file_id: DeleteFileId,
) {
    batch.put(
        scheduled_delete_file_cleanup_key(catalog, delete_file_id),
        encode_scheduled_delete_cleanup_value(table_id, current_timestamp_micros()),
    );
}

#[cfg(test)]
pub(crate) fn list_scheduled_data_file_cleanup_rows(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<ScheduledDataFileCleanupRow>> {
    let join = crate::kv::CatalogIndexJoin {
        index_prefix: scheduled_data_file_cleanup_prefix(catalog),
        primary_prefix: family_prefix(catalog, KeyFamily::DataFile),
    };
    let mut rows = Vec::new();
    for joined in kv.scan_index_rows(&join)? {
        if let Some(primary) = joined.primary {
            let (cleanup_kind, schedule_start_micros) =
                decode_scheduled_data_cleanup_value(&joined.index.value)?;
            rows.push(ScheduledDataFileCleanupRow {
                data_file: DataFileRow::decode(&primary.value)?,
                schedule_start_micros,
                cleanup_kind,
            });
        }
    }
    Ok(rows)
}

#[cfg(test)]
pub(crate) fn list_scheduled_delete_file_cleanup_rows(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<ScheduledDeleteFileCleanupRow>> {
    let join = crate::kv::CatalogIndexJoin {
        index_prefix: scheduled_delete_file_cleanup_prefix(catalog),
        primary_prefix: family_prefix(catalog, KeyFamily::DeleteFile),
    };
    let mut rows = Vec::new();
    for joined in kv.scan_index_rows(&join)? {
        if let Some(primary) = joined.primary {
            let delete_file = DeleteFileRow::decode(&primary.value)?;
            let (table_id, schedule_start_micros) =
                decode_scheduled_delete_cleanup_value(&joined.index.value)?;
            rows.push(ScheduledDeleteFileCleanupRow {
                delete_file,
                table_id,
                schedule_start_micros,
            });
        }
    }
    Ok(rows)
}

pub(crate) fn encode_scheduled_data_cleanup_value(
    cleanup_kind: ScheduledDataFileCleanupKind,
    schedule_start_micros: i64,
) -> Vec<u8> {
    let mut value = vec![1, cleanup_kind_tag(cleanup_kind)];
    value.extend_from_slice(&schedule_start_micros.to_be_bytes());
    value
}

fn decode_scheduled_data_cleanup_value(
    value: &[u8],
) -> CatalogResult<(ScheduledDataFileCleanupKind, i64)> {
    if value.is_empty() {
        return Ok((ScheduledDataFileCleanupKind::UnreachableOnly, 0));
    }
    if value.len() == 8 {
        return Ok((
            ScheduledDataFileCleanupKind::UnreachableOnly,
            i64::from_be_bytes(value.try_into().map_err(|_| {
                crate::CatalogError::Decode("scheduled cleanup timestamp is truncated".to_owned())
            })?),
        ));
    }
    if value.len() != 10 || value[0] != 1 {
        return Err(crate::CatalogError::Decode(format!(
            "scheduled data cleanup value has {} bytes",
            value.len()
        )));
    }
    Ok((
        cleanup_kind_from_tag(value[1])?,
        i64::from_be_bytes(value[2..10].try_into().map_err(|_| {
            crate::CatalogError::Decode("scheduled cleanup timestamp is truncated".to_owned())
        })?),
    ))
}

fn cleanup_kind_tag(cleanup_kind: ScheduledDataFileCleanupKind) -> u8 {
    match cleanup_kind {
        ScheduledDataFileCleanupKind::UnreachableOnly => 0,
        ScheduledDataFileCleanupKind::CompactionReplacement => 1,
    }
}

fn cleanup_kind_from_tag(tag: u8) -> CatalogResult<ScheduledDataFileCleanupKind> {
    match tag {
        0 => Ok(ScheduledDataFileCleanupKind::UnreachableOnly),
        1 => Ok(ScheduledDataFileCleanupKind::CompactionReplacement),
        other => Err(crate::CatalogError::Decode(format!(
            "scheduled data cleanup kind {other} is unknown"
        ))),
    }
}

pub(crate) fn encode_scheduled_delete_cleanup_value(
    table_id: TableId,
    schedule_start_micros: i64,
) -> Vec<u8> {
    let mut value = table_id.0.to_be_bytes().to_vec();
    value.extend_from_slice(&schedule_start_micros.to_be_bytes());
    value
}

fn decode_scheduled_delete_cleanup_value(value: &[u8]) -> CatalogResult<(TableId, i64)> {
    let invalid = || {
        crate::CatalogError::Decode(format!(
            "scheduled delete cleanup value has {} bytes",
            value.len()
        ))
    };
    let (table_id, micros) = value.split_first_chunk::<8>().ok_or_else(invalid)?;
    Ok((
        TableId(u64::from_be_bytes(*table_id)),
        i64::from_be_bytes(micros.try_into().map_err(|_| invalid())?),
    ))
}

fn stage_remove_unreachable_table_metadata(
    kv: &impl OrderedCatalogKv,
    batch: &mut KvBatch,
    catalog: CatalogId,
    table_id: TableId,
    snapshots: &[SnapshotRow],
) -> CatalogResult<()> {
    let table_rows = list_table_rows(kv, catalog)?
        .into_iter()
        .filter(|row| row.table_id == table_id)
        .collect::<Vec<_>>();
    if table_rows.is_empty()
        || table_rows.iter().any(|row| {
            snapshots
                .iter()
                .any(|snapshot| row.validity.is_visible_at(snapshot.order))
        })
    {
        return Ok(());
    }
    for row in &table_rows {
        batch.delete(table_visibility_key(
            catalog,
            row.validity.begin_order,
            row.table_id,
        ));
    }
    batch.delete(current_table_row_key(catalog, table_id));
    let table_prefix = table_object_prefix(catalog, table_id);
    for item in kv.scan_prefix(&table_prefix, RangeDirection::Forward, usize::MAX)? {
        batch.delete(item.key);
    }
    Ok(())
}

pub(crate) fn row_is_unreachable(row: &DataFileRow, snapshots: &[SnapshotRow]) -> bool {
    row.validity.end_order.is_some() && (row.replaced || !is_in_use(row.validity, snapshots))
}

/// Whether a retained snapshot lies in the window. `snapshots` are in order.
pub(crate) fn is_in_use(validity: crate::ValidityWindow, snapshots: &[SnapshotRow]) -> bool {
    let next = snapshots.partition_point(|snapshot| snapshot.order < validity.begin_order);
    snapshots
        .get(next)
        .is_some_and(|snapshot| validity.is_visible_at(snapshot.order))
}

pub(crate) fn delete_file_physical_cleanup_decision(
    row: &DeleteFileRow,
    snapshots: &[SnapshotRow],
) -> DeleteFilePhysicalCleanupDecision {
    if row.validity.end_order.is_none() {
        return DeleteFilePhysicalCleanupDecision::NotCleanupCandidate;
    }
    if is_in_use(row.validity, snapshots) {
        return DeleteFilePhysicalCleanupDecision::CleanupCandidateStillNeededByRetainedSnapshot;
    }
    DeleteFilePhysicalCleanupDecision::SafeToRemove
}

/// The orders under which reads find a delete file. A replacement keeps the
/// begin of the delete file before it, so its row does not tell them.
pub(crate) fn delete_file_timeline_orders(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    row: &DeleteFileRow,
) -> CatalogResult<Vec<CatalogOrderId>> {
    let mut orders = Vec::new();
    let prefix = delete_file_timeline_prefix(catalog, row.data_file_id);
    for item in kv.scan_prefix(&prefix, RangeDirection::Forward, usize::MAX)? {
        let delete_file_id = DeleteFileRow::decode(&item.value)?.delete_file_id;
        if delete_file_id == row.delete_file_id {
            orders.push(delete_file_timeline_order_from_key(
                catalog,
                row.data_file_id,
                &item.key,
                row.validity.begin_order.kind(),
            )?);
        }
    }
    Ok(orders)
}

/// The keys that describe an ended delete file.
pub(crate) fn delete_file_metadata_keys(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    row: &DeleteFileCleanupRow,
) -> CatalogResult<Vec<Vec<u8>>> {
    let file = &row.delete_file;
    let id = file.delete_file_id;
    let mut keys = vec![
        delete_file_key(catalog, id),
        scheduled_delete_file_cleanup_key(catalog, id),
    ];
    let mut orders = delete_file_timeline_orders(kv, catalog, file)?;
    orders.push(file.validity.begin_order);
    // Changes are recorded at the commit that published the file.
    if let Some(value) = kv.get(&data_file_key(catalog, file.data_file_id))? {
        orders.extend(DataFileRow::decode(&value)?.published_order);
    }
    for order in orders {
        keys.extend([
            delete_file_timeline_key(catalog, file.data_file_id, order, id),
            table_delete_file_change_key(catalog, row.table_id, order, id),
            order_delete_file_change_key(catalog, order, row.table_id, id),
        ]);
    }
    if let Some(end_order) = file.validity.end_order {
        keys.push(delete_file_end_key(catalog, row.table_id, end_order, id));
    }
    Ok(keys)
}

fn inline_chunks_are_unreachable(
    chunks: &[InlineTableChunkRow],
    snapshots: &[SnapshotRow],
) -> bool {
    !chunks.is_empty()
        && chunks.iter().all(|chunk| {
            chunk.validity.end_order.is_some()
                && !snapshots
                    .iter()
                    .any(|snapshot| chunk.validity.is_visible_at(snapshot.order))
        })
}

fn stage_remove_data_file_metadata(
    kv: &impl OrderedCatalogKv,
    batch: &mut KvBatch,
    catalog: CatalogId,
    row: &DataFileRow,
) -> CatalogResult<()> {
    crate::immutable_file_metadata::remove_immutable_data_file_metadata(
        kv,
        catalog,
        row.data_file_id,
    );
    if let Some((key, end_order)) = reclaimed_history_entry(catalog, row) {
        let value = reclaimed_history_value(end_order);
        if kv.get(&key)?.is_none_or(|reclaimed| reclaimed < value) {
            batch.put(key, value);
        }
    }
    batch.delete(data_file_key(catalog, row.data_file_id));
    batch.delete(data_file_begin_key(
        catalog,
        row.table_id,
        row.validity.begin_order,
        row.data_file_id,
    ));
    if let Some(end_order) = row.validity.end_order {
        batch.delete(data_file_end_key(
            catalog,
            row.table_id,
            end_order,
            row.data_file_id,
        ));
    }
    batch.delete(current_data_file_key(
        catalog,
        row.table_id,
        row.data_file_id,
    ));
    stage_remove_file_column_stats(kv, batch, catalog, row.data_file_id)?;
    delete_partition_values_for_data_file(kv, batch, catalog, row.data_file_id)
}

fn stage_remove_inline_table_payload(
    kv: &impl OrderedCatalogKv,
    batch: &mut KvBatch,
    catalog: CatalogId,
    id: InlineTableCleanupId,
) -> CatalogResult<()> {
    for item in kv.scan_prefix(
        &inline_table_payload_prefix(catalog, id.table_id, id.schema_id, id.begin_order),
        RangeDirection::Forward,
        usize::MAX,
    )? {
        batch.delete(item.key);
    }
    Ok(())
}

fn stage_remove_file_column_stats(
    kv: &impl OrderedCatalogKv,
    batch: &mut KvBatch,
    catalog: CatalogId,
    data_file_id: DataFileId,
) -> CatalogResult<()> {
    for item in kv.scan_prefix(
        &file_column_stats_prefix(catalog, data_file_id),
        RangeDirection::Forward,
        usize::MAX,
    )? {
        batch.delete(item.key);
    }
    remove_cached_file_column_stats_for_data_file(kv, catalog, data_file_id);
    Ok(())
}

fn file_column_stats_prefix(catalog: CatalogId, data_file_id: DataFileId) -> Vec<u8> {
    let mut key = family_prefix(catalog, KeyFamily::FileColumnStats);
    key.extend_from_slice(&data_file_id.0.to_be_bytes());
    key.push(b'/');
    key
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndOrderEntry {
    DataFile {
        data_file_id: DataFileId,
    },
    DeleteFile {
        table_id: TableId,
        delete_file_id: DeleteFileId,
    },
}

fn decode_end_order_entry(catalog: CatalogId, key: &[u8]) -> CatalogResult<Option<EndOrderEntry>> {
    let prefix = family_prefix(catalog, KeyFamily::EndOrder);
    let Some(tail) = key.strip_prefix(prefix.as_slice()) else {
        return Ok(None);
    };
    let minimum_len = 8 + 1 + CatalogOrderId::LEN + 1 + 8;
    if tail.len() < minimum_len {
        return Err(crate::CatalogError::InvalidKey(format!(
            "end-order key tail is too short: {} bytes",
            tail.len()
        )));
    }
    let table_id = TableId(u64::from_be_bytes(tail[0..8].try_into().map_err(|_| {
        crate::CatalogError::InvalidKey("end-order table id is truncated".to_owned())
    })?));
    let order_start = 9;
    let object_start = order_start + CatalogOrderId::LEN + 1;
    if tail[8] != b'/' || tail[order_start + CatalogOrderId::LEN] != b'/' {
        return Err(crate::CatalogError::InvalidKey(
            "end-order key separators are invalid".to_owned(),
        ));
    }
    let object = &tail[object_start..];
    if object.len() == 8 {
        return Ok(Some(EndOrderEntry::DataFile {
            data_file_id: DataFileId(u64::from_be_bytes(object.try_into().map_err(|_| {
                crate::CatalogError::InvalidKey("end-order data file id is truncated".to_owned())
            })?)),
        }));
    }
    if object.len() == 10 && object[0] == b'x' && object[1] == b'/' {
        return Ok(Some(EndOrderEntry::DeleteFile {
            table_id,
            delete_file_id: DeleteFileId(u64::from_be_bytes(object[2..].try_into().map_err(
                |_| {
                    crate::CatalogError::InvalidKey(
                        "end-order delete file id is truncated".to_owned(),
                    )
                },
            )?)),
        }));
    }
    Err(crate::CatalogError::InvalidKey(format!(
        "end-order object tail has unsupported shape: {} bytes",
        object.len()
    )))
}
