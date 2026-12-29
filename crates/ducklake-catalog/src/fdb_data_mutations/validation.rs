use std::collections::{BTreeMap, BTreeSet};

use foundationdb::options::ConflictRangeType;

use crate::{
    CatalogError, CatalogResult, DataFileId, DataFileRow, DeleteFileId, DeleteFileRow,
    FdbOrderedCatalogKv, FilePartitionValueRow, InlineFileDeletionRow, InlineTableFlush, TableRow,
    data_file_store::data_file_next_row_id,
    fdb_data_mutations::FdbAppendPartitionExpectation,
    fdb_runtime::map_fdb_error,
    keys::{
        current_data_file_prefix, current_delete_file_key, current_table_row_key, data_file_key,
        delete_file_key, prefix_end, table_next_row_id_key,
    },
    kv::OrderedCatalogKv,
    runtime_commit_conflicts::delete_files_written_after,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RowIdOverlapPolicy {
    RejectCurrentOverlaps,
    TrustCompactionReplacementRows,
}

pub(super) struct MutationDataFileContext {
    data_files: BTreeMap<DataFileId, DataFileRow>,
}

impl MutationDataFileContext {
    pub(super) fn new(proposed: &[DataFileRow], preloaded: &[DataFileRow]) -> Self {
        let data_files = proposed
            .iter()
            .map(|row| (row.data_file_id, row.clone()))
            .collect::<BTreeMap<_, _>>();
        let mut context = Self { data_files };
        for row in preloaded {
            context
                .data_files
                .entry(row.data_file_id)
                .or_insert_with(|| row.clone());
        }
        context
    }

    pub(super) fn load_missing(
        &mut self,
        kv: &impl OrderedCatalogKv,
        catalog: crate::CatalogId,
        referenced_ids: BTreeSet<DataFileId>,
    ) -> CatalogResult<()> {
        let missing_ids = referenced_ids
            .into_iter()
            .filter(|data_file_id| !self.data_files.contains_key(data_file_id))
            .collect::<Vec<_>>();
        if missing_ids.is_empty() {
            return Ok(());
        }
        let keys = missing_ids
            .iter()
            .map(|data_file_id| data_file_key(catalog, *data_file_id))
            .collect::<Vec<_>>();
        for (data_file_id, value) in missing_ids.into_iter().zip(kv.batch_get(&keys)?) {
            let Some(value) = value else {
                return Err(CatalogError::NotFound("data file"));
            };
            let row = DataFileRow::decode(&value)?;
            if row.data_file_id != data_file_id {
                return Err(CatalogError::Decode(format!(
                    "data file key {} decoded as data file {}",
                    data_file_id.0, row.data_file_id.0
                )));
            }
            self.data_files.insert(data_file_id, row);
        }
        Ok(())
    }

    pub(super) fn get(&self, data_file_id: DataFileId) -> CatalogResult<&DataFileRow> {
        self.data_files
            .get(&data_file_id)
            .ok_or(CatalogError::NotFound("data file"))
    }
}

pub(super) fn mutation_data_file_reference_ids(
    partition_values: &[FilePartitionValueRow],
    delete_files: &[DeleteFileRow],
    inline_file_deletions: &[InlineFileDeletionRow],
    dropped_data_file_ids: &[DataFileId],
) -> BTreeSet<DataFileId> {
    partition_values
        .iter()
        .map(|row| row.data_file_id)
        .chain(delete_files.iter().map(|row| row.data_file_id))
        .chain(inline_file_deletions.iter().map(|row| row.data_file_id))
        .chain(dropped_data_file_ids.iter().copied())
        .collect()
}

pub(super) fn reject_existing_file_ids(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    data_files: &[DataFileRow],
    delete_files: &[DeleteFileRow],
) -> CatalogResult<()> {
    reject_duplicate_proposed_file_ids(
        data_files,
        delete_files.iter().map(|row| row.delete_file_id),
    )?;
    let data_file_keys = data_files
        .iter()
        .map(|row| data_file_key(catalog, row.data_file_id))
        .collect::<Vec<_>>();
    let delete_file_keys = delete_files
        .iter()
        .map(|row| delete_file_key(catalog, row.delete_file_id))
        .collect::<Vec<_>>();
    let existing = kv.fetch_transaction_values(
        trx,
        &data_file_keys
            .iter()
            .chain(&delete_file_keys)
            .cloned()
            .collect::<Vec<_>>(),
    )?;
    let (existing_data_files, existing_delete_files) = existing.split_at(data_files.len());
    for (row, existing) in data_files.iter().zip(existing_data_files) {
        if existing.is_some() {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict committing data mutation: data file id {} already exists",
                row.data_file_id.0
            )));
        }
    }

    for (row, existing) in delete_files.iter().zip(existing_delete_files) {
        if existing.is_some() {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict committing data mutation: delete file id {} already exists",
                row.delete_file_id.0
            )));
        }
    }
    Ok(())
}

pub(super) fn stage_current_data_file_conflicts(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    data_files: &[DataFileRow],
) -> CatalogResult<()> {
    let table_ids = data_files
        .iter()
        .map(|row| row.table_id)
        .collect::<BTreeSet<_>>();
    for table_id in table_ids {
        let prefix = kv.namespaced_key(&current_data_file_prefix(catalog, table_id));
        trx.add_conflict_range(&prefix, &prefix_end(&prefix), ConflictRangeType::Read)
            .map_err(map_fdb_error)?;
    }
    Ok(())
}

pub(super) fn reject_allocated_table_row_id_reuse_in_transaction(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    data_files: &[DataFileRow],
) -> CatalogResult<()> {
    let mut by_table = BTreeMap::<crate::TableId, Vec<&DataFileRow>>::new();
    for row in data_files
        .iter()
        .filter(|row| data_file_next_row_id(row).is_some())
    {
        by_table.entry(row.table_id).or_default().push(row);
    }
    let table_ids = by_table.keys().copied().collect::<Vec<_>>();
    let keys = table_ids
        .iter()
        .map(|table_id| table_next_row_id_key(catalog, *table_id))
        .collect::<Vec<_>>();
    let values = kv.fetch_transaction_values(trx, &keys)?;
    for ((table_id, rows), value) in by_table.into_iter().zip(values) {
        let next_row_id = match value {
            Some(value) => u64::from_be_bytes(value.try_into().map_err(|_| {
                CatalogError::Decode(format!("table {} next row id must be 8 bytes", table_id.0))
            })?),
            None => 0,
        };
        for row in rows {
            if row.row_id_start < next_row_id {
                return Err(CatalogError::InvalidMutation(format!(
                    "conflict committing data mutation: data file {} row ids [{}..{}) reuse \
                     allocated row ids below table {} next row id {}",
                    row.data_file_id.0,
                    row.row_id_start,
                    row.row_id_start.saturating_add(row.record_count),
                    table_id.0,
                    next_row_id
                )));
            }
        }
    }
    Ok(())
}

pub(super) struct DataFileTargetValidation<'a> {
    pub(super) read_order: Option<crate::CatalogOrderId>,
    pub(super) data_file_context: &'a MutationDataFileContext,
    pub(super) proposed_data_files: &'a [DataFileRow],
    pub(super) append_partitions: &'a [FdbAppendPartitionExpectation],
    pub(super) delete_files: &'a [DeleteFileRow],
    pub(super) inline_file_deletions: &'a [InlineFileDeletionRow],
    pub(super) dropped_data_file_ids: &'a [DataFileId],
}

pub(super) fn reject_stale_data_file_targets_in_transaction(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    input: DataFileTargetValidation<'_>,
) -> CatalogResult<()> {
    let DataFileTargetValidation {
        read_order,
        data_file_context,
        proposed_data_files,
        append_partitions,
        delete_files,
        inline_file_deletions,
        dropped_data_file_ids,
    } = input;
    let proposed_ids = proposed_data_files
        .iter()
        .map(|row| row.data_file_id)
        .collect::<BTreeSet<_>>();
    let target_ids = delete_files
        .iter()
        .map(|row| row.data_file_id)
        .chain(inline_file_deletions.iter().map(|row| row.data_file_id))
        .chain(dropped_data_file_ids.iter().copied())
        .filter(|data_file_id| !proposed_ids.contains(data_file_id))
        .collect::<BTreeSet<_>>();
    let active_targets = target_ids
        .iter()
        .map(|data_file_id| data_file_context.get(*data_file_id))
        .collect::<CatalogResult<Vec<_>>>()?
        .into_iter()
        .filter(|row| read_order.is_none_or(|read_order| row.validity.begin_order <= read_order))
        .collect::<Vec<_>>();
    let delete_target_ids = read_order
        .map(|_| {
            delete_files
                .iter()
                .map(|row| row.data_file_id)
                .filter(|data_file_id| target_ids.contains(data_file_id))
                .collect::<BTreeSet<_>>()
        })
        .unwrap_or_default();
    let delete_target_ids = active_targets
        .iter()
        .map(|row| row.data_file_id)
        .filter(|data_file_id| delete_target_ids.contains(data_file_id))
        .collect::<Vec<_>>();
    let proposed_table_ids = proposed_data_files
        .iter()
        .map(|row| row.table_id)
        .collect::<BTreeSet<_>>();
    for row in &active_targets {
        if row.validity.end_order.is_some() {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict committing data mutation: data file {} is no longer current",
                row.data_file_id.0
            )));
        }
    }
    let mut first_read_keys = delete_target_ids
        .iter()
        .map(|data_file_id| current_delete_file_key(catalog, *data_file_id))
        .collect::<Vec<_>>();
    first_read_keys.extend(
        proposed_table_ids
            .iter()
            .map(|table_id| current_table_row_key(catalog, *table_id)),
    );
    let first_read_values = kv.fetch_transaction_values(trx, &first_read_keys)?;
    let (current_delete_files, current_tables) =
        first_read_values.split_at(delete_target_ids.len());
    for (table_id, current) in proposed_table_ids.iter().zip(current_tables) {
        let Some(value) = current else {
            let message = if read_order.is_some() {
                format!(
                    "conflict committing data mutation: table {} was dropped after read snapshot",
                    table_id.0
                )
            } else {
                format!(
                    "conflict committing data mutation: table {} is not current",
                    table_id.0
                )
            };
            return Err(CatalogError::InvalidMutation(message));
        };
        let row = TableRow::decode(value)?;
        if row.table_id != *table_id {
            return Err(CatalogError::Decode(format!(
                "current table key {} decoded as table {}",
                table_id.0, row.table_id.0
            )));
        }
        for data_file in proposed_data_files
            .iter()
            .filter(|data_file| data_file.table_id == *table_id)
        {
            let Some(expectation) = append_partitions
                .iter()
                .find(|expectation| expectation.data_file_id == data_file.data_file_id)
            else {
                if read_order.is_some() {
                    return Err(CatalogError::InvalidMutation(format!(
                        "conflict committing data mutation: partition expectation is missing for \
                         data file {}",
                        data_file.data_file_id.0
                    )));
                }
                continue;
            };
            if !expectation.is_valid_for(&row, read_order) {
                return Err(CatalogError::InvalidMutation(format!(
                    "conflict committing data mutation: table {} partition metadata is stale",
                    table_id.0
                )));
            }
        }
    }
    let Some(read_order) = read_order else {
        return Ok(());
    };
    let current_delete_files = delete_target_ids
        .iter()
        .zip(current_delete_files)
        .filter_map(|(id, value)| value.as_ref().map(|value| (*id, value)))
        .collect::<Vec<_>>();
    let has_newer_snapshot =
        crate::latest_snapshot(kv, catalog)?.is_some_and(|latest| latest.order > read_order);
    if current_delete_files.is_empty() || !has_newer_snapshot {
        return Ok(());
    }
    // Neither the begin nor the last delete of a delete file tells when it was
    // written: a flush writes one for older deletes.
    let written_after_read = delete_files_written_after(kv, catalog, read_order)?;
    for (data_file_id, value) in current_delete_files {
        if written_after_read.contains(&DeleteFileRow::decode(value)?.delete_file_id) {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict committing data mutation: data file {} was deleted from after read snapshot",
                data_file_id.0
            )));
        }
    }
    Ok(())
}

pub(super) fn should_reject_current_row_id_overlaps(
    row_id_overlap_policy: RowIdOverlapPolicy,
    inline_flushes: &[InlineTableFlush],
) -> bool {
    matches!(
        row_id_overlap_policy,
        RowIdOverlapPolicy::RejectCurrentOverlaps
    ) && inline_flushes.is_empty()
}

pub(super) fn reject_duplicate_proposed_file_ids(
    data_files: &[DataFileRow],
    delete_file_ids_iter: impl IntoIterator<Item = DeleteFileId>,
) -> CatalogResult<()> {
    let mut data_file_ids = BTreeSet::new();
    for row in data_files {
        if !data_file_ids.insert(row.data_file_id) {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict committing data mutation: data file id {} is duplicated in the mutation",
                row.data_file_id.0
            )));
        }
    }

    let mut seen_delete_file_ids = BTreeSet::new();
    for delete_file_id in delete_file_ids_iter {
        if !seen_delete_file_ids.insert(delete_file_id) {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict committing data mutation: delete file id {} is duplicated in the \
                 mutation",
                delete_file_id.0
            )));
        }
    }
    Ok(())
}
