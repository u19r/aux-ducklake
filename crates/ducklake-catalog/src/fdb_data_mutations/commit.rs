use std::collections::BTreeSet;

use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, DataFileId, DataFileRow,
    DataMutationCommit, FdbOrderedCatalogKv, FileColumnStatsRow, FilePartitionValueRow,
    OrderedCatalogKv, ValidityWindow,
    data_file_store::{
        data_file_next_row_id, reject_current_data_file_row_id_overlaps_except_with_latest_order,
        reject_proposed_data_file_row_id_overlaps,
    },
    fdb_commit_unit::{FdbCommitOutcome, FdbCommitRequest, FdbCommitUnit},
    fdb_data_mutation_staging::{
        CurrentDeleteFile, stage_data_file_without_watermark, stage_delete_file_without_watermark,
        stage_expired_data_file, stage_expired_delete_file, stage_file_column_stats,
        stage_file_partition_value, stage_inline_file_deletions, stage_snapshot_operation,
        stage_table_file_stats_version, stage_table_version,
    },
    fdb_data_mutations::*,
    fdb_file_ids::claim_mutation_file_ids,
    fdb_inline_flushes::{prepare_inline_flushes, stage_prepared_inline_flushes},
    fdb_inline_tables::{prepare_inline_table_mutation, stage_prepared_inline_mutation},
    fdb_versionstamp::incomplete_order,
    file_partitions::remove_cached_file_partition_values,
    file_stats::remove_cached_file_column_stats_rows,
    keys::{
        current_delete_file_key, scheduled_data_file_cleanup_key, scheduled_delete_file_cleanup_key,
    },
    maintenance::{encode_scheduled_data_cleanup_value, encode_scheduled_delete_cleanup_value},
    rows::current_timestamp_micros,
    runtime_metadata_ops::stored_table_stats::TableStatsChange,
    runtime_trace::RuntimeSpan,
};

impl FdbOrderedCatalogKv {
    /// Publishes the data mutation that `plan` builds at the unit's read
    /// version. A repeated request that already committed returns no rows.
    pub(crate) fn commit_data_mutation_plan(
        &self,
        request: &FdbCommitRequest,
        mut plan: impl FnMut(&FdbCommitUnit) -> CatalogResult<FdbMutationPlan>,
    ) -> CatalogResult<DataMutationCommit> {
        match self.commit_unit(request, |unit| stage_data_mutation(unit, plan(unit)?))? {
            FdbCommitOutcome::Committed { staged, order } => {
                Ok(staged.into_commit(self, request.catalog, order))
            }
            FdbCommitOutcome::Unchanged(_) | FdbCommitOutcome::AlreadyCommitted(_) => {
                Ok(DataMutationCommit::default())
            }
        }
    }
}

/// The rows of a staged data mutation. Orders that the commit assigns still
/// hold the unit's placeholder.
#[derive(Default)]
pub(crate) struct StagedDataMutation {
    data_files: Vec<DataFileRow>,
    delete_files: Vec<DeleteFileRow>,
    partition_values: Vec<FilePartitionValueRow>,
    file_column_stats: Vec<FileColumnStatsRow>,
    flushed_inline_count: usize,
    inline_file_deletion_count: usize,
    dropped_data_file_count: usize,
}

impl StagedDataMutation {
    pub(crate) fn into_commit(
        mut self,
        kv: &FdbOrderedCatalogKv,
        catalog: CatalogId,
        order: CatalogOrderId,
    ) -> DataMutationCommit {
        let placeholder = incomplete_order();
        for row in &mut self.data_files {
            if row.published_order.is_some() {
                row.published_order = Some(order);
                if row.max_partial_order == Some(placeholder) {
                    row.max_partial_order = Some(order);
                }
            } else {
                row.validity = ValidityWindow::new(order, None);
            }
        }
        for row in &mut self.delete_files {
            if row.validity.begin_order == placeholder {
                row.validity = ValidityWindow::new(order, None);
            }
            if row.max_partial_order == Some(placeholder) {
                row.max_partial_order = Some(order);
            }
        }
        for row in &self.partition_values {
            remove_cached_file_partition_values(kv, catalog, row.data_file_id);
        }
        remove_cached_file_column_stats_rows(kv, catalog, &self.file_column_stats);
        DataMutationCommit {
            data_files: self.data_files,
            delete_files: self.delete_files,
            partition_value_count: self.partition_values.len(),
            file_column_stats_count: self.file_column_stats.len(),
            flushed_inline_count: self.flushed_inline_count,
            inline_file_deletion_count: self.inline_file_deletion_count,
            dropped_data_file_count: self.dropped_data_file_count,
        }
    }
}

/// Adds the current delete files of the dropped data files. A delete file does
/// not outlive its data file.
fn with_delete_files_of_dropped(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    mut expired: Vec<FdbExpiredDeleteFile>,
    data_files: &MutationDataFileContext,
    dropped_data_file_ids: &[DataFileId],
) -> CatalogResult<Vec<FdbExpiredDeleteFile>> {
    let covered = expired
        .iter()
        .map(|row| row.delete_file.data_file_id)
        .collect::<BTreeSet<_>>();
    let keys = dropped_data_file_ids
        .iter()
        .filter(|id| !covered.contains(id))
        .map(|id| current_delete_file_key(catalog, *id))
        .collect::<Vec<_>>();
    for value in kv.batch_get(&keys)?.into_iter().flatten() {
        let delete_file = DeleteFileRow::decode(&value)?;
        expired.push(FdbExpiredDeleteFile {
            table_id: data_files.get(delete_file.data_file_id)?.table_id,
            delete_file,
        });
    }
    Ok(expired)
}

/// Validates a data mutation at the unit's read version and stages it.
pub(crate) fn stage_data_mutation(
    unit: &FdbCommitUnit,
    mut plan: FdbMutationPlan,
) -> CatalogResult<StagedDataMutation> {
    if plan.is_empty() {
        return Ok(StagedDataMutation::default());
    }
    let FdbCommitUnit {
        kv,
        trx,
        catalog,
        latest,
        snapshot,
        ..
    } = unit;
    let catalog = *catalog;
    let placeholder = snapshot.order;
    claim_mutation_file_ids(
        unit,
        &mut plan.mutation,
        &mut plan.read_context.append_partitions,
    )?;
    let FdbMutationPlan {
        mutation,
        expired_delete_files,
        snapshot_operations,
        row_id_overlap_policy,
        expired_object_cleanup_policy,
        read_context,
        inline_mutation,
        ..
    } = plan;
    let is_only_inline_flush = mutation.has_only_inline_flushes() && inline_mutation.is_empty();
    let FdbDataMutation {
        mut data_files,
        mut delete_files,
        inline_flushes,
        partition_values,
        mut inline_file_deletions,
        file_column_stats,
        dropped_data_file_ids,
    } = mutation;
    let stage = RuntimeSpan::enter("method.fdb_data_mutation.Preflight");
    let prepared_inline_flushes = prepare_inline_flushes(kv, catalog, &inline_flushes)?;
    let prepared_inline_mutation = if inline_mutation.is_empty() {
        None
    } else {
        Some(prepare_inline_table_mutation(
            unit,
            inline_mutation,
            &prepared_inline_flushes,
        )?)
    };
    if should_reject_current_row_id_overlaps(row_id_overlap_policy, &inline_flushes) {
        let dropped_data_file_id_set = dropped_data_file_ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        if dropped_data_file_id_set.is_empty() {
            reject_proposed_data_file_row_id_overlaps(&data_files)?;
        } else {
            reject_current_data_file_row_id_overlaps_except_with_latest_order(
                kv,
                catalog,
                &data_files,
                &dropped_data_file_id_set,
                latest.as_ref().map(|row| row.order),
            )?;
        }
    }

    for row in &mut data_files {
        if row.max_partial_order.is_some() {
            row.published_order = Some(placeholder);
        }
        if row.published_order.is_some() {
            row.validity.end_order = None;
        } else {
            row.validity = ValidityWindow::new(placeholder, None);
        }
    }
    for row in &mut delete_files {
        prepare_delete_file_for_versionstamped_commit(row, placeholder);
    }
    stage.finish(true);
    let stage = RuntimeSpan::enter("method.fdb_data_mutation.DataContext");
    let mut data_file_context = MutationDataFileContext::new(&data_files, &read_context.data_files);
    for row in &mut inline_file_deletions {
        row.validity = ValidityWindow::new(placeholder, None);
    }
    stage.finish(true);
    let stage = RuntimeSpan::enter("method.fdb_data_mutation.Validation");
    data_file_context.load_missing(
        kv,
        catalog,
        mutation_data_file_reference_ids(
            &partition_values,
            &delete_files,
            &inline_file_deletions,
            &dropped_data_file_ids,
        ),
    )?;
    stage.finish(true);

    let stage = RuntimeSpan::enter("method.fdb_data_mutation.ConflictValidation");
    if let Some(fence) = read_context.snapshot_fence {
        fence.stage(kv, trx, catalog)?;
    }
    let validates_with_row_id_watermark =
        should_reject_current_row_id_overlaps(row_id_overlap_policy, &inline_flushes)
            && dropped_data_file_ids.is_empty();
    if validates_with_row_id_watermark {
        reject_allocated_table_row_id_reuse_in_transaction(kv, trx, catalog, &data_files)?;
    }
    reject_stale_data_file_targets_in_transaction(
        kv,
        trx,
        catalog,
        DataFileTargetValidation {
            read_order: read_context.order,
            data_file_context: &data_file_context,
            proposed_data_files: &data_files,
            append_partitions: &read_context.append_partitions,
            delete_files: &delete_files,
            inline_file_deletions: &inline_file_deletions,
            dropped_data_file_ids: &dropped_data_file_ids,
        },
    )?;
    stage.finish(true);
    let stage = RuntimeSpan::enter("method.fdb_data_mutation.StageTransaction");
    let staged_inline_flush_items =
        stage_prepared_inline_flushes(kv, trx, catalog, &prepared_inline_flushes)?;
    if !inline_flushes.is_empty() && staged_inline_flush_items == 0 {
        if read_context.snapshot_fence.is_some() || read_context.order.is_none() {
            return Err(CatalogError::InvalidMutation(
                "conflict flushing inline data: the inline rows were already flushed".to_owned(),
            ));
        }
        if is_only_inline_flush {
            return Ok(StagedDataMutation::default());
        }
    }
    reject_existing_file_ids(kv, trx, catalog, &data_files, &delete_files)?;
    if !validates_with_row_id_watermark {
        stage_current_data_file_conflicts(kv, trx, catalog, &data_files)?;
    }
    if let Some(prepared) = &prepared_inline_mutation {
        stage_prepared_inline_mutation(unit, prepared)?;
    }
    let mut stats = TableStatsChange::default();
    for (kind, table_id) in snapshot_operations {
        if kind == SnapshotOperationKind::RewriteDelete {
            stats.rewrite_rows(table_id);
        }
        stage_snapshot_operation(kv, trx, catalog, placeholder, kind, table_id)?;
    }
    let mut file_watermark = FdbFileIdWatermark::default();
    for row in &data_files {
        stage_data_file_without_watermark(kv, trx, catalog, row)?;
        // A file that stores earlier rows again allocates no row ids.
        if row.published_order.is_none()
            && let Some(next_row_id) = data_file_next_row_id(row)
        {
            crate::conflict_watermarks::stage_fdb_table_next_row_id(
                kv,
                trx,
                catalog,
                row.table_id,
                next_row_id,
            );
        }
        file_watermark.observe(row.data_file_id.0);
    }
    for row in &partition_values {
        data_file_context.get(row.data_file_id)?;
        stage_file_partition_value(kv, trx, catalog, row);
    }
    for row in &file_column_stats {
        stage_file_column_stats(kv, trx, catalog, row);
    }
    file_column_stats.is_empty();
    for table_id in file_column_stats
        .iter()
        .map(|row| row.table_id)
        .collect::<BTreeSet<_>>()
    {
        stage_table_file_stats_version(kv, trx, catalog, table_id)?;
    }
    let current_delete_files = CurrentDeleteFile::fetch(
        kv,
        trx,
        catalog,
        &delete_files.iter().map(|row| row.data_file_id).collect(),
    )?;
    let mut deleted_from = BTreeSet::new();
    for row in &delete_files {
        let data_file = data_file_context.get(row.data_file_id)?;
        if deleted_from.insert(data_file.table_id) {
            stage_table_version(kv, trx, catalog, data_file.table_id)?;
        }
        let current = current_delete_files.get(&row.data_file_id);
        stage_delete_file_without_watermark(kv, trx, catalog, data_file, row, current)?;
        file_watermark.observe(row.delete_file_id.0);
    }
    stage_inline_file_deletions(kv, trx, catalog, &inline_file_deletions)?;
    if !inline_file_deletions.is_empty() {
        file_watermark.observe(snapshot.sequence.0);
    }
    file_watermark.stage(kv, trx, catalog);
    let cleanup_schedule_start_micros = current_timestamp_micros();
    let dropped_data_files = dropped_data_file_ids
        .iter()
        .map(|data_file_id| data_file_context.get(*data_file_id).cloned())
        .collect::<CatalogResult<Vec<_>>>()?;
    for table_id in inline_file_deletions
        .iter()
        .map(|row| row.table_id)
        .chain(expired_delete_files.iter().map(|row| row.table_id))
        .collect::<BTreeSet<_>>()
    {
        stage_table_version(kv, trx, catalog, table_id)?;
    }
    let files_are_replaced = expired_object_cleanup_policy
        == ExpiredObjectCleanupPolicy::Schedule(
            ScheduledDataFileCleanupKind::CompactionReplacement,
        );
    for file in &dropped_data_files {
        if files_are_replaced {
            stats.move_file(file);
        } else {
            stats.remove_file(file);
        }
    }
    for flush in &prepared_inline_flushes {
        stats.flush_inline_rows(flush.table_id(), flush.flushed_rows().count() as u64);
    }
    if let Some(prepared) = &prepared_inline_mutation {
        prepared.record_stats(&mut stats);
    }
    stats.add_files(&data_files, &file_column_stats);
    for mut row in dropped_data_files {
        let data_file_id = row.data_file_id;
        row.validity.end_order = Some(placeholder);
        row.replaced = files_are_replaced;
        stage_expired_data_file(kv, trx, catalog, &row)?;
        if let ExpiredObjectCleanupPolicy::Schedule(cleanup_kind) = expired_object_cleanup_policy {
            let key = scheduled_data_file_cleanup_key(catalog, data_file_id);
            let value =
                encode_scheduled_data_cleanup_value(cleanup_kind, cleanup_schedule_start_micros);
            kv.stage_transaction_value(trx, &key, &value)?;
        }
    }
    let expired_delete_files = with_delete_files_of_dropped(
        kv,
        catalog,
        expired_delete_files,
        &data_file_context,
        &dropped_data_file_ids,
    )?;
    let expired_delete_file_tables = expired_delete_files
        .iter()
        .map(|expired| expired.table_id)
        .collect::<Vec<_>>();
    let expired_delete_files = CurrentDeleteFile::with_timeline_keys(
        kv,
        catalog,
        expired_delete_files
            .into_iter()
            .map(|expired| {
                let mut row = expired.delete_file;
                row.validity.end_order = Some(placeholder);
                row
            })
            .collect(),
    )?;
    for (table_id, expired) in expired_delete_file_tables
        .into_iter()
        .zip(&expired_delete_files)
    {
        stage_expired_delete_file(kv, trx, catalog, table_id, expired)?;
        if matches!(
            expired_object_cleanup_policy,
            ExpiredObjectCleanupPolicy::Schedule(_)
        ) {
            let key = scheduled_delete_file_cleanup_key(catalog, expired.row.delete_file_id);
            let value =
                encode_scheduled_delete_cleanup_value(table_id, cleanup_schedule_start_micros);
            kv.stage_transaction_value(trx, &key, &value)?;
        }
    }
    stats.stage(unit)?;
    kv.forget_known_rows();
    stage.finish(true);
    unit.mark_changed();
    Ok(StagedDataMutation {
        data_files,
        delete_files,
        partition_values,
        file_column_stats,
        flushed_inline_count: inline_flushes.len(),
        inline_file_deletion_count: inline_file_deletions.len(),
        dropped_data_file_count: dropped_data_file_ids.len(),
    })
}
