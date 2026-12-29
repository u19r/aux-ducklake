#[cfg(feature = "foundationdb")]
use std::collections::{BTreeMap, BTreeSet};

use crate::{
    CatalogId, CatalogResult, RawSnapshotSequence, SchemaRow, SnapshotTimestampBound, TableId,
    TableRow, runtime_catalog_snapshot::CatalogSnapshotIdKind,
    runtime_change_feed::ChangeFeedPayload, runtime_cleanup::OldFilesCleanupRequest,
    runtime_data_mutation_ops::RuntimeDataMutation, runtime_file_listing::ListDataFilesAtPayload,
    runtime_protocol::RuntimePayload, runtime_snapshots::ListSnapshotsPayload,
};
#[cfg(feature = "foundationdb")]
use crate::{
    DataFileId, DataFileRow, DeleteFileRow, DuckLakeSnapshotId, FdbOrderedCatalogKv,
    FilePartitionValueRow,
    fdb_commit_unit::{FdbCommitOutcome, FdbCommitRequest, FdbCommitUnit, ProposedSequence},
    fdb_data_mutations::{
        FdbAppendPartitionExpectation, FdbMutationPlan, FdbMutationReadContext, StagedDataMutation,
        stage_data_mutation,
    },
    fdb_tables::table_metadata_recovery_attempt_id,
    keys::data_file_key,
    kv::OrderedCatalogKv,
    latest_snapshot,
    runtime_catalog_snapshot::{
        catalog_snapshot_payload_with_kind, conflict_snapshot_payload, public_snapshot_payload,
        snapshot_payload,
    },
    runtime_change_feed::{data_file_changes_payload, table_deletions_payload},
    runtime_cleanup::{known_files_cleanup_payload, old_files_cleanup_payload},
    runtime_file_listing::foundationdb_data_files_at_payload,
    runtime_snapshots::list_snapshots_payload,
    runtime_trace::RuntimeSpan,
    snapshot_by_timestamp,
    table_store::load_current_table_rows,
};
#[cfg(feature = "foundationdb")]
use crate::{
    inline_data::{inline_live_rows_key, live_blocks_of},
    keys::inline_next_row_id_key,
};

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_get_foundationdb_snapshot(catalog: CatalogId) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    snapshot_payload(
        &kv,
        catalog,
        crate::store::prepared_latest_snapshot(
            &kv,
            catalog,
            crate::catalog_request_read_set::CatalogHeaderProjection::Conflict,
        )?,
    )
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_get_foundationdb_conflict_snapshot(
    catalog: CatalogId,
) -> CatalogResult<RuntimePayload> {
    let kv = open_foundationdb_catalog()?;
    conflict_snapshot_payload(&kv, catalog)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_get_foundationdb_snapshot_at(
    catalog: CatalogId,
    snapshot_id: u64,
) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    public_snapshot_payload(&kv, catalog, DuckLakeSnapshotId(snapshot_id))
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_get_foundationdb_snapshot_at_timestamp(
    catalog: CatalogId,
    timestamp_micros: i64,
    bound: SnapshotTimestampBound,
) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    snapshot_payload(
        &kv,
        catalog,
        snapshot_by_timestamp(&kv, catalog, timestamp_micros, bound)?,
    )
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_get_foundationdb_catalog_for_snapshot(
    catalog: CatalogId,
    snapshot_id: u64,
    snapshot_kind: CatalogSnapshotIdKind,
) -> CatalogResult<RuntimePayload> {
    let kv = open_foundationdb_catalog()?.with_read_version()?;
    catalog_snapshot_payload_with_kind(&kv, catalog, DuckLakeSnapshotId(snapshot_id), snapshot_kind)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_list_foundationdb_snapshots(
    catalog: CatalogId,
    payload: ListSnapshotsPayload,
) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    list_snapshots_payload(&kv, catalog, payload)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_list_foundationdb_data_files_at(
    catalog: CatalogId,
    payload: ListDataFilesAtPayload,
) -> CatalogResult<RuntimePayload> {
    let kv = open_foundationdb_catalog()?;
    foundationdb_data_files_at_payload(&kv, catalog, payload)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_list_foundationdb_data_file_changes(
    catalog: CatalogId,
    payload: ChangeFeedPayload,
) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    data_file_changes_payload(&kv, catalog, payload)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_list_foundationdb_table_deletions(
    catalog: CatalogId,
    payload: ChangeFeedPayload,
) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    table_deletions_payload(&kv, catalog, payload)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_list_foundationdb_old_files_for_cleanup(
    catalog: CatalogId,
    request: OldFilesCleanupRequest,
) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    old_files_cleanup_payload(&kv, catalog, request)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_list_foundationdb_known_files_for_cleanup(
    catalog: CatalogId,
) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    known_files_cleanup_payload(&kv, catalog)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_touch_catalog(catalog: CatalogId) -> CatalogResult<()> {
    let kv = open_foundationdb_catalog()?;
    latest_snapshot(&kv, catalog)?;
    Ok(())
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_metadata_exists(catalog: CatalogId) -> CatalogResult<bool> {
    let kv = open_foundationdb_catalog()?;
    Ok(latest_snapshot(&kv, catalog)?.is_some())
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_initialize_ducklake(
    catalog: CatalogId,
    metadata: &[crate::MetadataSettingRow],
) -> CatalogResult<crate::CatalogOrderId> {
    let kv = open_foundationdb_catalog()?;
    Ok(kv
        .initialize_catalog_with_metadata_if_absent_versionstamped(catalog, metadata)?
        .order)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_create_schemas(
    catalog: CatalogId,
    schemas: Vec<SchemaRow>,
    commit_raw_snapshot: Option<RawSnapshotSequence>,
) -> CatalogResult<Vec<SchemaRow>> {
    let kv = open_foundationdb_catalog()?;
    kv.create_schemas_versionstamped(catalog, schemas, commit_raw_snapshot)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_drop_schemas(
    catalog: CatalogId,
    schema_ids: &[crate::SchemaId],
) -> CatalogResult<Vec<SchemaRow>> {
    let kv = open_foundationdb_catalog()?;
    kv.drop_schemas_versionstamped(catalog, schema_ids)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_create_tables(
    catalog: CatalogId,
    tables: Vec<TableRow>,
    commit_raw_snapshot: Option<RawSnapshotSequence>,
) -> CatalogResult<Vec<TableRow>> {
    let kv = open_foundationdb_catalog()?;
    let recovery_id = table_metadata_recovery_attempt_id(1, &[], &tables);
    kv.create_tables_versionstamped(catalog, tables, commit_raw_snapshot, None, recovery_id)
}

/// The inline-row changes that commit together with a data mutation.
#[cfg(feature = "foundationdb")]
#[derive(Clone, Default)]
pub(crate) struct RuntimeInlineMutations {
    pub(crate) rows: Vec<crate::runtime_inline_ops::RuntimeInlineRows>,
    pub(crate) deletes: Vec<crate::runtime_inline_ops::RuntimeInlineDelete>,
}

/// The most blocks of inline rows that a commit reads before it needs them.
#[cfg(feature = "foundationdb")]
const MAX_KNOWN_INLINE_BLOCKS: usize = 256;

#[cfg(feature = "foundationdb")]
impl RuntimeInlineMutations {
    pub(crate) fn table_ids(&self) -> impl Iterator<Item = crate::TableId> {
        self.rows
            .iter()
            .map(|rows| rows.table_id)
            .chain(self.delete_targets().map(|target| target.table_id))
    }

    fn delete_targets(
        &self,
    ) -> impl Iterator<Item = &crate::runtime_inline_ops::RuntimeInlineDeleteTarget> {
        self.deletes.iter().flat_map(|delete| &delete.targets)
    }

    pub(crate) fn build_read_keys(&self, catalog: CatalogId) -> Vec<Vec<u8>> {
        let mut keys = self
            .rows
            .iter()
            .map(|rows| {
                let schema_id = crate::SchemaId(rows.schema_version);
                inline_next_row_id_key(catalog, rows.table_id, schema_id)
            })
            .collect::<Vec<_>>();
        for target in self.delete_targets() {
            let Ok(Some((table_id, schema_id))) =
                crate::runtime_inline_ops::generated_inline_table_ids(&target.table_name)
            else {
                continue;
            };
            keys.push(inline_next_row_id_key(catalog, table_id, schema_id));
            keys.extend(
                live_blocks_of(target.row_ids.iter().copied())
                    .into_iter()
                    .take(MAX_KNOWN_INLINE_BLOCKS)
                    .map(|block| inline_live_rows_key(catalog, table_id, schema_id, block)),
            );
        }
        keys
    }
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_commit_data_mutation(
    catalog: CatalogId,
    mutation: &RuntimeDataMutation,
) -> CatalogResult<(crate::DataMutationCommit, Vec<crate::TableId>)> {
    let kv = open_foundationdb_catalog()?;
    let request = FdbCommitRequest {
        catalog,
        sequence: ProposedSequence::from_attempt_id(
            mutation
                .proposed_commit_snapshot
                .map(crate::runtime_snapshot_range::ProposedCommitSnapshot::commit_attempt_id),
            ProposedSequence::Exactly,
        )?,
        commit_metadata: mutation.commit_metadata.clone(),
        recovery_id: mutation.recovery_attempt_id,
        known_keys: Vec::new(),
        known_ranges: Vec::new(),
    };
    let outcome = kv.commit_unit(&request, |unit| {
        stage_runtime_data_mutation(unit, mutation.clone(), RuntimeInlineMutations::default())
    })?;
    let commit = match outcome {
        FdbCommitOutcome::Committed { staged, order } => staged.into_commit(&kv, catalog, order),
        FdbCommitOutcome::Unchanged(_) | FdbCommitOutcome::AlreadyCommitted(_) => {
            crate::DataMutationCommit::default()
        }
    };
    let affected_table_ids = crate::runtime_data_mutation_ops::affected_table_ids(mutation)?;
    Ok((commit, affected_table_ids))
}

/// Resolves and validates a data mutation and its inline rows at the unit's
/// read version, then stages them.
#[cfg(feature = "foundationdb")]
pub(crate) fn stage_runtime_data_mutation(
    unit: &FdbCommitUnit,
    mut mutation: RuntimeDataMutation,
    inline: RuntimeInlineMutations,
) -> CatalogResult<StagedDataMutation> {
    let kv = &unit.kv;
    let catalog = unit.catalog;
    let stage = RuntimeSpan::enter("method.runtime_foundationdb_data_mutation.ResolveVisibility");
    crate::runtime_data_mutation_ops::resolve_data_file_visibility(kv, catalog, &mut mutation)?;
    stage.finish(true);
    let stage = RuntimeSpan::enter("method.runtime_foundationdb_data_mutation.RejectStale");
    let read_context = reject_stale_data_mutation(kv, catalog, &mutation)?;
    stage.finish(true);
    let stage = RuntimeSpan::enter("method.runtime_foundationdb_data_mutation.PrepareInline");
    let inline_mutation =
        crate::runtime_foundationdb_inline::prepare_foundationdb_inline_mutations(
            kv,
            catalog,
            inline.rows,
            inline.deletes,
        )?;
    stage.finish(true);
    stage_data_mutation(
        unit,
        FdbMutationPlan::for_mutation(
            crate::FdbDataMutation {
                data_files: mutation.data_files,
                delete_files: mutation.delete_files,
                inline_flushes: mutation.inline_flushes,
                partition_values: mutation.partition_values,
                inline_file_deletions: mutation.inline_file_deletions,
                file_column_stats: mutation.file_column_stats,
                dropped_data_file_ids: mutation.dropped_data_file_ids,
            },
            inline_mutation,
            read_context,
        ),
    )
}

#[cfg(feature = "foundationdb")]
fn reject_stale_data_mutation(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    mutation: &RuntimeDataMutation,
) -> CatalogResult<FdbMutationReadContext> {
    let stage =
        RuntimeSpan::enter("method.runtime_foundationdb_data_mutation.RejectStaleResolveSnapshot");
    let read_snapshot = if let Some(read_snapshot) = mutation.read_snapshot {
        crate::snapshot_by_raw_sequence(kv, catalog, crate::RawSnapshotSequence(read_snapshot.0))?
    } else if let Some(flush_snapshot) = mutation
        .inline_flushes
        .iter()
        .map(|flush| flush.flush_snapshot_sequence)
        .max()
    {
        crate::snapshot_by_raw_sequence(kv, catalog, flush_snapshot)?
    } else {
        None
    };
    stage.finish(true);
    let Some(read_snapshot) = read_snapshot else {
        return Ok(crate::fdb_data_mutations::FdbMutationReadContext {
            snapshot_fence: mutation.snapshot_fence,
            ..Default::default()
        });
    };
    let stage = RuntimeSpan::enter("method.runtime_foundationdb_data_mutation.RejectStaleLatest");
    let latest = latest_snapshot(kv, catalog)?;
    stage.finish(true);
    for flush in &mutation.inline_flushes {
        reject_flushed_rows_changed_after_read(kv, catalog, flush, read_snapshot.order)?;
    }
    let stage = RuntimeSpan::enter("method.runtime_foundationdb_data_mutation.RejectStaleAppend");
    let append_partitions = append_partition_expectations(
        &mutation.data_files,
        &mutation.partition_values,
        &mutation.file_partition_sets,
        &mutation.transaction_partition_specs,
        &mutation
            .inline_flushes
            .iter()
            .map(|flush| flush.table_id)
            .collect(),
    );
    stage.finish(true);
    let stage = RuntimeSpan::enter("method.runtime_foundationdb_data_mutation.RejectStaleDeletes");
    let preloaded_data_files = reject_delete_targets_changed_after_read(
        kv,
        catalog,
        read_snapshot.order,
        latest.as_ref().map(|snapshot| snapshot.order),
        &mutation.data_files,
        &mutation.delete_files,
        &mutation.dropped_data_file_ids,
    )?;
    stage.finish(true);
    Ok(crate::fdb_data_mutations::FdbMutationReadContext {
        snapshot_fence: mutation.snapshot_fence,
        order: Some(read_snapshot.order),
        data_files: preloaded_data_files,
        append_partitions,
    })
}

/// A flushed file holds the rows that were live at `read_order`. A row deleted
/// since then would come back to life with the file, and a row that another
/// flush moved since then would appear twice.
#[cfg(feature = "foundationdb")]
fn reject_flushed_rows_changed_after_read(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    flush: &crate::InlineTableFlush,
    read_order: crate::CatalogOrderId,
) -> CatalogResult<()> {
    if !flush.flush_inline_data {
        return Ok(());
    }
    let conflict = |change: &str| {
        crate::CatalogError::InvalidMutation(format!(
            "conflict flushing inline data: rows of table {} were {change} after read snapshot",
            flush.table_id.0
        ))
    };
    if crate::inline_change_feed::has_inline_row_deletion_after(
        kv,
        catalog,
        flush.table_id,
        flush.schema_id,
        read_order,
    )? {
        return Err(conflict("deleted"));
    }
    if crate::inline_data::has_inline_flush_after(
        kv,
        catalog,
        flush.table_id,
        flush.schema_id,
        read_order,
    )? {
        return Err(conflict("flushed"));
    }
    if crate::file_history::has_reclaimed_after(kv, catalog, flush.table_id, read_order)? {
        return Err(conflict("moved and cleaned up"));
    }
    Ok(())
}

#[cfg(feature = "foundationdb")]
fn append_partition_expectations(
    data_files: &[DataFileRow],
    partition_values: &[FilePartitionValueRow],
    file_partition_sets: &[crate::runtime_data_mutation_ops::RuntimeFilePartitionSet],
    transaction_partition_specs: &BTreeSet<(TableId, u64)>,
    flushed_tables: &BTreeSet<TableId>,
) -> Vec<FdbAppendPartitionExpectation> {
    let partition_sets = file_partition_sets
        .iter()
        .map(|set| (set.data_file_id, set))
        .collect::<BTreeMap<_, _>>();
    let mut value_counts = BTreeMap::<DataFileId, usize>::new();
    for value in partition_values {
        *value_counts.entry(value.data_file_id).or_default() += 1;
    }
    data_files
        .iter()
        .map(|data_file| {
            let partition_set = partition_sets.get(&data_file.data_file_id);
            let set_in_transaction = match data_file.partition_id {
                Some(id) => transaction_partition_specs.contains(&(data_file.table_id, id)),
                None => transaction_partition_specs
                    .iter()
                    .any(|(table_id, _)| *table_id == data_file.table_id),
            };
            FdbAppendPartitionExpectation {
                data_file_id: data_file.data_file_id,
                table_id: data_file.table_id,
                partition_table_id: partition_set.map(|set| set.table_id),
                partition_id: partition_set.map(|set| set.partition_id),
                value_count: value_counts
                    .get(&data_file.data_file_id)
                    .copied()
                    .unwrap_or_default(),
                allows_other_specs: set_in_transaction
                    || flushed_tables.contains(&data_file.table_id),
            }
        })
        .collect()
}

#[cfg(feature = "foundationdb")]
fn reject_delete_targets_changed_after_read(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    read_order: crate::CatalogOrderId,
    latest_order: Option<crate::CatalogOrderId>,
    data_files: &[DataFileRow],
    delete_files: &[DeleteFileRow],
    dropped_data_file_ids: &[DataFileId],
) -> CatalogResult<Vec<DataFileRow>> {
    let appended_data_file_ids = data_files
        .iter()
        .map(|row| row.data_file_id)
        .collect::<BTreeSet<_>>();
    let target_ids = delete_files
        .iter()
        .map(|row| row.data_file_id)
        .chain(dropped_data_file_ids.iter().copied())
        .filter(|data_file_id| !appended_data_file_ids.contains(data_file_id))
        .collect::<BTreeSet<_>>();
    let target_files = load_data_files_for_conflict_check(kv, catalog, &target_ids)?;
    if target_files.is_empty() {
        return Ok(target_files);
    }
    if latest_order != Some(read_order) {
        reject_target_tables_changed_after_read(kv, catalog, read_order, &target_files)?;
    }
    for row in target_files
        .iter()
        .filter(|row| row.validity.begin_order <= read_order)
    {
        if row
            .validity
            .end_order
            .is_some_and(|end_order| end_order > read_order)
        {
            return Err(crate::CatalogError::InvalidMutation(format!(
                "conflict committing data mutation: data file {} was dropped after read snapshot",
                row.data_file_id.0
            )));
        }
    }
    Ok(target_files)
}

#[cfg(feature = "foundationdb")]
fn reject_target_tables_changed_after_read(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    read_order: crate::CatalogOrderId,
    data_files: &[DataFileRow],
) -> CatalogResult<()> {
    let table_ids = data_files
        .iter()
        .map(|row| row.table_id)
        .collect::<BTreeSet<_>>();
    let current_tables = load_current_table_rows(kv, catalog, &table_ids)?
        .into_iter()
        .map(|table| (table.table_id, table))
        .collect::<BTreeMap<_, _>>();
    for table_id in table_ids {
        let Some(read_table) = crate::load_table_at(kv, catalog, table_id, read_order)? else {
            continue;
        };
        let Some(current_table) = current_tables.get(&table_id) else {
            return Err(crate::CatalogError::InvalidMutation(format!(
                "conflict committing data mutation: table {} was dropped after read snapshot",
                table_id.0
            )));
        };
        if read_table.columns != current_table.columns
            || read_table.partition != current_table.partition
        {
            return Err(crate::CatalogError::InvalidMutation(format!(
                "conflict committing data mutation: another transaction has altered it; table {} \
                 changed after read snapshot",
                table_id.0
            )));
        }
    }
    Ok(())
}

#[cfg(feature = "foundationdb")]
fn load_data_files_for_conflict_check(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    data_file_ids: &BTreeSet<DataFileId>,
) -> CatalogResult<Vec<DataFileRow>> {
    let keys = data_file_ids
        .iter()
        .map(|data_file_id| data_file_key(catalog, *data_file_id))
        .collect::<Vec<_>>();
    data_file_ids
        .iter()
        .copied()
        .zip(kv.batch_get(&keys)?)
        .map(|(data_file_id, value)| {
            let Some(value) = value else {
                return Err(crate::CatalogError::NotFound("data file"));
            };
            let row = DataFileRow::decode(&value)?;
            if row.data_file_id != data_file_id {
                return Err(crate::CatalogError::Decode(format!(
                    "data file key {} decoded as data file {}",
                    data_file_id.0, row.data_file_id.0
                )));
            }
            Ok(row)
        })
        .collect()
}

#[cfg(feature = "foundationdb")]
const DEFAULT_FDB_PREFIX: &str = "dl/";

#[cfg(feature = "foundationdb")]
fn foundationdb_key_prefix_from_env() -> String {
    foundationdb_key_prefix(std::env::var("AUX_DUCKLAKE_FDB_PREFIX").ok())
}

#[cfg(feature = "foundationdb")]
fn foundationdb_key_prefix(configured: Option<String>) -> String {
    configured.unwrap_or_else(|| DEFAULT_FDB_PREFIX.to_owned())
}

#[cfg(feature = "foundationdb")]
pub(crate) fn open_foundationdb_catalog() -> CatalogResult<FdbOrderedCatalogKv> {
    let key_prefix = foundationdb_key_prefix_from_env();
    let cluster_file = std::env::var("AUX_DUCKLAKE_FDB_CLUSTER_FILE").ok();
    FdbOrderedCatalogKv::open_with_prefix(cluster_file.as_deref(), key_prefix.as_bytes())
}

#[cfg(all(test, feature = "foundationdb"))]
#[cfg(test)]
#[path = "runtime_foundationdb_tests.rs"]
mod runtime_foundationdb_tests;

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_get_foundationdb_snapshot(_catalog: CatalogId) -> CatalogResult<Vec<u8>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_get_foundationdb_conflict_snapshot(
    _catalog: CatalogId,
) -> CatalogResult<RuntimePayload> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_get_foundationdb_snapshot_at(
    _catalog: CatalogId,
    _snapshot_id: u64,
) -> CatalogResult<Vec<u8>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_get_foundationdb_snapshot_at_timestamp(
    _catalog: CatalogId,
    _timestamp_micros: i64,
    _bound: SnapshotTimestampBound,
) -> CatalogResult<Vec<u8>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_get_foundationdb_catalog_for_snapshot(
    _catalog: CatalogId,
    _snapshot_id: u64,
    _snapshot_kind: CatalogSnapshotIdKind,
) -> CatalogResult<RuntimePayload> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_list_foundationdb_snapshots(
    _catalog: CatalogId,
    _payload: ListSnapshotsPayload,
) -> CatalogResult<Vec<u8>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_list_foundationdb_snapshot_changes_after(
    _catalog: CatalogId,
    _base_snapshot_id: crate::DuckLakeSnapshotId,
) -> CatalogResult<Vec<u8>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_list_foundationdb_data_files_at(
    _catalog: CatalogId,
    _payload: ListDataFilesAtPayload,
) -> CatalogResult<RuntimePayload> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_list_foundationdb_data_file_changes(
    _catalog: CatalogId,
    _payload: ChangeFeedPayload,
) -> CatalogResult<Vec<u8>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_list_foundationdb_table_deletions(
    _catalog: CatalogId,
    _payload: ChangeFeedPayload,
) -> CatalogResult<Vec<u8>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_list_foundationdb_old_files_for_cleanup(
    _catalog: CatalogId,
    _request: OldFilesCleanupRequest,
) -> CatalogResult<Vec<u8>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_list_foundationdb_known_files_for_cleanup(
    _catalog: CatalogId,
) -> CatalogResult<Vec<u8>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_touch_catalog(_catalog: CatalogId) -> CatalogResult<()> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_metadata_exists(_catalog: CatalogId) -> CatalogResult<bool> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_initialize_ducklake(
    _catalog: CatalogId,
    _metadata: &[crate::MetadataSettingRow],
) -> CatalogResult<crate::CatalogOrderId> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_create_schemas(
    _catalog: CatalogId,
    _schemas: Vec<SchemaRow>,
    _commit_raw_snapshot: Option<RawSnapshotSequence>,
) -> CatalogResult<Vec<SchemaRow>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_drop_schemas(
    _catalog: CatalogId,
    _schema_ids: &[crate::SchemaId],
) -> CatalogResult<Vec<SchemaRow>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_create_tables(
    _catalog: CatalogId,
    _tables: Vec<TableRow>,
    _commit_raw_snapshot: Option<RawSnapshotSequence>,
) -> CatalogResult<Vec<TableRow>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_commit_data_mutation(
    _catalog: CatalogId,
    _mutation: &RuntimeDataMutation,
) -> CatalogResult<(crate::DataMutationCommit, Vec<crate::TableId>)> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
fn foundationdb_runtime_error<T>() -> CatalogResult<T> {
    Err(crate::CatalogError::Backend(
        "foundationdb runtime requires ducklake-catalog --features foundationdb".to_owned(),
    ))
}
