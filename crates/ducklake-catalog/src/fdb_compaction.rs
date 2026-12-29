use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
use crate::fdb_cleanup::scan_range_all_with_kv_budget;
use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogOrderKind, CatalogResult, ColumnId,
    DataFileChange, DataFileChangeKind, DataFileId, DataFileRow, DeleteFileId, DeleteFileRow,
    ExactBounds, FdbOrderedCatalogKv, FileColumnStatsRow, MergeAdjacentCompaction, RangeItem,
    RewriteDeleteCompaction, TableId,
    compaction_store::{
        merge_adjacent_file_column_stats, reject_merge_source_conflicts_since_base,
        rewrite_delete_file_column_stats,
    },
    fdb_cleanup::{SyncFdbScanBudget, SyncFdbScanRequest, scan_range_all_with_budget},
    fdb_commit_unit::{FdbCommitRequest, FdbCommitUnit},
    fdb_data_mutations::{
        FdbCompactionMutation, FdbExpiredDeleteFile, FdbMutationPlan, FdbRewriteDeleteMutation,
    },
    file_partitions::list_file_partition_values_for_data_files,
    file_stats::list_file_column_stats_for_data_file_ids,
    file_visibility::current_delete_file_ids,
    inline_data::{
        InlineFileDeletionEntry, list_inline_file_deletions_for_data_files_at,
        scan_inline_file_deletions,
    },
    keys::{
        data_file_key, delete_file_key, delete_file_timeline_order_from_key,
        delete_file_timeline_scan_end, inline_file_deletion_file_prefix,
        inline_file_deletion_table_prefix,
    },
    kv::OrderedCatalogKv,
    store::latest_snapshot,
    table_store::load_current_table_row,
    typed_scalar::{
        CatalogScalarType, compare_typed_scalars, normalize_catalog_scalar_type,
        typed_extrema_are_invalid,
    },
};

impl FdbOrderedCatalogKv {
    pub fn commit_merge_adjacent_data_files_versionstamped(
        &self,
        catalog: CatalogId,
        compaction: MergeAdjacentCompaction,
    ) -> CatalogResult<MergeAdjacentCompaction> {
        self.commit_merge_adjacent_since(catalog, None, compaction)
    }

    /// Merges files unless another commit after `base_order` changed the table
    /// in a way that the merged files would hide.
    pub fn commit_merge_adjacent_data_files_versionstamped_with_conflict_check(
        &self,
        catalog: CatalogId,
        base_order: CatalogOrderId,
        compaction: MergeAdjacentCompaction,
    ) -> CatalogResult<MergeAdjacentCompaction> {
        self.commit_merge_adjacent_since(catalog, Some(base_order), compaction)
    }

    fn commit_merge_adjacent_since(
        &self,
        catalog: CatalogId,
        base_order: Option<CatalogOrderId>,
        compaction: MergeAdjacentCompaction,
    ) -> CatalogResult<MergeAdjacentCompaction> {
        let request = FdbCommitRequest::standalone(catalog, None);
        let commit = self.commit_data_mutation_plan(&request, |unit| {
            plan_merge_adjacent_compactions(unit, base_order, vec![compaction.clone()])
        })?;
        Ok(MergeAdjacentCompaction {
            new_files: commit.data_files,
            ..compaction
        })
    }

    pub fn commit_rewrite_delete_data_files_versionstamped(
        &self,
        catalog: CatalogId,
        compaction: RewriteDeleteCompaction,
    ) -> CatalogResult<RewriteDeleteCompaction> {
        self.commit_rewrite_delete_since(catalog, None, compaction)
    }

    /// Rewrites files unless another commit after `base_order` deleted rows
    /// from them or changed the table.
    pub fn commit_rewrite_delete_data_files_versionstamped_with_conflict_check(
        &self,
        catalog: CatalogId,
        base_order: CatalogOrderId,
        compaction: RewriteDeleteCompaction,
    ) -> CatalogResult<RewriteDeleteCompaction> {
        self.commit_rewrite_delete_since(catalog, Some(base_order), compaction)
    }

    fn commit_rewrite_delete_since(
        &self,
        catalog: CatalogId,
        base_order: Option<CatalogOrderId>,
        compaction: RewriteDeleteCompaction,
    ) -> CatalogResult<RewriteDeleteCompaction> {
        let request = FdbCommitRequest::standalone(catalog, None);
        let commit = self.commit_data_mutation_plan(&request, |unit| {
            plan_rewrite_delete_compactions(unit, base_order, vec![compaction.clone()])
        })?;
        Ok(RewriteDeleteCompaction {
            new_files: commit.data_files,
            ..compaction
        })
    }
}

/// Validates merges at the unit's read version. `base_order` is the snapshot
/// that the caller read the source files from.
pub(crate) fn plan_merge_adjacent_compactions(
    unit: &FdbCommitUnit,
    base_order: Option<CatalogOrderId>,
    compactions: Vec<MergeAdjacentCompaction>,
) -> CatalogResult<FdbMutationPlan> {
    let kv = &unit.kv;
    let catalog = unit.catalog;
    let mut mutation = FdbCompactionMutation::default();
    for mut compaction in compactions {
        reject_merge_shape(&compaction)?;
        reject_source_delete_files(kv, catalog, &compaction.source_file_ids)?;
        let source_context = MergeSourceContext::load(kv, catalog, &compaction)?;
        if let Some(base_order) = base_order {
            reject_merge_source_conflicts_since_base(
                kv,
                catalog,
                source_context.table_id(),
                base_order,
                unit.require_latest()?.order,
                &compaction.source_file_ids,
            )?;
            reject_inline_deletes_since_base(kv, catalog, &source_context, base_order)?;
        }
        normalize_merge_replacements(&source_context, &mut compaction)?;
        let file_column_stats = if compaction.file_column_stats.is_empty() {
            derive_merge_replacement_stats(
                kv,
                catalog,
                &source_context,
                &compaction.new_files,
                &compaction.partition_values,
            )?
        } else {
            merge_adjacent_file_column_stats(
                kv,
                catalog,
                &compaction.source_file_ids,
                &compaction.new_files,
                &compaction.file_column_stats,
            )?
        };
        mutation.data_files.extend(compaction.new_files);
        mutation
            .partition_values
            .extend(compaction.partition_values);
        mutation.file_column_stats.extend(file_column_stats);
        mutation
            .dropped_data_files
            .extend(source_context.sources().iter().cloned());
    }
    Ok(FdbMutationPlan::for_compaction(mutation))
}

/// Rejects a merge that misses rows deleted from its sources after the caller
/// read them.
fn reject_inline_deletes_since_base(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    source_context: &MergeSourceContext,
    base_order: CatalogOrderId,
) -> CatalogResult<()> {
    let table_id = source_context.table_id();
    let deleted = scan_inline_file_deletions(
        kv,
        catalog,
        &inline_file_deletion_table_prefix(catalog, table_id),
    )?;
    let newly_deleted = deleted
        .iter()
        .filter(|row| row.validity.begin_order > base_order)
        .map(|row| (row.data_file_id, row.validity.begin_order))
        .collect::<BTreeMap<_, _>>();
    let conflicting_changes = source_context
        .sources()
        .iter()
        .filter_map(|source| {
            Some(DataFileChange {
                table_id,
                order: *newly_deleted.get(&source.data_file_id)?,
                kind: DataFileChangeKind::Removed,
                data_file_id: source.data_file_id,
            })
        })
        .collect::<Vec<_>>();
    if conflicting_changes.is_empty() {
        return Ok(());
    }
    Err(CatalogError::LogicalConflict {
        table_id,
        conflicting_changes,
    })
}

/// Validates delete-file rewrites at the unit's read version. `base_order` is
/// the snapshot that the caller read the source files from.
pub(crate) fn plan_rewrite_delete_compactions(
    unit: &FdbCommitUnit,
    base_order: Option<CatalogOrderId>,
    compactions: Vec<RewriteDeleteCompaction>,
) -> CatalogResult<FdbMutationPlan> {
    let kv = &unit.kv;
    let catalog = unit.catalog;
    let mut mutation = FdbRewriteDeleteMutation::default();
    let mut scan_budget = SyncFdbScanBudget::new();
    for compaction in compactions {
        reject_rewrite_shape(&compaction)?;
        let source_context = RewriteSourceContext::load(
            kv,
            catalog,
            &compaction.source_file_ids,
            &compaction.new_files,
        )?;
        if let Some(base_order) = base_order {
            let through_order = unit.require_latest()?.order;
            reject_merge_source_conflicts_since_base(
                kv,
                catalog,
                source_context.table_id(),
                base_order,
                through_order,
                &compaction.source_file_ids,
            )?;
            reject_rewrite_source_delete_conflicts_since_base_fdb_with_budget(
                kv,
                catalog,
                source_context.table_id(),
                base_order,
                through_order,
                &compaction.source_file_ids,
                &mut scan_budget,
            )?;
        }
        reject_partition_spec_change(source_context.sources(), &compaction.new_files)?;
        let expired_delete_files = rewritten_delete_files(
            kv,
            catalog,
            source_context.table_id(),
            source_context.sources(),
        )?;
        let file_column_stats = rewrite_delete_file_column_stats(
            kv,
            catalog,
            &compaction.source_file_ids,
            &compaction.new_files,
            &compaction.file_column_stats,
        )?;
        mutation.data_files.extend(compaction.new_files);
        mutation
            .partition_values
            .extend(compaction.partition_values);
        mutation.file_column_stats.extend(file_column_stats);
        mutation
            .dropped_data_files
            .extend(source_context.sources().iter().cloned());
        mutation.expired_delete_files.extend(expired_delete_files);
        mutation.table_ids.push(source_context.table_id());
    }
    Ok(FdbMutationPlan::for_rewrite_delete(mutation))
}

#[cfg(test)]
fn reject_rewrite_source_delete_conflicts_since_base(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    base_order: CatalogOrderId,
    through_order: CatalogOrderId,
    source_file_ids: &[DataFileId],
) -> CatalogResult<()> {
    let request = RewriteSourceDeleteConflictRequest {
        catalog,
        table_id,
        base_order,
        through_order,
        source_file_ids,
    };
    let mut budget = SyncFdbScanBudget::new();
    reject_rewrite_source_delete_conflicts_with_scan(request, &mut budget, |request, budget| {
        scan_range_all_with_kv_budget(kv, request, budget)
    })
}

fn reject_rewrite_source_delete_conflicts_since_base_fdb_with_budget(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    base_order: CatalogOrderId,
    through_order: CatalogOrderId,
    source_file_ids: &[DataFileId],
    budget: &mut SyncFdbScanBudget,
) -> CatalogResult<()> {
    let request = RewriteSourceDeleteConflictRequest {
        catalog,
        table_id,
        base_order,
        through_order,
        source_file_ids,
    };
    reject_rewrite_source_delete_conflicts_with_scan(request, budget, |request, budget| {
        scan_range_all_with_budget(kv, request, budget)
    })
}

#[derive(Clone, Copy)]
struct RewriteSourceDeleteConflictRequest<'a> {
    catalog: CatalogId,
    table_id: TableId,
    base_order: CatalogOrderId,
    through_order: CatalogOrderId,
    source_file_ids: &'a [DataFileId],
}

fn reject_rewrite_source_delete_conflicts_with_scan<Scan>(
    request: RewriteSourceDeleteConflictRequest<'_>,
    budget: &mut SyncFdbScanBudget,
    mut scan: Scan,
) -> CatalogResult<()>
where
    Scan: FnMut(SyncFdbScanRequest, &mut SyncFdbScanBudget) -> CatalogResult<Vec<RangeItem>>,
{
    if request.through_order < request.base_order {
        return Err(CatalogError::InvalidMutation(
            "rewrite-delete source conflict end order cannot precede base order".to_owned(),
        ));
    }
    let order_kind = scan_order_kind(request.base_order, request.through_order);
    let source_file_ids = request
        .source_file_ids
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    let mut seen = BTreeSet::new();
    let mut conflicting_changes = Vec::new();
    for data_file_id in source_file_ids {
        for order in source_delete_file_change_orders_since_base(
            &mut scan,
            budget,
            request.catalog,
            data_file_id,
            request.base_order,
            request.through_order,
            order_kind,
        )? {
            push_rewrite_source_delete_conflict(
                &mut seen,
                &mut conflicting_changes,
                request.table_id,
                data_file_id,
                order,
            );
        }
        for order in source_inline_delete_change_orders_since_base(
            &mut scan,
            budget,
            request.catalog,
            request.table_id,
            data_file_id,
            request.base_order,
            request.through_order,
        )? {
            push_rewrite_source_delete_conflict(
                &mut seen,
                &mut conflicting_changes,
                request.table_id,
                data_file_id,
                order,
            );
        }
    }
    conflicting_changes.sort_by_key(|change| (change.order, change.data_file_id));
    if conflicting_changes.is_empty() {
        return Ok(());
    }
    Err(CatalogError::LogicalConflict {
        table_id: request.table_id,
        conflicting_changes,
    })
}

fn source_delete_file_change_orders_since_base<Scan>(
    scan: &mut Scan,
    budget: &mut SyncFdbScanBudget,
    catalog: CatalogId,
    data_file_id: DataFileId,
    base_order: CatalogOrderId,
    through_order: CatalogOrderId,
    order_kind: CatalogOrderKind,
) -> CatalogResult<Vec<CatalogOrderId>>
where
    Scan: FnMut(SyncFdbScanRequest, &mut SyncFdbScanBudget) -> CatalogResult<Vec<RangeItem>>,
{
    let start = delete_file_timeline_scan_end(catalog, data_file_id, base_order);
    let end = delete_file_timeline_scan_end(catalog, data_file_id, through_order);
    let mut orders = Vec::new();
    for item in scan(
        SyncFdbScanRequest::new(&start, &end, crate::RangeDirection::Forward),
        budget,
    )? {
        let order =
            delete_file_timeline_order_from_key(catalog, data_file_id, &item.key, order_kind)?;
        if base_order < order && order <= through_order {
            orders.push(order);
        }
    }
    Ok(orders)
}

fn source_inline_delete_change_orders_since_base<Scan>(
    scan: &mut Scan,
    budget: &mut SyncFdbScanBudget,
    catalog: CatalogId,
    table_id: TableId,
    data_file_id: DataFileId,
    base_order: CatalogOrderId,
    through_order: CatalogOrderId,
) -> CatalogResult<Vec<CatalogOrderId>>
where
    Scan: FnMut(SyncFdbScanRequest, &mut SyncFdbScanBudget) -> CatalogResult<Vec<RangeItem>>,
{
    let start = inline_file_deletion_scan_end(catalog, table_id, data_file_id, base_order);
    let end = inline_file_deletion_scan_end(catalog, table_id, data_file_id, through_order);
    let mut orders = Vec::new();
    for item in scan(
        SyncFdbScanRequest::new(&start, &end, crate::RangeDirection::Forward),
        budget,
    )? {
        let entry = InlineFileDeletionEntry::decode(catalog, &item)?;
        let order = entry.validity.begin_order;
        if base_order < order && order <= through_order {
            orders.push(order);
        }
    }
    Ok(orders)
}

fn inline_file_deletion_scan_end(
    catalog: CatalogId,
    table_id: TableId,
    data_file_id: DataFileId,
    snapshot_order: CatalogOrderId,
) -> Vec<u8> {
    let mut key = inline_file_deletion_file_prefix(catalog, table_id, data_file_id);
    key.extend_from_slice(&snapshot_order.as_bytes());
    key.push(0xff);
    key
}

fn push_rewrite_source_delete_conflict(
    seen: &mut BTreeSet<(CatalogOrderId, DataFileId)>,
    conflicting_changes: &mut Vec<DataFileChange>,
    table_id: TableId,
    data_file_id: DataFileId,
    order: CatalogOrderId,
) {
    if seen.insert((order, data_file_id)) {
        conflicting_changes.push(DataFileChange {
            table_id,
            order,
            kind: DataFileChangeKind::Removed,
            data_file_id,
        });
    }
}

fn scan_order_kind(base_order: CatalogOrderId, through_order: CatalogOrderId) -> CatalogOrderKind {
    if base_order.kind() == through_order.kind() {
        through_order.kind()
    } else {
        CatalogOrderKind::UuidV7
    }
}

fn reject_merge_shape(compaction: &MergeAdjacentCompaction) -> CatalogResult<()> {
    if compaction.source_file_ids.is_empty() {
        return Err(CatalogError::InvalidMutation(
            "merge-adjacent compaction requires source data files".to_owned(),
        ));
    }
    Ok(())
}

fn reject_rewrite_shape(compaction: &RewriteDeleteCompaction) -> CatalogResult<()> {
    if compaction.source_file_ids.is_empty() {
        return Err(CatalogError::InvalidMutation(
            "rewrite-delete compaction requires source data files".to_owned(),
        ));
    }
    Ok(())
}

fn reject_source_delete_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    source_file_ids: &[DataFileId],
) -> CatalogResult<()> {
    let current_delete_file_ids = current_delete_file_ids(kv, catalog, source_file_ids)?;
    for data_file_id in source_file_ids {
        if current_delete_file_ids.contains_key(data_file_id) {
            return Err(CatalogError::InvalidMutation(format!(
                "data file {} has delete files and cannot be merge-adjacent compacted",
                data_file_id.0
            )));
        }
    }
    Ok(())
}

fn normalize_merge_replacements(
    source_context: &MergeSourceContext,
    compaction: &mut MergeAdjacentCompaction,
) -> CatalogResult<()> {
    let sources = source_context.sources();
    reject_non_empty_sources_without_replacement(sources, &compaction.new_files)?;
    reject_partition_spec_change(sources, &compaction.new_files)?;
    clear_sparse_merge_replacement_row_ids(sources, &mut compaction.new_files);
    derive_merge_replacement_row_ids(sources, source_context.partition_values(), compaction)?;
    apply_merge_replacement_visibility(sources, source_context.partition_values(), compaction)?;
    Ok(())
}

fn reject_non_empty_sources_without_replacement(
    sources: &[DataFileRow],
    new_files: &[DataFileRow],
) -> CatalogResult<()> {
    if !new_files.is_empty() || sources.iter().all(|source| source.record_count == 0) {
        return Ok(());
    }
    Err(CatalogError::InvalidMutation(
        "merge-adjacent compaction cannot drop non-empty source files without a replacement"
            .to_owned(),
    ))
}

fn load_source_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    source_file_ids: &[DataFileId],
) -> CatalogResult<Vec<DataFileRow>> {
    let keys = source_file_ids
        .iter()
        .map(|source_file_id| data_file_key(catalog, *source_file_id))
        .collect::<Vec<_>>();
    source_file_ids
        .iter()
        .zip(kv.batch_get(&keys)?)
        .map(|(source_file_id, value)| {
            let Some(value) = value else {
                return Err(CatalogError::NotFound("data file"));
            };
            let row = DataFileRow::decode(&value)?;
            if row.data_file_id != *source_file_id {
                return Err(CatalogError::Decode(format!(
                    "data file key {} decoded as data file {}",
                    source_file_id.0, row.data_file_id.0
                )));
            }
            Ok(row)
        })
        .collect()
}

struct RewriteSourceContext {
    table_id: TableId,
    sources: Vec<DataFileRow>,
}

impl RewriteSourceContext {
    fn load(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        source_file_ids: &[DataFileId],
        new_files: &[DataFileRow],
    ) -> CatalogResult<Self> {
        let sources = load_source_files(kv, catalog, source_file_ids)?;
        let table_id = compaction_table_id_from_sources(&sources, new_files)?;
        Ok(Self { table_id, sources })
    }

    fn table_id(&self) -> TableId {
        self.table_id
    }

    fn sources(&self) -> &[DataFileRow] {
        &self.sources
    }
}

struct MergeSourceContext {
    table_id: TableId,
    sources: Vec<DataFileRow>,
    partition_values: Vec<crate::FilePartitionValueRow>,
}

impl MergeSourceContext {
    fn load(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        compaction: &MergeAdjacentCompaction,
    ) -> CatalogResult<Self> {
        let sources = load_source_files(kv, catalog, &compaction.source_file_ids)?;
        let table_id = compaction_table_id_from_sources(&sources, &compaction.new_files)?;
        let partition_values = if compaction.new_files.len() > 1 {
            list_partition_values_for_sources(kv, catalog, &sources)?
        } else {
            Vec::new()
        };
        Ok(Self {
            table_id,
            sources,
            partition_values,
        })
    }

    fn table_id(&self) -> TableId {
        self.table_id
    }

    fn sources(&self) -> &[DataFileRow] {
        &self.sources
    }

    fn partition_values(&self) -> &[crate::FilePartitionValueRow] {
        &self.partition_values
    }
}

fn derive_merge_replacement_stats(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    source_context: &MergeSourceContext,
    new_files: &[DataFileRow],
    partition_values: &[crate::FilePartitionValueRow],
) -> CatalogResult<Vec<FileColumnStatsRow>> {
    if new_files.is_empty() {
        return Ok(Vec::new());
    }
    let source_files = source_context.sources();
    let column_types = load_current_table_row(kv, catalog, source_context.table_id())?
        .map(|table| {
            table
                .columns
                .iter()
                .map(|column| {
                    (
                        column.column_id,
                        normalize_catalog_scalar_type(&column.column_type),
                    )
                })
                .collect::<BTreeMap<_, _>>()
        })
        .unwrap_or_default();
    let source_file_ids = source_files
        .iter()
        .map(|source| source.data_file_id)
        .collect::<Vec<_>>();
    let source_stats = list_file_column_stats_for_data_file_ids(kv, catalog, &source_file_ids)?;
    let source_partitions = source_context.partition_values();
    let source_groups = source_files_by_partition(source_files, source_partitions);
    let replacement_keys = partition_keys_by_file(new_files, partition_values);
    let stats_by_file = source_stats.iter().fold(
        BTreeMap::<DataFileId, Vec<&FileColumnStatsRow>>::new(),
        |mut grouped, row| {
            grouped.entry(row.data_file_id).or_default().push(row);
            grouped
        },
    );
    let all_sources = source_files.iter().collect::<Vec<_>>();
    let mut out = Vec::new();
    for new_file in new_files {
        let sources = if new_files.len() == 1 {
            all_sources.as_slice()
        } else {
            let key = replacement_keys
                .get(&new_file.data_file_id)
                .cloned()
                .unwrap_or_default();
            source_groups.get(&key).map_or(&[][..], Vec::as_slice)
        };
        let scoped_stats = sources
            .iter()
            .flat_map(|source| {
                stats_by_file
                    .get(&source.data_file_id)
                    .into_iter()
                    .flat_map(|rows| rows.iter().copied())
            })
            .cloned()
            .collect::<Vec<_>>();
        out.extend(merge_stats_for_replacement(
            &scoped_stats,
            sources,
            new_file,
            &column_types,
        ));
    }
    Ok(out)
}

fn merge_stats_for_replacement(
    all_stats: &[FileColumnStatsRow],
    sources: &[&DataFileRow],
    new_file: &DataFileRow,
    column_types: &BTreeMap<ColumnId, CatalogScalarType>,
) -> Vec<FileColumnStatsRow> {
    let mut rows = Vec::new();
    let source_record_counts = sources
        .iter()
        .map(|source| (source.data_file_id, source.record_count))
        .collect::<BTreeMap<_, _>>();
    let mut stats_by_column = BTreeMap::<ColumnId, Vec<&FileColumnStatsRow>>::new();
    for stat in all_stats {
        if source_record_counts.contains_key(&stat.data_file_id) {
            stats_by_column
                .entry(stat.column_id)
                .or_default()
                .push(stat);
        }
    }
    for (column_id, source_stats) in stats_by_column {
        let files_with_stats = source_stats
            .iter()
            .map(|row| row.data_file_id)
            .collect::<BTreeSet<_>>();
        let missing_column_nulls = sources
            .iter()
            .filter(|source| !files_with_stats.contains(&source.data_file_id))
            .map(|source| source.record_count)
            .sum::<u64>();
        let scalar_type = column_types.get(&column_id).copied().unwrap_or_default();
        let (min_value, max_value) = merge_stat_extrema(&source_stats, scalar_type);
        rows.push(FileColumnStatsRow {
            data_file_id: new_file.data_file_id,
            table_id: new_file.table_id,
            column_id,
            value_count: source_stats.iter().map(|row| row.value_count).sum(),
            null_count: source_stats.iter().map(|row| row.null_count).sum::<u64>()
                + missing_column_nulls,
            min_value,
            max_value,
            extra_stats: None,
            contains_nan: source_stats
                .iter()
                .map(|row| row.contains_nan)
                .try_fold(false, |any, contains_nan| Some(any | contains_nan?)),
            exact_bounds: ExactBounds::default(),
        });
    }
    rows
}

fn merge_stat_extrema(
    source_stats: &[&FileColumnStatsRow],
    scalar_type: CatalogScalarType,
) -> (Option<String>, Option<String>) {
    let mut min_value = None;
    let mut max_value = None;
    for row in source_stats {
        if typed_extrema_are_invalid(
            scalar_type,
            row.value_count,
            row.null_count,
            row.min_value.as_deref(),
            row.max_value.as_deref(),
        ) {
            return (None, None);
        }
        if let Some(value) = row.min_value.as_ref()
            && min_value.as_deref().is_none_or(|current| {
                compare_typed_scalars(scalar_type, value, current)
                    .is_some_and(|ordering| ordering.is_lt())
            })
        {
            min_value = Some(value.clone());
        }
        if let Some(value) = row.max_value.as_ref()
            && max_value.as_deref().is_none_or(|current| {
                compare_typed_scalars(scalar_type, value, current)
                    .is_some_and(|ordering| ordering.is_gt())
            })
        {
            max_value = Some(value.clone());
        }
    }
    (min_value, max_value)
}

fn derive_merge_replacement_row_ids(
    sources: &[DataFileRow],
    source_partition_values: &[crate::FilePartitionValueRow],
    compaction: &mut MergeAdjacentCompaction,
) -> CatalogResult<()> {
    if compaction
        .new_files
        .iter()
        .all(|file| file.row_id_start_known)
    {
        return Ok(());
    }
    if compaction.new_files.len() == 1 {
        let source_refs = sources.iter().collect::<Vec<_>>();
        if !source_row_ranges_are_contiguous_for_record_count(
            &source_refs,
            compaction.new_files[0].record_count,
        ) {
            return Ok(());
        }
        let row_id_start = sources
            .iter()
            .filter(|source| source.row_id_start_known)
            .map(|source| source.row_id_start)
            .min()
            .ok_or_else(|| {
                CatalogError::InvalidMutation(
                    "merge-adjacent compaction requires source row id metadata".to_owned(),
                )
            })?;
        let replacement = &mut compaction.new_files[0];
        replacement.row_id_start = row_id_start;
        replacement.row_id_start_known = true;
        return Ok(());
    }
    derive_partitioned_merge_replacement_row_ids(sources, source_partition_values, compaction)
}

fn derive_partitioned_merge_replacement_row_ids(
    sources: &[DataFileRow],
    source_partition_values: &[crate::FilePartitionValueRow],
    compaction: &mut MergeAdjacentCompaction,
) -> CatalogResult<()> {
    let source_groups = source_files_by_partition(sources, source_partition_values);
    let replacement_keys =
        partition_keys_by_file(&compaction.new_files, &compaction.partition_values);
    for new_file in compaction
        .new_files
        .iter_mut()
        .filter(|file| !file.row_id_start_known)
    {
        let new_key = replacement_keys
            .get(&new_file.data_file_id)
            .cloned()
            .unwrap_or_default();
        let matching_sources = source_groups.get(&new_key).map_or(&[][..], Vec::as_slice);
        if !source_row_ranges_are_contiguous_for_record_count(
            matching_sources,
            new_file.record_count,
        ) {
            continue;
        }
        let row_id_start = matching_sources
            .iter()
            .filter(|source| source.row_id_start_known)
            .map(|source| source.row_id_start)
            .min()
            .ok_or_else(|| {
                CatalogError::InvalidMutation(
                    "merge-adjacent compaction replacements require row id metadata".to_owned(),
                )
            })?;
        new_file.row_id_start = row_id_start;
        new_file.row_id_start_known = true;
    }
    Ok(())
}

/// A partition spec and the values that a file has for its keys.
type FilePartitionKey = (Option<u64>, Vec<(u32, String)>);

fn partition_keys_by_file(
    files: &[DataFileRow],
    partition_values: &[crate::FilePartitionValueRow],
) -> BTreeMap<DataFileId, FilePartitionKey> {
    let mut keys = files
        .iter()
        .map(|file| (file.data_file_id, (file.partition_id, Vec::new())))
        .collect::<BTreeMap<_, _>>();
    for row in partition_values {
        if let Some((_, values)) = keys.get_mut(&row.data_file_id) {
            values.push((row.partition_key_index.0, row.partition_value.clone()));
        }
    }
    for (_, values) in keys.values_mut() {
        values.sort();
    }
    keys
}

/// Partition values keep their meaning only in the spec they were written with.
fn reject_partition_spec_change(
    sources: &[DataFileRow],
    new_files: &[DataFileRow],
) -> CatalogResult<()> {
    for new_file in new_files {
        if !sources
            .iter()
            .any(|source| source.partition_id == new_file.partition_id)
        {
            return Err(CatalogError::InvalidMutation(format!(
                "compaction replacement data file {} has a partition spec that no source file has",
                new_file.data_file_id.0
            )));
        }
    }
    Ok(())
}

fn source_files_by_partition<'a>(
    sources: &'a [DataFileRow],
    partition_values: &[crate::FilePartitionValueRow],
) -> BTreeMap<FilePartitionKey, Vec<&'a DataFileRow>> {
    let keys = partition_keys_by_file(sources, partition_values);
    let mut grouped = BTreeMap::<FilePartitionKey, Vec<&DataFileRow>>::new();
    for source in sources {
        grouped
            .entry(keys.get(&source.data_file_id).cloned().unwrap_or_default())
            .or_default()
            .push(source);
    }
    grouped
}

#[cfg(test)]
fn list_partition_values_for_source_file_ids(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    source_file_ids: &[DataFileId],
) -> CatalogResult<Vec<crate::FilePartitionValueRow>> {
    let source_file_ids = source_file_ids.iter().copied();
    list_partition_values_for_source_ids(kv, catalog, source_file_ids)
}

fn list_partition_values_for_sources(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    sources: &[DataFileRow],
) -> CatalogResult<Vec<crate::FilePartitionValueRow>> {
    let source_file_ids = sources.iter().map(|source| source.data_file_id);
    list_partition_values_for_source_ids(kv, catalog, source_file_ids)
}

fn list_partition_values_for_source_ids(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    source_file_ids: impl IntoIterator<Item = DataFileId>,
) -> CatalogResult<Vec<crate::FilePartitionValueRow>> {
    let source_file_ids = source_file_ids.into_iter().collect::<BTreeSet<_>>();
    list_file_partition_values_for_data_files(kv, catalog, &source_file_ids)
}

fn clear_sparse_merge_replacement_row_ids(sources: &[DataFileRow], new_files: &mut [DataFileRow]) {
    if new_files.len() != 1 {
        return;
    }
    let source_refs = sources.iter().collect::<Vec<_>>();
    if source_row_ranges_are_contiguous_for_record_count(&source_refs, new_files[0].record_count) {
        return;
    }
    new_files[0].row_id_start = 0;
    new_files[0].row_id_start_known = false;
}

fn source_row_ranges_are_contiguous_for_record_count(
    sources: &[&DataFileRow],
    record_count: u64,
) -> bool {
    if sources.is_empty() {
        return record_count == 0;
    }
    let mut ranges = Vec::with_capacity(sources.len());
    for source in sources {
        if !source.row_id_start_known {
            return false;
        }
        if source.record_count == 0 {
            continue;
        }
        ranges.push((
            source.row_id_start,
            source.row_id_start.saturating_add(source.record_count),
        ));
    }
    ranges.sort();
    let Some((first_start, first_end)) = ranges.first().copied() else {
        return record_count == 0;
    };
    let mut end = first_end;
    for (start, next_end) in ranges.into_iter().skip(1) {
        if start != end {
            return false;
        }
        end = next_end;
    }
    end.saturating_sub(first_start) == record_count
}

fn apply_merge_replacement_visibility(
    sources: &[DataFileRow],
    source_partition_values: &[crate::FilePartitionValueRow],
    compaction: &mut MergeAdjacentCompaction,
) -> CatalogResult<()> {
    if sources.is_empty() {
        return Ok(());
    }
    let all_sources = sources.iter().collect::<Vec<_>>();
    let replacement_count = compaction.new_files.len();
    let source_groups = source_files_by_partition(sources, source_partition_values);
    let replacement_keys =
        partition_keys_by_file(&compaction.new_files, &compaction.partition_values);
    for new_file in &mut compaction.new_files {
        let scoped_sources = if replacement_count == 1 {
            all_sources.as_slice()
        } else {
            let key = replacement_keys
                .get(&new_file.data_file_id)
                .cloned()
                .unwrap_or_default();
            if key.1.is_empty() {
                all_sources.as_slice()
            } else {
                source_groups
                    .get(&key)
                    .map(Vec::as_slice)
                    .ok_or_else(|| {
                        CatalogError::InvalidMutation(format!(
                            "merge-adjacent replacement data file {} has partition values that do not match any source file in table {}",
                            new_file.data_file_id.0, new_file.table_id.0
                        ))
                    })?
            }
        };
        if has_complete_explicit_merge_visibility(new_file, scoped_sources.len()) {
            continue;
        }
        apply_merge_visibility_from_sources(scoped_sources, new_file);
    }
    for new_file in &mut compaction.new_files {
        new_file.published_order = Some(crate::fdb_versionstamp::incomplete_order());
    }
    Ok(())
}

fn apply_merge_visibility_from_sources(sources: &[&DataFileRow], new_file: &mut DataFileRow) {
    let Some(first_source) = sources.first() else {
        return;
    };
    let first_begin = first_source.validity.begin_order;
    let max_partial = sources
        .iter()
        .map(|source| {
            source
                .max_partial_order
                .unwrap_or(source.validity.begin_order)
        })
        .max();
    new_file.validity.begin_order = first_begin;
    new_file.max_partial_order = if sources.len() > 1 { max_partial } else { None };
}

fn has_complete_explicit_merge_visibility(file: &DataFileRow, covered_source_count: usize) -> bool {
    file.max_partial_order.is_some()
        || (covered_source_count <= 1
            && file.validity.begin_order != crate::CatalogOrderId::uuid_v7(0))
}

/// The delete files that end with the rewritten sources. Inline deletions stay
/// with their snapshots, and every source must have one kind or the other.
fn rewritten_delete_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    sources: &[DataFileRow],
) -> CatalogResult<Vec<FdbExpiredDeleteFile>> {
    let source_file_ids = sources
        .iter()
        .map(|source| source.data_file_id)
        .collect::<Vec<_>>();
    let current_delete_file_ids = current_delete_file_ids(kv, catalog, &source_file_ids)?;
    let inline_source_file_ids = source_file_ids
        .iter()
        .copied()
        .filter(|data_file_id| !current_delete_file_ids.contains_key(data_file_id))
        .collect::<BTreeSet<_>>();
    let inline_deletions = if inline_source_file_ids.is_empty() {
        BTreeMap::new()
    } else {
        latest_snapshot(kv, catalog)?
            .map(|snapshot| {
                list_inline_file_deletions_for_data_files_at(
                    kv,
                    catalog,
                    table_id,
                    snapshot.order,
                    &inline_source_file_ids,
                )
            })
            .transpose()?
            .unwrap_or_default()
    };
    let delete_file_ids = source_file_ids
        .iter()
        .filter_map(|data_file_id| current_delete_file_ids.get(data_file_id).copied())
        .collect::<Vec<_>>();
    let delete_files_by_id = load_delete_files(kv, catalog, &delete_file_ids)?
        .into_iter()
        .map(|row| (row.delete_file_id, row))
        .collect::<BTreeMap<_, _>>();
    let mut expired_delete_files = Vec::new();
    for data_file in sources {
        let data_file_id = data_file.data_file_id;
        if let Some(delete_file_id) = current_delete_file_ids.get(&data_file_id).copied() {
            let delete_file = delete_files_by_id
                .get(&delete_file_id)
                .ok_or(CatalogError::NotFound("delete file"))?;
            expired_delete_files.push(FdbExpiredDeleteFile {
                table_id: data_file.table_id,
                delete_file: delete_file.clone(),
            });
            continue;
        }
        if inline_deletions
            .get(&data_file_id)
            .is_none_or(|row_ids| row_ids.is_empty())
        {
            return Err(rewrite_without_delete_error(data_file_id));
        }
    }
    Ok(expired_delete_files)
}

fn rewrite_without_delete_error(data_file_id: DataFileId) -> CatalogError {
    CatalogError::InvalidMutation(format!(
        "data file {} has no delete file or inline deletions to rewrite",
        data_file_id.0
    ))
}

fn compaction_table_id_from_sources(
    sources: &[DataFileRow],
    new_files: &[DataFileRow],
) -> CatalogResult<TableId> {
    let Some(first_source) = sources.first() else {
        return Err(CatalogError::InvalidMutation(
            "compaction conflict check requires source data files".to_owned(),
        ));
    };
    let table_id = first_source.table_id;
    for source in sources.iter().skip(1) {
        if source.table_id != table_id {
            return Err(CatalogError::InvalidMutation(
                "compaction source files must belong to one table".to_owned(),
            ));
        }
    }
    for new_file in new_files {
        if new_file.table_id != table_id {
            return Err(CatalogError::InvalidMutation(
                "compaction replacement files must belong to the source table".to_owned(),
            ));
        }
    }
    Ok(table_id)
}

fn load_delete_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    delete_file_ids: &[DeleteFileId],
) -> CatalogResult<Vec<DeleteFileRow>> {
    if delete_file_ids.is_empty() {
        return Ok(Vec::new());
    }
    let keys = delete_file_ids
        .iter()
        .map(|delete_file_id| delete_file_key(catalog, *delete_file_id))
        .collect::<Vec<_>>();
    delete_file_ids
        .iter()
        .zip(kv.batch_get(&keys)?)
        .map(|(delete_file_id, value)| {
            let Some(value) = value else {
                return Err(CatalogError::NotFound("delete file"));
            };
            let row = DeleteFileRow::decode(&value)?;
            if row.delete_file_id != *delete_file_id {
                return Err(CatalogError::Decode(format!(
                    "delete file key {} decoded as delete file {}",
                    delete_file_id.0, row.delete_file_id.0
                )));
            }
            Ok(row)
        })
        .collect()
}

#[cfg(test)]
#[path = "fdb_compaction_tests.rs"]
mod fdb_compaction_tests;
