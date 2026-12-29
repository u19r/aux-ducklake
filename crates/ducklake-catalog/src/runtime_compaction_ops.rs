use std::collections::BTreeMap;

use crate::{
    CatalogId, CatalogResult, DataFileId, DataFileRow, DuckLakeSnapshotId, FileColumnStatsRow,
    FilePartitionValueRow, MergeAdjacentCompaction, PartitionKeyIndex, RewriteDeleteCompaction,
    TableId,
    runtime_data_mutation_ops::{apply_file_partition_sets, parse_file_partition_set},
    runtime_file_stats_payload::{FILE_COLUMN_STATS, parse_file_column_stats},
    runtime_protocol::RuntimeCatalogBackend,
    runtime_tabular_payload::{
        TabularPayload, optional_u64_field, parse_u32_field, parse_u64_field,
    },
};
#[cfg(feature = "foundationdb")]
use crate::{
    fdb_commit_unit::{FdbCommitOutcome, FdbCommitRequest, FdbCommitUnit},
    fdb_compaction::{plan_merge_adjacent_compactions, plan_rewrite_delete_compactions},
    fdb_data_mutations::stage_data_mutation,
};

const MERGE_ADJACENT_FILES: &str = "MergeAdjacentFiles";
const REWRITE_DELETE_FILES: &str = "RewriteDeleteFiles";

pub(crate) fn merge_adjacent_files(
    _backend: RuntimeCatalogBackend,
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    commit_compaction(catalog, MERGE_ADJACENT_FILES, payload)
}

pub(crate) fn rewrite_delete_files(
    _backend: RuntimeCatalogBackend,
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    commit_compaction(catalog, REWRITE_DELETE_FILES, payload)
}

#[cfg(feature = "foundationdb")]
fn commit_compaction(
    catalog: CatalogId,
    operation: &'static str,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let kv = crate::runtime_foundationdb::open_foundationdb_catalog()?;
    let request = FdbCommitRequest::standalone(catalog, None);
    match kv.commit_unit(&request, |unit| {
        stage_compaction(unit, operation, payload, None)
    })? {
        FdbCommitOutcome::Committed { staged, .. } | FdbCommitOutcome::Unchanged(staged) => {
            Ok(staged)
        }
        FdbCommitOutcome::AlreadyCommitted(receipt) => Ok(receipt.response),
    }
}

#[cfg(not(feature = "foundationdb"))]
fn commit_compaction(
    _catalog: CatalogId,
    operation: &'static str,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    compaction_payload_values(operation, payload)?;
    Err(crate::CatalogError::Backend(
        "foundationdb runtime requires ducklake-catalog --features foundationdb".to_owned(),
    ))
}

/// Stages one compaction payload and returns its response text.
/// `read_snapshot` is the snapshot that the caller read the sources from.
#[cfg(feature = "foundationdb")]
pub(crate) fn stage_compaction(
    unit: &FdbCommitUnit,
    operation: &'static str,
    payload: &[u8],
    read_snapshot: Option<DuckLakeSnapshotId>,
) -> CatalogResult<Vec<u8>> {
    let parsed = compaction_payload_values(operation, payload)?;
    let source_count = parsed.source_files.len();
    let new_file_count = parsed.new_files.len();
    let base_order = read_snapshot
        .map(|read_snapshot| {
            crate::snapshot_by_raw_sequence(
                &unit.kv,
                unit.catalog,
                crate::RawSnapshotSequence(read_snapshot.0),
            )?
            .map(|snapshot| snapshot.order)
            .ok_or(crate::CatalogError::NotFound("read snapshot"))
        })
        .transpose()?;
    let (plan, verb) = match operation {
        MERGE_ADJACENT_FILES => {
            let mut compactions = Vec::new();
            for mut intent in merge_adjacent_compactions_from_payload(parsed)? {
                resolve_compaction_file_visibility(
                    &unit.kv,
                    unit.catalog,
                    &mut intent.compaction,
                    &intent.file_visibility,
                )?;
                compactions.push(intent.compaction);
            }
            (
                plan_merge_adjacent_compactions(unit, base_order, compactions)?,
                "compacted",
            )
        }
        REWRITE_DELETE_FILES => {
            let rewrite = RewriteDeleteOperation::from_payload(parsed)?;
            (
                plan_rewrite_delete_compactions(unit, base_order, rewrite.compactions)?,
                "rewritten",
            )
        }
        _ => {
            return Err(crate::CatalogError::InvalidMutation(format!(
                "CommitAttempt does not support compaction operation {operation}"
            )));
        }
    };
    stage_data_mutation(unit, plan)?;
    Ok(
        format!(
            "{verb}_source_file_count={source_count}\n{verb}_new_file_count={new_file_count}\n"
        )
        .into_bytes(),
    )
}

/// The files that a compaction payload replaces.
#[cfg(feature = "foundationdb")]
pub(crate) fn compaction_sources(
    operation: &'static str,
    payload: &[u8],
) -> CatalogResult<Vec<(TableId, DataFileId)>> {
    let mut sources = Vec::new();
    for row in TabularPayload::new(operation, payload)? {
        if let ["source_file", table_id, data_file_id] = row?.fields().as_slice() {
            sources.push((
                TableId(parse_u64_field(operation, table_id, "source table id")?),
                DataFileId(parse_u64_field(
                    operation,
                    data_file_id,
                    "source data file id",
                )?),
            ));
        }
    }
    Ok(sources)
}

struct MergeAdjacentCompactionIntent {
    compaction: MergeAdjacentCompaction,
    file_visibility: Vec<CompactionFileVisibility>,
}

fn merge_adjacent_compactions_from_payload(
    parsed: CompactionPayload,
) -> CatalogResult<Vec<MergeAdjacentCompactionIntent>> {
    compaction_tables_from_payload(parsed)?
        .into_iter()
        .map(|(table_id, table)| {
            require_compaction_sources(table_id, &table)?;
            Ok(MergeAdjacentCompactionIntent {
                compaction: MergeAdjacentCompaction {
                    source_file_ids: table.source_file_ids,
                    new_files: table.new_files,
                    partition_values: table.partition_values,
                    file_column_stats: table.file_column_stats,
                },
                file_visibility: table.file_visibility,
            })
        })
        .collect()
}

#[derive(Default)]
struct CompactionTablePayload {
    source_file_ids: Vec<DataFileId>,
    new_files: Vec<DataFileRow>,
    partition_values: Vec<FilePartitionValueRow>,
    file_column_stats: Vec<FileColumnStatsRow>,
    file_visibility: Vec<CompactionFileVisibility>,
}

fn compaction_tables_from_payload(
    parsed: CompactionPayload,
) -> CatalogResult<BTreeMap<TableId, CompactionTablePayload>> {
    let CompactionPayload {
        source_files,
        new_files,
        partition_values,
        file_column_stats,
        file_visibility,
    } = parsed;
    let mut tables = BTreeMap::<TableId, CompactionTablePayload>::new();
    for source in source_files {
        tables
            .entry(source.table_id)
            .or_default()
            .source_file_ids
            .push(source.data_file_id);
    }
    let mut new_file_tables = BTreeMap::new();
    for file in new_files {
        if new_file_tables
            .insert(file.data_file_id, file.table_id)
            .is_some()
        {
            return Err(crate::CatalogError::Decode(format!(
                "compaction payload repeats replacement data file {}",
                file.data_file_id.0
            )));
        }
        tables
            .entry(file.table_id)
            .or_default()
            .new_files
            .push(file);
    }
    for row in partition_values {
        tables
            .entry(row.table_id)
            .or_default()
            .partition_values
            .push(row);
    }
    for row in file_column_stats {
        tables
            .entry(row.table_id)
            .or_default()
            .file_column_stats
            .push(row);
    }
    for visibility in file_visibility {
        let Some(table_id) = new_file_tables.get(&visibility.data_file_id) else {
            return Err(crate::CatalogError::Decode(format!(
                "compaction visibility references missing data file {}",
                visibility.data_file_id.0
            )));
        };
        tables
            .entry(*table_id)
            .or_default()
            .file_visibility
            .push(visibility);
    }
    Ok(tables)
}

fn require_compaction_sources(
    table_id: TableId,
    table: &CompactionTablePayload,
) -> CatalogResult<()> {
    if table.source_file_ids.is_empty() {
        return Err(crate::CatalogError::Decode(format!(
            "compaction payload has replacement metadata for table {} without source files",
            table_id.0
        )));
    }
    Ok(())
}

struct RewriteDeleteOperation {
    compactions: Vec<RewriteDeleteCompaction>,
}

impl RewriteDeleteOperation {
    fn from_payload(parsed: CompactionPayload) -> CatalogResult<Self> {
        let compactions = compaction_tables_from_payload(parsed)?
            .into_iter()
            .map(|(table_id, table)| {
                require_compaction_sources(table_id, &table)?;
                Ok(RewriteDeleteCompaction {
                    source_file_ids: table.source_file_ids,
                    new_files: table.new_files,
                    partition_values: table.partition_values,
                    file_column_stats: table.file_column_stats,
                })
            })
            .collect::<CatalogResult<Vec<_>>>()?;
        Ok(Self { compactions })
    }
}

struct CompactionPayload {
    source_files: Vec<CompactionSourceFile>,
    new_files: Vec<DataFileRow>,
    partition_values: Vec<FilePartitionValueRow>,
    file_column_stats: Vec<FileColumnStatsRow>,
    file_visibility: Vec<CompactionFileVisibility>,
}

#[derive(Clone, Copy)]
struct CompactionSourceFile {
    table_id: TableId,
    data_file_id: DataFileId,
}

#[derive(Clone, Copy)]
struct CompactionFileVisibility {
    data_file_id: DataFileId,
    begin_snapshot: DuckLakeSnapshotId,
    max_partial_snapshot: Option<DuckLakeSnapshotId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ResolvedCompactionFileVisibility {
    data_file_id: DataFileId,
    begin_order: crate::CatalogOrderId,
    max_partial_order: Option<crate::CatalogOrderId>,
}

fn compaction_payload_values(
    operation: &'static str,
    payload: &[u8],
) -> CatalogResult<CompactionPayload> {
    let mut source_files = Vec::new();
    let mut new_files = Vec::new();
    let mut partition_sets = Vec::new();
    let mut partition_values = Vec::new();
    let mut file_column_stats = Vec::new();
    let mut file_visibility = Vec::new();
    for row in TabularPayload::new(operation, payload)? {
        let row = row?;
        let fields = row.fields();
        match fields.as_slice() {
            ["source_file", _table_id, data_file_id] => {
                let table_id = TableId(parse_u64_field(operation, _table_id, "source table id")?);
                let data_file_id = DataFileId(parse_u64_field(
                    operation,
                    data_file_id,
                    "source data file id",
                )?);
                source_files.push(CompactionSourceFile {
                    table_id,
                    data_file_id,
                });
            }
            fields @ ["file", ..] if fields.len() == 12 => {
                let id = fields[1];
                let table_id = fields[2];
                let path = fields[3];
                let row_count = fields[4];
                let file_size_bytes = fields[5];
                let row_id_start = fields[6];
                let mapping_id = fields[7];
                let begin_snapshot = fields[8];
                let max_partial_snapshot = fields[9];
                let encryption_key = fields[10];
                let footer_size = fields[11];
                let data_file_id = DataFileId(parse_u64_field(operation, id, "data file id")?);
                new_files.push(compaction_file_row(
                    operation,
                    CompactionFileInput {
                        id,
                        table_id,
                        path,
                        row_count,
                        file_size_bytes,
                        row_id_start,
                        mapping_id,
                        encryption_key,
                        footer_size,
                    },
                )?);
                if !begin_snapshot.is_empty() || !max_partial_snapshot.is_empty() {
                    file_visibility.push(CompactionFileVisibility {
                        data_file_id,
                        begin_snapshot: DuckLakeSnapshotId(parse_u64_field(
                            operation,
                            begin_snapshot,
                            "file begin snapshot",
                        )?),
                        max_partial_snapshot: optional_u64_field(
                            operation,
                            max_partial_snapshot,
                            "file max partial snapshot",
                        )?
                        .map(DuckLakeSnapshotId),
                    });
                }
            }
            ["file_partition_set", data_file_id, table_id, partition_id] => {
                partition_sets.push(parse_file_partition_set(
                    operation,
                    [data_file_id, table_id, partition_id],
                )?);
            }
            [
                "file_partition",
                data_file_id,
                table_id,
                partition_key_index,
                partition_value,
            ] => {
                partition_values.push(FilePartitionValueRow::new(
                    DataFileId(parse_u64_field(
                        operation,
                        data_file_id,
                        "partition data file id",
                    )?),
                    TableId(parse_u64_field(operation, table_id, "partition table id")?),
                    PartitionKeyIndex(parse_u32_field(
                        operation,
                        partition_key_index,
                        "partition key index",
                    )?),
                    (*partition_value).to_owned(),
                ));
            }
            [FILE_COLUMN_STATS, stats @ ..] if let Ok(stats) = stats.try_into() => {
                file_column_stats.push(parse_file_column_stats(operation, stats)?);
            }
            _ => return Err(row.invalid()),
        }
    }
    apply_file_partition_sets(&mut new_files, &partition_sets)?;
    Ok(CompactionPayload {
        source_files,
        new_files,
        partition_values,
        file_column_stats,
        file_visibility,
    })
}

fn resolve_compaction_file_visibility(
    kv: &impl crate::OrderedCatalogKv,
    catalog: CatalogId,
    compaction: &mut MergeAdjacentCompaction,
    file_visibility: &[CompactionFileVisibility],
) -> CatalogResult<()> {
    let file_positions = compaction
        .new_files
        .iter()
        .enumerate()
        .map(|(index, file)| (file.data_file_id, index))
        .collect::<BTreeMap<_, _>>();
    if file_positions.len() != compaction.new_files.len() {
        return Err(crate::CatalogError::Decode(
            "compaction replacement data file ids are not unique".to_owned(),
        ));
    }
    let mut snapshot_orders = BTreeMap::new();
    for visibility in file_visibility {
        let resolved = resolve_compaction_file_visibility_orders_with_cache(
            kv,
            catalog,
            *visibility,
            &mut snapshot_orders,
        )?;
        let Some(index) = file_positions.get(&resolved.data_file_id) else {
            return Err(crate::CatalogError::Decode(format!(
                "compaction visibility references missing data file {}",
                resolved.data_file_id.0
            )));
        };
        let file = &mut compaction.new_files[*index];
        file.validity.begin_order = resolved.begin_order;
        file.max_partial_order = resolved.max_partial_order;
    }
    Ok(())
}

#[cfg(test)]
fn resolve_compaction_file_visibility_orders(
    kv: &impl crate::OrderedCatalogKv,
    catalog: CatalogId,
    visibility: CompactionFileVisibility,
) -> CatalogResult<ResolvedCompactionFileVisibility> {
    resolve_compaction_file_visibility_orders_with_cache(
        kv,
        catalog,
        visibility,
        &mut BTreeMap::new(),
    )
}

fn resolve_compaction_file_visibility_orders_with_cache(
    kv: &impl crate::OrderedCatalogKv,
    catalog: CatalogId,
    visibility: CompactionFileVisibility,
    snapshot_orders: &mut BTreeMap<DuckLakeSnapshotId, crate::CatalogOrderId>,
) -> CatalogResult<ResolvedCompactionFileVisibility> {
    Ok(ResolvedCompactionFileVisibility {
        data_file_id: visibility.data_file_id,
        begin_order: compaction_visibility_order(
            kv,
            catalog,
            visibility.begin_snapshot,
            visibility.data_file_id,
            "begin",
            snapshot_orders,
        )?,
        max_partial_order: visibility
            .max_partial_snapshot
            .map(|snapshot_id| {
                compaction_visibility_order(
                    kv,
                    catalog,
                    snapshot_id,
                    visibility.data_file_id,
                    "max partial",
                    snapshot_orders,
                )
            })
            .transpose()?,
    })
}

fn compaction_visibility_order(
    kv: &impl crate::OrderedCatalogKv,
    catalog: CatalogId,
    snapshot_id: DuckLakeSnapshotId,
    data_file_id: DataFileId,
    label: &str,
    snapshot_orders: &mut BTreeMap<DuckLakeSnapshotId, crate::CatalogOrderId>,
) -> CatalogResult<crate::CatalogOrderId> {
    if let Some(order) = snapshot_orders.get(&snapshot_id) {
        return Ok(*order);
    }
    if let Some(snapshot) =
        crate::snapshot_by_raw_sequence(kv, catalog, crate::RawSnapshotSequence(snapshot_id.0))?
    {
        snapshot_orders.insert(snapshot_id, snapshot.order);
        return Ok(snapshot.order);
    }
    Err(crate::CatalogError::Decode(format!(
        "compaction data file {} references missing {label} snapshot {}",
        data_file_id.0, snapshot_id.0
    )))
}

struct CompactionFileInput<'a> {
    id: &'a str,
    table_id: &'a str,
    path: &'a str,
    row_count: &'a str,
    file_size_bytes: &'a str,
    row_id_start: &'a str,
    mapping_id: &'a str,
    encryption_key: &'a str,
    footer_size: &'a str,
}

fn compaction_file_row(
    operation: &'static str,
    input: CompactionFileInput<'_>,
) -> CatalogResult<DataFileRow> {
    let mut row = DataFileRow::new(
        DataFileId(parse_u64_field(operation, input.id, "data file id")?),
        TableId(parse_u64_field(operation, input.table_id, "table id")?),
        input.path.to_owned(),
        parse_u64_field(operation, input.row_count, "file row count")?,
        parse_u64_field(operation, input.file_size_bytes, "file size bytes")?,
        crate::CatalogOrderId::uuid_v7(0),
    );
    if !input.row_id_start.is_empty() {
        row = row.with_row_id_start(parse_u64_field(
            operation,
            input.row_id_start,
            "row id start",
        )?);
    }
    row.mapping_id = optional_u64_field(operation, input.mapping_id, "mapping id")?;
    row.footer_size = optional_u64_field(operation, input.footer_size, "footer size")?;
    row.encryption_key = input.encryption_key.to_owned();
    Ok(row)
}

#[cfg(test)]
#[path = "runtime_compaction_ops_tests.rs"]
mod runtime_compaction_ops_tests;
