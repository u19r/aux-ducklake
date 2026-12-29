use std::collections::{BTreeMap, BTreeSet};

use crate::{
    CatalogId, CatalogOrderId, CatalogResult, CommitAttemptId, DataFileId, DataFileRow,
    DataMutationCommit, DeleteFileFormat, DeleteFileId, DeleteFileRow, DuckLakeSnapshotId,
    FileColumnStatsRow, FilePartitionValueRow, InlineFileDeletionRow, InlineTableFlush,
    PartitionKeyIndex, SchemaId, SnapshotCommitMetadata, TableId,
    runtime_file_stats_payload::{FILE_COLUMN_STATS, parse_file_column_stats},
    runtime_foundationdb::runtime_foundationdb_commit_data_mutation,
    runtime_protocol::RuntimeCatalogBackend,
    runtime_snapshot_range::{ProposedCommitSnapshot, SemanticDeleteCoverageBegin},
    runtime_tabular_payload::{
        TabularPayload, parse_u32_field, parse_u64_field, parse_uuid_u128_field,
    },
};

const COMMIT_DATA_MUTATION: &str = "CommitDataMutation";

#[derive(Clone, Default)]
pub(crate) struct RuntimeDataMutation {
    pub(crate) snapshot_fence: Option<crate::snapshot_fence::SnapshotFence>,
    pub(crate) proposed_commit_snapshot: Option<ProposedCommitSnapshot>,
    pub(crate) recovery_attempt_id: Option<CommitAttemptId>,
    pub(crate) read_snapshot: Option<DuckLakeSnapshotId>,
    pub(crate) commit_metadata: SnapshotCommitMetadata,
    pub(crate) data_files: Vec<DataFileRow>,
    pub(crate) data_file_visibility: Vec<RuntimeDataFileVisibility>,
    pub(crate) file_partition_sets: Vec<RuntimeFilePartitionSet>,
    /// The specs of each table that the same transaction repartitions.
    pub(crate) transaction_partition_specs: BTreeSet<(TableId, u64)>,
    pub(crate) delete_files: Vec<DeleteFileRow>,
    pub(crate) delete_file_visibility: Vec<RuntimeDeleteFileVisibility>,
    pub(crate) inline_flushes: Vec<InlineTableFlush>,
    pub(crate) partition_values: Vec<FilePartitionValueRow>,
    pub(crate) inline_file_deletions: Vec<InlineFileDeletionRow>,
    pub(crate) file_column_stats: Vec<FileColumnStatsRow>,
    pub(crate) dropped_data_file_ids: Vec<DataFileId>,
}

impl RuntimeDataMutation {
    pub(crate) fn resolve_proposed_commit_snapshot_from_inline_flushes(&mut self) {
        self.proposed_commit_snapshot = proposed_commit_snapshot_covering_inline_flushes(
            self.proposed_commit_snapshot,
            &self.inline_flushes,
        );
    }
}

#[derive(Clone, Copy)]
pub(crate) struct RuntimeDataFileVisibility {
    pub(crate) data_file_id: DataFileId,
    pub(crate) begin_snapshot: DuckLakeSnapshotId,
    pub(crate) max_partial_snapshot: Option<DuckLakeSnapshotId>,
}

#[derive(Clone, Copy)]
#[allow(dead_code)]
pub(crate) struct RuntimeFilePartitionSet {
    pub(crate) data_file_id: DataFileId,
    pub(crate) table_id: TableId,
    pub(crate) partition_id: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct RuntimeDeleteFileVisibility {
    pub(crate) delete_file_id: DeleteFileId,
    pub(crate) begin_snapshot: SemanticDeleteCoverageBegin,
    pub(crate) max_partial_snapshot: Option<DuckLakeSnapshotId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedRuntimeVisibility {
    pub(crate) begin_order: CatalogOrderId,
    pub(crate) max_partial_order: Option<CatalogOrderId>,
}

pub(crate) fn commit_data_mutation(
    _backend: RuntimeCatalogBackend,
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let mut mutation = data_mutation_payload_values(payload)?;
    mutation.resolve_proposed_commit_snapshot_from_inline_flushes();
    let (commit, affected_table_ids) =
        runtime_foundationdb_commit_data_mutation(catalog, &mutation)?;
    Ok(data_mutation_payload(commit, &affected_table_ids))
}

pub(crate) fn resolve_data_file_visibility(
    kv: &impl crate::OrderedCatalogKv,
    catalog: CatalogId,
    mutation: &mut RuntimeDataMutation,
) -> CatalogResult<()> {
    let proposed_commit_snapshot = mutation.proposed_commit_snapshot;
    for visibility in &mutation.data_file_visibility {
        let resolved = resolve_data_file_visibility_orders(
            kv,
            catalog,
            *visibility,
            proposed_commit_snapshot,
        )?;
        let Some(file) = mutation
            .data_files
            .iter_mut()
            .find(|file| file.data_file_id == visibility.data_file_id)
        else {
            return Err(crate::CatalogError::Decode(format!(
                "visibility references missing data file {}",
                visibility.data_file_id.0
            )));
        };
        file.validity.begin_order = resolved.begin_order;
        file.max_partial_order = resolved.max_partial_order;
        let commit_order = crate::ids::incomplete_fdb_order();
        file.published_order = (resolved.begin_order != commit_order).then_some(commit_order);
    }
    for visibility in &mutation.delete_file_visibility {
        let resolved = resolve_delete_file_visibility_orders(
            kv,
            catalog,
            *visibility,
            proposed_commit_snapshot,
        )?;
        let Some(file) = mutation
            .delete_files
            .iter_mut()
            .find(|file| file.delete_file_id == visibility.delete_file_id)
        else {
            return Err(crate::CatalogError::Decode(format!(
                "visibility references missing delete file {}",
                visibility.delete_file_id.0
            )));
        };
        file.validity.begin_order = resolved.begin_order;
        file.max_partial_order = resolved.max_partial_order;
    }
    Ok(())
}

pub(crate) fn resolve_data_file_visibility_orders(
    kv: &impl crate::OrderedCatalogKv,
    catalog: CatalogId,
    visibility: RuntimeDataFileVisibility,
    proposed_commit_snapshot: Option<ProposedCommitSnapshot>,
) -> CatalogResult<ResolvedRuntimeVisibility> {
    Ok(ResolvedRuntimeVisibility {
        begin_order: data_file_visibility_order(
            kv,
            catalog,
            visibility.begin_snapshot,
            visibility.data_file_id,
            "begin",
            proposed_commit_snapshot,
        )?,
        max_partial_order: visibility
            .max_partial_snapshot
            .map(|snapshot_id| {
                data_file_visibility_order(
                    kv,
                    catalog,
                    snapshot_id,
                    visibility.data_file_id,
                    "max partial",
                    proposed_commit_snapshot,
                )
            })
            .transpose()?,
    })
}

pub(crate) fn resolve_delete_file_visibility_orders(
    kv: &impl crate::OrderedCatalogKv,
    catalog: CatalogId,
    visibility: RuntimeDeleteFileVisibility,
    proposed_commit_snapshot: Option<ProposedCommitSnapshot>,
) -> CatalogResult<ResolvedRuntimeVisibility> {
    Ok(ResolvedRuntimeVisibility {
        begin_order: delete_file_visibility_order(
            kv,
            catalog,
            visibility.delete_file_id,
            visibility.begin_snapshot.public_id(),
            "begin",
            proposed_commit_snapshot,
        )?,
        max_partial_order: visibility
            .max_partial_snapshot
            .map(|snapshot_id| {
                delete_file_visibility_order(
                    kv,
                    catalog,
                    visibility.delete_file_id,
                    snapshot_id,
                    "max partial",
                    proposed_commit_snapshot,
                )
            })
            .transpose()?,
    })
}

fn delete_file_visibility_order(
    kv: &impl crate::OrderedCatalogKv,
    catalog: CatalogId,
    delete_file_id: DeleteFileId,
    snapshot_id: DuckLakeSnapshotId,
    label: &str,
    proposed_commit_snapshot: Option<ProposedCommitSnapshot>,
) -> CatalogResult<crate::CatalogOrderId> {
    if proposed_commit_snapshot
        .is_some_and(|proposed| proposed.commit_attempt_id().0 == u128::from(snapshot_id.0))
    {
        return Ok(crate::ids::incomplete_fdb_order());
    }
    if let Some(snapshot) =
        crate::snapshot_by_raw_sequence(kv, catalog, crate::RawSnapshotSequence(snapshot_id.0))?
    {
        return Ok(snapshot.order);
    }
    Err(crate::CatalogError::Decode(format!(
        "delete file {} references missing {label} snapshot {}",
        delete_file_id.0, snapshot_id.0
    )))
}

fn data_file_visibility_order(
    kv: &impl crate::OrderedCatalogKv,
    catalog: CatalogId,
    snapshot_id: DuckLakeSnapshotId,
    data_file_id: crate::DataFileId,
    label: &str,
    proposed_commit_snapshot: Option<ProposedCommitSnapshot>,
) -> CatalogResult<crate::CatalogOrderId> {
    if proposed_commit_snapshot
        .is_some_and(|proposed| proposed.commit_attempt_id().0 == u128::from(snapshot_id.0))
    {
        return Ok(crate::ids::incomplete_fdb_order());
    }
    if let Some(snapshot) =
        crate::snapshot_by_raw_sequence(kv, catalog, crate::RawSnapshotSequence(snapshot_id.0))?
    {
        return Ok(snapshot.order);
    }
    Err(crate::CatalogError::Decode(format!(
        "data file {} references missing {label} snapshot {}",
        data_file_id.0, snapshot_id.0
    )))
}

pub(crate) fn proposed_commit_snapshot_covering_inline_flushes(
    current: Option<ProposedCommitSnapshot>,
    inline_flushes: &[InlineTableFlush],
) -> Option<ProposedCommitSnapshot> {
    let Some(max_flush_snapshot) = inline_flushes
        .iter()
        .map(|flush| flush.flush_snapshot_sequence.0)
        .max()
    else {
        return current;
    };
    let minimum_commit_snapshot: u128 = max_flush_snapshot.saturating_add(1).into();
    match current {
        Some(snapshot) if snapshot.commit_attempt_id().0 >= minimum_commit_snapshot => {
            Some(snapshot)
        }
        _ => Some(ProposedCommitSnapshot::new(CommitAttemptId(
            minimum_commit_snapshot,
        ))),
    }
}

pub(crate) fn data_mutation_payload_values(payload: &[u8]) -> CatalogResult<RuntimeDataMutation> {
    let mut mutation = RuntimeDataMutation::default();
    for row in TabularPayload::new(COMMIT_DATA_MUTATION, payload)? {
        let row = row?;
        let fields = row.fields();
        match fields.as_slice() {
            ["commit_attempt", snapshot_id] | ["commit_snapshot", snapshot_id] => {
                mutation.proposed_commit_snapshot =
                    Some(ProposedCommitSnapshot::new(CommitAttemptId(
                        parse_u64_field(COMMIT_DATA_MUTATION, snapshot_id, "commit snapshot id")?
                            .into(),
                    )));
            }
            ["recovery_attempt", attempt_id] => {
                mutation.recovery_attempt_id = Some(CommitAttemptId(parse_uuid_u128_field(
                    COMMIT_DATA_MUTATION,
                    attempt_id,
                    "recovery attempt id",
                )?));
            }
            ["snapshot_fence", order] => {
                if mutation
                    .snapshot_fence
                    .replace(crate::snapshot_fence::SnapshotFence::try_from(*order)?)
                    .is_some()
                {
                    return Err(crate::CatalogError::Decode(
                        "duplicate snapshot fence".to_owned(),
                    ));
                }
            }
            ["read_snapshot", snapshot_id] => {
                mutation.read_snapshot = Some(DuckLakeSnapshotId(parse_u64_field(
                    COMMIT_DATA_MUTATION,
                    snapshot_id,
                    "read snapshot id",
                )?));
            }
            ["commit_author", author] => {
                mutation.commit_metadata.author = Some((*author).to_owned());
            }
            ["commit_message", message] => {
                mutation.commit_metadata.commit_message = Some((*message).to_owned());
            }
            ["commit_extra_info", extra_info] => {
                mutation.commit_metadata.commit_extra_info = Some((*extra_info).to_owned());
            }
            ["file", id, table_id, path, row_count, file_size_bytes] => {
                mutation.data_files.push(data_file_row(DataFileInput {
                    id,
                    table_id,
                    path,
                    row_count,
                    file_size_bytes,
                    row_id_start: None,
                    mapping_id: None,
                    footer_size: None,
                    encryption_key: None,
                })?);
            }
            [
                "file",
                id,
                table_id,
                path,
                row_count,
                file_size_bytes,
                row_id_start,
            ] => {
                mutation.data_files.push(data_file_row(DataFileInput {
                    id,
                    table_id,
                    path,
                    row_count,
                    file_size_bytes,
                    row_id_start: Some(*row_id_start),
                    mapping_id: None,
                    footer_size: None,
                    encryption_key: None,
                })?);
            }
            [
                "file",
                id,
                table_id,
                path,
                row_count,
                file_size_bytes,
                row_id_start,
                mapping_id,
            ] => {
                mutation.data_files.push(data_file_row(DataFileInput {
                    id,
                    table_id,
                    path,
                    row_count,
                    file_size_bytes,
                    row_id_start: Some(*row_id_start),
                    mapping_id: optional_u64_field(mapping_id, "mapping id")?,
                    footer_size: None,
                    encryption_key: None,
                })?);
            }
            [
                "file",
                id,
                table_id,
                path,
                row_count,
                file_size_bytes,
                row_id_start,
                mapping_id,
                footer_size,
            ] => {
                mutation.data_files.push(data_file_row(DataFileInput {
                    id,
                    table_id,
                    path,
                    row_count,
                    file_size_bytes,
                    row_id_start: Some(*row_id_start),
                    mapping_id: optional_u64_field(mapping_id, "mapping id")?,
                    footer_size: optional_u64_field(footer_size, "footer size")?,
                    encryption_key: None,
                })?);
            }
            fields @ ["file", ..] if matches!(fields.len(), 11 | 12) => {
                let id = fields[1];
                let table_id = fields[2];
                let path = fields[3];
                let row_count = fields[4];
                let file_size_bytes = fields[5];
                let row_id_start = fields[6];
                let mapping_id = fields[7];
                let footer_size = fields[8];
                let begin_snapshot = fields[9];
                let max_partial_snapshot = fields[10];
                let encryption_key = fields.get(11).copied();
                let data_file_id =
                    DataFileId(parse_u64_field(COMMIT_DATA_MUTATION, id, "data file id")?);
                mutation.data_files.push(data_file_row(DataFileInput {
                    id,
                    table_id,
                    path,
                    row_count,
                    file_size_bytes,
                    row_id_start: Some(row_id_start),
                    mapping_id: optional_u64_field(mapping_id, "mapping id")?,
                    footer_size: optional_u64_field(footer_size, "footer size")?,
                    encryption_key,
                })?);
                if !begin_snapshot.is_empty() || !max_partial_snapshot.is_empty() {
                    mutation
                        .data_file_visibility
                        .push(RuntimeDataFileVisibility {
                            data_file_id,
                            begin_snapshot: DuckLakeSnapshotId(parse_u64_field(
                                COMMIT_DATA_MUTATION,
                                begin_snapshot,
                                "file begin snapshot",
                            )?),
                            max_partial_snapshot: optional_u64_field(
                                max_partial_snapshot,
                                "file max partial snapshot",
                            )?
                            .map(DuckLakeSnapshotId),
                        });
                }
            }
            [
                "file_partition",
                data_file_id,
                table_id,
                partition_key_index,
                partition_value,
            ] => {
                mutation.partition_values.push(FilePartitionValueRow::new(
                    DataFileId(parse_u64_field(
                        COMMIT_DATA_MUTATION,
                        data_file_id,
                        "partition data file id",
                    )?),
                    TableId(parse_u64_field(
                        COMMIT_DATA_MUTATION,
                        table_id,
                        "partition table id",
                    )?),
                    PartitionKeyIndex(parse_u32_field(
                        COMMIT_DATA_MUTATION,
                        partition_key_index,
                        "partition key index",
                    )?),
                    (*partition_value).to_owned(),
                ));
            }
            ["file_partition_set", data_file_id, table_id, partition_id] => {
                mutation.file_partition_sets.push(parse_file_partition_set(
                    COMMIT_DATA_MUTATION,
                    [data_file_id, table_id, partition_id],
                )?);
            }
            [FILE_COLUMN_STATS, stats @ ..] if let Ok(stats) = stats.try_into() => {
                mutation
                    .file_column_stats
                    .push(parse_file_column_stats(COMMIT_DATA_MUTATION, stats)?);
            }
            fields @ ["delete_file", ..] if matches!(fields.len(), 9 | 10 | 12) => {
                let id = fields[1];
                let data_file_id = fields[3];
                let path = fields[4];
                let delete_count = fields[5];
                let file_size_bytes = fields[6];
                let begin_snapshot = fields[7];
                let max_partial_snapshot = fields[8];
                let encryption_key = fields.get(9).copied().unwrap_or_default();
                let footer_size = fields.get(10).copied().unwrap_or("0");
                let format = fields
                    .get(11)
                    .map_or(Ok(DeleteFileFormat::Parquet), |value| {
                        DeleteFileFormat::parse(value)
                    })?;
                let delete_file_id =
                    DeleteFileId(parse_u64_field(COMMIT_DATA_MUTATION, id, "delete file id")?);
                push_delete_file_from_payload(
                    &mut mutation,
                    DeleteFileInput {
                        delete_file_id,
                        data_file_id,
                        path,
                        delete_count,
                        file_size_bytes,
                        begin_snapshot,
                        max_partial_snapshot,
                        encryption_key,
                        footer_size,
                        format,
                    },
                )?;
            }
            [
                "delete_file",
                id,
                _table_id,
                data_file_id,
                path,
                delete_count,
                file_size_bytes,
                begin_snapshot,
            ] => {
                let delete_file_id =
                    DeleteFileId(parse_u64_field(COMMIT_DATA_MUTATION, id, "delete file id")?);
                push_delete_file_from_payload(
                    &mut mutation,
                    DeleteFileInput {
                        delete_file_id,
                        data_file_id,
                        path,
                        delete_count,
                        file_size_bytes,
                        begin_snapshot,
                        max_partial_snapshot: "",
                        encryption_key: "",
                        footer_size: "0",
                        format: DeleteFileFormat::Parquet,
                    },
                )?;
            }
            ["inline", table_id, schema_id, flush_snapshot] => {
                mutation.inline_flushes.push(InlineTableFlush::new(
                    TableId(parse_u64_field(
                        COMMIT_DATA_MUTATION,
                        table_id,
                        "inline flush table id",
                    )?),
                    SchemaId(parse_u64_field(
                        COMMIT_DATA_MUTATION,
                        schema_id,
                        "inline flush schema id",
                    )?),
                    crate::RawSnapshotSequence(parse_u64_field(
                        COMMIT_DATA_MUTATION,
                        flush_snapshot,
                        "inline flush snapshot id",
                    )?),
                ));
            }
            ["inline_table", table_name, flush_snapshot] => {
                let inlined_table = parse_inlined_table_name(table_name)?;
                mutation.inline_flushes.push(InlineTableFlush::new(
                    inlined_table.table_id,
                    inlined_table.schema_id,
                    crate::RawSnapshotSequence(parse_u64_field(
                        COMMIT_DATA_MUTATION,
                        flush_snapshot,
                        "inline flush snapshot id",
                    )?),
                ));
            }
            ["inline_file_deletion_flush", table_id, flush_snapshot] => {
                mutation
                    .inline_flushes
                    .push(InlineTableFlush::file_deletions_only(
                        TableId(parse_u64_field(
                            COMMIT_DATA_MUTATION,
                            table_id,
                            "inline file deletion flush table id",
                        )?),
                        crate::RawSnapshotSequence(parse_u64_field(
                            COMMIT_DATA_MUTATION,
                            flush_snapshot,
                            "inline file deletion flush snapshot id",
                        )?),
                    ));
            }
            ["inline_file_delete", table_id, data_file_id, row_id] => {
                mutation
                    .inline_file_deletions
                    .push(InlineFileDeletionRow::new(
                        TableId(parse_u64_field(
                            COMMIT_DATA_MUTATION,
                            table_id,
                            "inline file deletion table id",
                        )?),
                        DataFileId(parse_u64_field(
                            COMMIT_DATA_MUTATION,
                            data_file_id,
                            "inline file deletion data file id",
                        )?),
                        parse_u64_field(
                            COMMIT_DATA_MUTATION,
                            row_id,
                            "inline file deletion row id",
                        )?,
                        CatalogOrderId::uuid_v7(0),
                    ));
            }
            ["dropped_data_file", data_file_id] => {
                mutation
                    .dropped_data_file_ids
                    .push(DataFileId(parse_u64_field(
                        COMMIT_DATA_MUTATION,
                        data_file_id,
                        "dropped data file id",
                    )?));
            }
            _ => return Err(row.invalid()),
        }
    }
    apply_file_partition_sets(&mut mutation.data_files, &mutation.file_partition_sets)?;
    Ok(mutation)
}

#[derive(Debug)]
struct ParsedInlinedTableName {
    table_id: TableId,
    schema_id: SchemaId,
}

fn parse_inlined_table_name(table_name: &str) -> CatalogResult<ParsedInlinedTableName> {
    let tail = table_name
        .strip_prefix("ducklake_inlined_data_")
        .ok_or_else(|| invalid_inlined_table_name(table_name))?;
    let Some((table_id, schema_id)) = tail.split_once('_') else {
        return Err(invalid_inlined_table_name(table_name));
    };
    if table_id.is_empty() || schema_id.is_empty() || schema_id.contains('_') {
        return Err(invalid_inlined_table_name(table_name));
    }
    Ok(ParsedInlinedTableName {
        table_id: TableId(parse_u64_field(
            COMMIT_DATA_MUTATION,
            table_id,
            "inline table id",
        )?),
        schema_id: SchemaId(parse_u64_field(
            COMMIT_DATA_MUTATION,
            schema_id,
            "inline schema id",
        )?),
    })
}

fn invalid_inlined_table_name(table_name: &str) -> crate::CatalogError {
    crate::CatalogError::Decode(format!(
        "CommitDataMutation inline table name is invalid: {table_name}"
    ))
}

struct DeleteFileInput<'a> {
    delete_file_id: DeleteFileId,
    data_file_id: &'a str,
    path: &'a str,
    delete_count: &'a str,
    file_size_bytes: &'a str,
    begin_snapshot: &'a str,
    max_partial_snapshot: &'a str,
    encryption_key: &'a str,
    footer_size: &'a str,
    format: DeleteFileFormat,
}

fn push_delete_file_from_payload(
    mutation: &mut RuntimeDataMutation,
    input: DeleteFileInput<'_>,
) -> CatalogResult<()> {
    mutation.delete_files.push(
        DeleteFileRow::new(
            input.delete_file_id,
            DataFileId(parse_u64_field(
                COMMIT_DATA_MUTATION,
                input.data_file_id,
                "data file id",
            )?),
            input.path.to_owned(),
            parse_u64_field(COMMIT_DATA_MUTATION, input.delete_count, "delete count")?,
            parse_u64_field(
                COMMIT_DATA_MUTATION,
                input.file_size_bytes,
                "delete file size bytes",
            )?,
            CatalogOrderId::uuid_v7(0),
        )
        .with_encryption_key(input.encryption_key)
        .with_format(
            input.format,
            parse_u64_field(
                COMMIT_DATA_MUTATION,
                input.footer_size,
                "delete file footer size",
            )?,
        ),
    );
    if !input.begin_snapshot.is_empty() {
        mutation
            .delete_file_visibility
            .push(RuntimeDeleteFileVisibility {
                delete_file_id: input.delete_file_id,
                begin_snapshot: SemanticDeleteCoverageBegin::new(DuckLakeSnapshotId(
                    parse_u64_field(
                        COMMIT_DATA_MUTATION,
                        input.begin_snapshot,
                        "delete file begin snapshot",
                    )?,
                )),
                max_partial_snapshot: optional_u64_field(
                    input.max_partial_snapshot,
                    "delete file max partial snapshot",
                )?
                .map(DuckLakeSnapshotId),
            });
    }
    Ok(())
}

struct DataFileInput<'a> {
    id: &'a str,
    table_id: &'a str,
    path: &'a str,
    row_count: &'a str,
    file_size_bytes: &'a str,
    row_id_start: Option<&'a str>,
    mapping_id: Option<u64>,
    footer_size: Option<u64>,
    encryption_key: Option<&'a str>,
}

fn data_file_row(input: DataFileInput<'_>) -> CatalogResult<DataFileRow> {
    let row = DataFileRow::new(
        DataFileId(parse_u64_field(
            COMMIT_DATA_MUTATION,
            input.id,
            "data file id",
        )?),
        TableId(parse_u64_field(
            COMMIT_DATA_MUTATION,
            input.table_id,
            "table id",
        )?),
        input.path.to_owned(),
        parse_u64_field(COMMIT_DATA_MUTATION, input.row_count, "file row count")?,
        parse_u64_field(
            COMMIT_DATA_MUTATION,
            input.file_size_bytes,
            "file size bytes",
        )?,
        CatalogOrderId::uuid_v7(0),
    )
    .with_mapping_id(input.mapping_id)
    .with_footer_size(input.footer_size)
    .with_encryption_key(input.encryption_key.unwrap_or_default());
    let Some(row_id_start) = input.row_id_start else {
        return Ok(row);
    };
    Ok(row.with_row_id_start(parse_u64_field(
        COMMIT_DATA_MUTATION,
        row_id_start,
        "row id start",
    )?))
}

fn optional_u64_field(value: &str, field: &str) -> CatalogResult<Option<u64>> {
    if value.is_empty() {
        return Ok(None);
    }
    Ok(Some(parse_u64_field(COMMIT_DATA_MUTATION, value, field)?))
}

fn data_mutation_payload(commit: DataMutationCommit, affected_table_ids: &[TableId]) -> Vec<u8> {
    let affected_table_ids = affected_table_ids
        .iter()
        .map(|table_id| table_id.0.to_string())
        .collect::<Vec<_>>()
        .join(",");
    format!(
        concat!(
            "appended_file_count={}\n",
            "added_delete_file_count={}\n",
            "inline_file_deletion_count={}\n",
            "file_partition_value_count={}\n",
            "file_column_stats_count={}\n",
            "flushed_inline_table_count={}\n",
            "dropped_data_file_count={}\n",
            "affected_table_ids={}\n",
        ),
        commit.data_files.len(),
        commit.delete_files.len(),
        commit.inline_file_deletion_count,
        commit.partition_value_count,
        commit.file_column_stats_count,
        commit.flushed_inline_count,
        commit.dropped_data_file_count,
        affected_table_ids,
    )
    .into_bytes()
}

/// Records the partition spec of each file that a payload names in a
/// `file_partition_set` row.
pub(crate) fn apply_file_partition_sets(
    data_files: &mut [DataFileRow],
    partition_sets: &[RuntimeFilePartitionSet],
) -> CatalogResult<()> {
    let mut partition_sets = partition_sets
        .iter()
        .map(|set| ((set.data_file_id, set.table_id), set.partition_id))
        .collect::<BTreeMap<_, _>>();
    for file in data_files {
        file.partition_id = partition_sets.remove(&(file.data_file_id, file.table_id));
    }
    if let Some(((data_file_id, table_id), _)) = partition_sets.pop_first() {
        return Err(crate::CatalogError::Decode(format!(
            "payload sets the partition of data file {} in table {} without adding the file",
            data_file_id.0, table_id.0
        )));
    }
    Ok(())
}

pub(crate) fn parse_file_partition_set(
    operation: &'static str,
    [data_file_id, table_id, partition_id]: [&str; 3],
) -> CatalogResult<RuntimeFilePartitionSet> {
    Ok(RuntimeFilePartitionSet {
        data_file_id: DataFileId(parse_u64_field(
            operation,
            data_file_id,
            "partition set data file id",
        )?),
        table_id: TableId(parse_u64_field(
            operation,
            table_id,
            "partition set table id",
        )?),
        partition_id: parse_u64_field(operation, partition_id, "partition id")?,
    })
}

pub(crate) fn affected_table_ids(mutation: &RuntimeDataMutation) -> CatalogResult<Vec<TableId>> {
    let mut table_ids = BTreeSet::new();
    let visibility_overrides = mutation
        .data_file_visibility
        .iter()
        .map(|visibility| visibility.data_file_id)
        .collect::<BTreeSet<_>>();
    table_ids.extend(
        mutation
            .data_files
            .iter()
            .filter(|file| !visibility_overrides.contains(&file.data_file_id))
            .map(|file| file.table_id),
    );
    Ok(table_ids.into_iter().collect())
}

#[cfg(test)]
#[path = "runtime_data_mutation_ops_tests.rs"]
mod runtime_data_mutation_ops_tests;
