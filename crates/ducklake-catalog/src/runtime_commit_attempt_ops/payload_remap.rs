use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    io::Write as _,
};

use crate::{
    CatalogError, CatalogResult, RawSnapshotSequence, SnapshotCommitMetadata, TableId, TableRow,
    runtime_commit_attempt_ops::*,
    runtime_snapshot_range::ProposedCommitSnapshot,
    runtime_tabular_payload::{TabularPayload, parse_u64_field},
};
pub(super) struct TableIntentTable {
    pub(super) previous: TableRow,
    pub(super) next: TableRow,
}

pub(super) fn payload_with_commit_header(
    intent: &RuntimeCommitAttemptIntent,
    operation: &'static str,
    payload: &[u8],
    include_read_snapshot: bool,
    include_commit_metadata: bool,
) -> CatalogResult<Vec<u8>> {
    let mut out = Vec::with_capacity(
        payload
            .len()
            .saturating_add(crate::constants::COMMIT_HEADER_RESERVE_BYTES)
            .saturating_add(
                intent
                    .commit_metadata
                    .author
                    .as_ref()
                    .map_or(0, String::len),
            )
            .saturating_add(
                intent
                    .commit_metadata
                    .commit_message
                    .as_ref()
                    .map_or(0, String::len),
            )
            .saturating_add(
                intent
                    .commit_metadata
                    .commit_extra_info
                    .as_ref()
                    .map_or(0, String::len),
            ),
    );
    writeln!(
        &mut out,
        "commit_snapshot\t{}",
        commit_snapshot_u64(intent.proposed_commit_snapshot)?
    )
    .map_err(|error| CatalogError::Backend(format!("failed to render commit header: {error}")))?;
    if operation == "CommitDataMutation"
        && let Some(fence) = intent.snapshot_fence
    {
        writeln!(&mut out, "snapshot_fence\t{fence}").map_err(|error| {
            CatalogError::Backend(format!("failed to render snapshot fence: {error}"))
        })?;
    }
    if operation == "CommitDataMutation"
        && let Some(recovery_attempt_id) = intent.recovery_attempt_id
    {
        writeln!(&mut out, "recovery_attempt\t{:032x}", recovery_attempt_id.0).map_err(
            |error| {
                CatalogError::Backend(format!("failed to render recovery attempt header: {error}"))
            },
        )?;
    }
    if include_commit_metadata {
        push_commit_metadata_rows(&mut out, &intent.commit_metadata)?;
    }
    if include_read_snapshot && let Some(read_snapshot) = intent.read_snapshot {
        writeln!(&mut out, "read_snapshot\t{}", read_snapshot.0).map_err(|error| {
            CatalogError::Backend(format!("failed to render read snapshot header: {error}"))
        })?;
    }
    for row in TabularPayload::new(operation, payload)? {
        let row = row?;
        if row.has_fields("commit_snapshot", true) || row.has_fields("read_snapshot", true) {
            continue;
        }
        out.extend_from_slice(row.line().as_bytes());
        out.push(b'\n');
    }
    Ok(out)
}

pub(super) fn push_commit_metadata_rows(
    out: &mut Vec<u8>,
    metadata: &SnapshotCommitMetadata,
) -> CatalogResult<()> {
    if let Some(author) = metadata.author.as_ref() {
        writeln!(out, "commit_author\t{author}").map_err(|error| {
            CatalogError::Backend(format!("failed to render commit author: {error}"))
        })?;
    }
    if let Some(message) = metadata.commit_message.as_ref() {
        writeln!(out, "commit_message\t{message}").map_err(|error| {
            CatalogError::Backend(format!("failed to render commit message: {error}"))
        })?;
    }
    if let Some(extra_info) = metadata.commit_extra_info.as_ref() {
        writeln!(out, "commit_extra_info\t{extra_info}").map_err(|error| {
            CatalogError::Backend(format!("failed to render commit extra info: {error}"))
        })?;
    }
    Ok(())
}

pub(super) fn remap_inline_payload<'a>(
    operation: RuntimeInlineOperation,
    payload: &'a [u8],
    table_id_remaps: &BTreeMap<TableId, TableId>,
) -> CatalogResult<Cow<'a, [u8]>> {
    remap_tabular_payload(payload, table_id_remaps, |fields, remaps| match operation {
        RuntimeInlineOperation::RegisterInlineTables
        | RuntimeInlineOperation::RegisterInlineRows
            if fields.len() >= 4 && fields[0] == "table" =>
        {
            remap_table_id_field(fields, 1, remaps)?;
            remap_inline_table_name_field(fields, 3, remaps);
            Ok(())
        }
        RuntimeInlineOperation::DeleteInlineRows if fields.len() == 4 && fields[0] == "delete" => {
            remap_table_id_field(fields, 1, remaps)?;
            remap_inline_table_name_field(fields, 2, remaps);
            Ok(())
        }
        _ => Ok(()),
    })
}

#[cfg(feature = "foundationdb")]
pub(super) fn remap_column_mapping_payload<'a>(
    payload: &'a [u8],
    table_id_remaps: &BTreeMap<TableId, TableId>,
) -> CatalogResult<Cow<'a, [u8]>> {
    remap_tabular_payload(payload, table_id_remaps, |fields, remaps| {
        if fields.len() == 4 && fields[0] == "mapping" {
            remap_table_id_field(fields, 2, remaps)?;
        }
        Ok(())
    })
}

#[cfg(feature = "foundationdb")]
fn remap_reserved_id_payload<'a>(
    payload: &'a [u8],
    table_id_remaps: &BTreeMap<TableId, TableId>,
) -> CatalogResult<Cow<'a, [u8]>> {
    remap_tabular_payload(payload, table_id_remaps, |fields, remaps| {
        if fields[0] != "reserved_catalog_id" {
            remap_table_id_field(fields, 1, remaps)?;
        }
        Ok(())
    })
}

/// Ids that a transaction gave out. Its data files can refer to them even when
/// the committed tables do not.
#[cfg(feature = "foundationdb")]
#[derive(Default)]
pub(crate) struct ReservedIds {
    pub(crate) columns: Vec<(TableId, crate::ColumnId)>,
    /// The partition specs that a repartitioned table had in the transaction.
    pub(crate) partition_specs: BTreeSet<(TableId, u64)>,
    pub(crate) catalog_ids: Vec<u64>,
}

#[cfg(feature = "foundationdb")]
impl ReservedIds {
    pub(super) fn parse(
        payload: &[u8],
        table_id_remaps: &BTreeMap<TableId, TableId>,
    ) -> CatalogResult<Self> {
        let payload = remap_reserved_id_payload(payload, table_id_remaps)?;
        let mut reserved = Self::default();
        for row in TabularPayload::new(COMMIT_ATTEMPT, &payload)? {
            let row = row?;
            match row.fields().as_slice() {
                ["reserved_column", table_id, column_id] => reserved.columns.push((
                    TableId(parse_u64_field(COMMIT_ATTEMPT, table_id, "table id")?),
                    crate::ColumnId(parse_u64_field(COMMIT_ATTEMPT, column_id, "column id")?),
                )),
                ["partition_spec", table_id, partition_id] => {
                    let partition_id =
                        parse_u64_field(COMMIT_ATTEMPT, partition_id, "partition id")?;
                    reserved.catalog_ids.push(partition_id);
                    reserved.partition_specs.insert((
                        TableId(parse_u64_field(COMMIT_ATTEMPT, table_id, "table id")?),
                        partition_id,
                    ));
                }
                ["reserved_catalog_id", id] => {
                    reserved
                        .catalog_ids
                        .push(parse_u64_field(COMMIT_ATTEMPT, id, "catalog id")?)
                }
                _ => return Err(row.invalid()),
            }
        }
        Ok(reserved)
    }
}

#[cfg(feature = "foundationdb")]
pub(super) fn remap_config_option_payload<'a>(
    payload: &'a [u8],
    table_id_remaps: &BTreeMap<TableId, TableId>,
) -> CatalogResult<Cow<'a, [u8]>> {
    remap_tabular_payload(payload, table_id_remaps, |fields, remaps| {
        let scope_id_index = fields.len().saturating_sub(1);
        if scope_id_index >= 3 && fields[scope_id_index - 1] == "table" {
            remap_table_id_field(fields, scope_id_index, remaps)?;
        }
        Ok(())
    })
}

pub(super) fn remap_compaction_payload<'a>(
    operation: RuntimeCompactionOperation,
    payload: &'a [u8],
    table_id_remaps: &BTreeMap<TableId, TableId>,
) -> CatalogResult<Cow<'a, [u8]>> {
    remap_tabular_payload(payload, table_id_remaps, |fields, remaps| match operation {
        RuntimeCompactionOperation::MergeAdjacentFiles
        | RuntimeCompactionOperation::RewriteDeleteFiles
            if fields.len() >= 3 && fields[0] == "source_file" =>
        {
            remap_table_id_field(fields, 1, remaps)?;
            Ok(())
        }
        RuntimeCompactionOperation::MergeAdjacentFiles
        | RuntimeCompactionOperation::RewriteDeleteFiles
            if fields.len() >= 3 && fields[0] == "file" =>
        {
            remap_table_id_field(fields, 2, remaps)?;
            Ok(())
        }
        RuntimeCompactionOperation::MergeAdjacentFiles
        | RuntimeCompactionOperation::RewriteDeleteFiles
            if fields.len() >= 3
                && matches!(fields[0].as_ref(), "file_partition" | "file_partition_set") =>
        {
            remap_table_id_field(fields, 2, remaps)?;
            Ok(())
        }
        RuntimeCompactionOperation::MergeAdjacentFiles
        | RuntimeCompactionOperation::RewriteDeleteFiles
            if fields.len() >= 3 && fields[0] == "file_column_stats" =>
        {
            remap_table_id_field(fields, 2, remaps)?;
            Ok(())
        }
        _ => Ok(()),
    })
}

pub(super) fn remap_data_mutation_payload<'a>(
    payload: &'a [u8],
    table_id_remaps: &BTreeMap<TableId, TableId>,
) -> CatalogResult<Cow<'a, [u8]>> {
    remap_tabular_payload(payload, table_id_remaps, |fields, remaps| {
        match fields.first().map(AsRef::as_ref) {
            Some("file") => remap_table_id_field(fields, 2, remaps)?,
            Some("file_partition") => remap_table_id_field(fields, 2, remaps)?,
            Some("file_partition_set") => remap_table_id_field(fields, 2, remaps)?,
            Some("file_column_stats") => remap_table_id_field(fields, 2, remaps)?,
            Some("delete_file") => remap_table_id_field(fields, 2, remaps)?,
            Some("inline") => remap_table_id_field(fields, 1, remaps)?,
            Some("inline_table") => remap_inline_table_name_field(fields, 1, remaps),
            Some("inline_file_delete") => remap_table_id_field(fields, 1, remaps)?,
            _ => {}
        }
        Ok(())
    })
}

pub(super) fn remap_tabular_payload<'a>(
    payload: &'a [u8],
    table_id_remaps: &BTreeMap<TableId, TableId>,
    mut remap_row: impl FnMut(&mut [Cow<'a, str>], &BTreeMap<TableId, TableId>) -> CatalogResult<()>,
) -> CatalogResult<Cow<'a, [u8]>> {
    if table_id_remaps.is_empty() || payload.is_empty() {
        return Ok(Cow::Borrowed(payload));
    }
    let text = std::str::from_utf8(payload).map_err(|error| {
        CatalogError::Decode(format!("CommitAttempt payload is not UTF-8: {error}"))
    })?;
    let mut out = String::with_capacity(payload.len());
    let mut fields = Vec::new();
    for line in text.lines() {
        fields.clear();
        fields.extend(line.split('\t').map(Cow::Borrowed));
        remap_row(&mut fields, table_id_remaps)?;
        for (index, field) in fields.iter().enumerate() {
            if index != 0 {
                out.push('\t');
            }
            out.push_str(field);
        }
        out.push('\n');
    }
    Ok(Cow::Owned(out.into_bytes()))
}

pub(super) fn remap_table_id_field(
    fields: &mut [Cow<'_, str>],
    index: usize,
    table_id_remaps: &BTreeMap<TableId, TableId>,
) -> CatalogResult<()> {
    let Some(value) = fields.get(index) else {
        return Ok(());
    };
    let table_id = TableId(parse_u64_field(COMMIT_ATTEMPT, value, "table id remap")?);
    if let Some(remapped) = table_id_remaps.get(&table_id) {
        fields[index] = Cow::Owned(remapped.0.to_string());
    }
    Ok(())
}

pub(super) fn remap_inline_table_name_field(
    fields: &mut [Cow<'_, str>],
    index: usize,
    table_id_remaps: &BTreeMap<TableId, TableId>,
) {
    let Some(value) = fields.get_mut(index) else {
        return;
    };
    let Some(rest) = value.strip_prefix("ducklake_inlined_data_") else {
        return;
    };
    let Some((id, suffix)) = rest.split_once('_') else {
        return;
    };
    if id.is_empty()
        || !id.bytes().all(|byte| byte.is_ascii_digit())
        || (id.len() > 1 && id.starts_with('0'))
    {
        return;
    }
    let Some(persisted) = id
        .parse::<u64>()
        .ok()
        .and_then(|id| table_id_remaps.get(&TableId(id)))
    else {
        return;
    };
    *value = Cow::Owned(format!("ducklake_inlined_data_{}_{}", persisted.0, suffix));
}

pub(super) fn commit_snapshot_u64(snapshot: ProposedCommitSnapshot) -> CatalogResult<u64> {
    let snapshot = snapshot.commit_attempt_id();
    u64::try_from(snapshot.0).map_err(|_| {
        CatalogError::InvalidMutation(format!(
            "commit snapshot id {} does not fit in u64",
            snapshot.0
        ))
    })
}

pub(super) fn commit_attempt_sequence(
    snapshot: ProposedCommitSnapshot,
) -> CatalogResult<RawSnapshotSequence> {
    commit_snapshot_u64(snapshot).map(RawSnapshotSequence)
}

pub(super) fn reject_duplicate_column_names(
    table: &TableRow,
    table_id: TableId,
) -> CatalogResult<()> {
    let mut seen = BTreeSet::new();
    for column in &table.columns {
        let sibling_key = (column.parent_id, column.name.to_lowercase());
        if !seen.insert(sibling_key) {
            return Err(CatalogError::InvalidMutation(format!(
                "table {} has duplicate column name {}",
                table_id.0, column.name
            )));
        }
    }
    Ok(())
}
