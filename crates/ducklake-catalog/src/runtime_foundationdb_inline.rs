#[cfg(feature = "foundationdb")]
use std::collections::BTreeMap;

use crate::{
    CatalogId, CatalogResult, InlineRowChangeKind,
    runtime_inline_ops::{RuntimeInlineDelete, RuntimeInlineRows},
    runtime_inline_rows::{InlineRowChangesPayload, ReadInlineRowsPayload},
};
#[cfg(feature = "foundationdb")]
use crate::{
    fdb_commit_unit::{FdbCommitOutcome, FdbCommitRequest, ProposedSequence},
    fdb_data_mutations::FdbInlineMutation,
    fdb_inline_tables::{prepare_inline_table_mutation, stage_only_inline_mutation},
    runtime_foundationdb::open_foundationdb_catalog,
    runtime_inline_rows::{
        inline_row_changes_payload, read_foundationdb_inline_rows_aggregate_stats_payload,
        read_foundationdb_inline_rows_payload, read_inline_rows_global_stats_batch_payload,
    },
    table_store::load_current_table_rows,
};

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_read_inline_rows(
    catalog: CatalogId,
    payload: ReadInlineRowsPayload,
) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    read_foundationdb_inline_rows_payload(&kv, catalog, payload)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_read_inline_rows_aggregate_stats(
    catalog: CatalogId,
    payload: ReadInlineRowsPayload,
) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    let read_kv = crate::runtime_file_listing::runtime_read_snapshot_kv(&kv)?;
    read_foundationdb_inline_rows_aggregate_stats_payload(&read_kv, catalog, payload)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_read_inline_rows_global_stats_batch(
    catalog: CatalogId,
    payloads: Vec<ReadInlineRowsPayload>,
) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    let read_kv = crate::runtime_file_listing::runtime_read_snapshot_kv(&kv)?;
    read_inline_rows_global_stats_batch_payload(read_kv, catalog, payloads)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_list_inline_row_changes(
    catalog: CatalogId,
    payload: InlineRowChangesPayload,
    kind: InlineRowChangeKind,
) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    let read_kv = crate::runtime_file_listing::runtime_read_snapshot_kv(&kv)?;
    inline_row_changes_payload(&read_kv, catalog, payload, kind)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_register_inline_rows(
    catalog: CatalogId,
    requests: Vec<RuntimeInlineRows>,
) -> CatalogResult<Vec<crate::InlineTableChunkRow>> {
    let Some(first) = requests.first() else {
        return Ok(Vec::new());
    };
    let request = FdbCommitRequest {
        sequence: ProposedSequence::exactly(
            first
                .commit_snapshot
                .map(|snapshot| crate::RawSnapshotSequence(snapshot.0)),
        ),
        commit_metadata: first.commit_metadata.clone(),
        ..FdbCommitRequest::standalone(catalog, None)
    };
    let kv = open_foundationdb_catalog()?;
    let outcome = kv.commit_unit(&request, |unit| {
        let mutation =
            prepare_foundationdb_inline_mutations(&unit.kv, catalog, requests.clone(), Vec::new())?;
        let prepared = prepare_inline_table_mutation(unit, mutation, &[])?;
        stage_only_inline_mutation(unit, &prepared)?;
        Ok(prepared.into_payload_rows())
    })?;
    match outcome {
        FdbCommitOutcome::Committed { mut staged, order } => {
            for row in &mut staged {
                row.validity = crate::ValidityWindow::new(order, None);
            }
            Ok(staged)
        }
        FdbCommitOutcome::Unchanged(_) | FdbCommitOutcome::AlreadyCommitted(_) => Ok(Vec::new()),
    }
}

#[cfg(feature = "foundationdb")]
pub(crate) fn prepare_foundationdb_inline_mutations(
    kv: &impl crate::OrderedCatalogKv,
    catalog: CatalogId,
    requests: Vec<RuntimeInlineRows>,
    deletes: Vec<RuntimeInlineDelete>,
) -> CatalogResult<FdbInlineMutation> {
    let table_ids = requests.iter().map(|request| request.table_id).collect();
    let mut tables = load_current_table_rows(kv, catalog, &table_ids)?
        .into_iter()
        .map(|table| (table.table_id, table))
        .collect::<BTreeMap<_, _>>();
    let mut changed_tables = std::collections::BTreeSet::new();
    let mut validated_tables = std::collections::BTreeSet::new();
    let mut payloads = BTreeMap::<(crate::TableId, crate::SchemaId), Vec<u8>>::new();
    for request in requests {
        if validated_tables.insert((request.table_id, request.read_snapshot)) {
            reject_stale_inline_table_metadata(
                kv,
                catalog,
                &request,
                tables.get(&request.table_id),
            )?;
        }
        let table = tables
            .get_mut(&request.table_id)
            .ok_or(crate::CatalogError::NotFound("inline table"))?;
        if crate::runtime_inline_ops::register_inlined_table(
            table,
            request.table_name,
            request.schema_version,
        ) {
            changed_tables.insert(request.table_id);
        }
        payloads
            .entry((request.table_id, crate::SchemaId(request.schema_version)))
            .or_default()
            .extend_from_slice(request.payload.as_bytes());
    }
    let delete_payloads = prepare_inline_delete_payloads(kv, catalog, deletes)?;
    Ok(FdbInlineMutation {
        tables: tables
            .into_iter()
            .filter_map(|(table_id, table)| changed_tables.contains(&table_id).then_some(table))
            .collect(),
        payloads: payloads
            .into_iter()
            .map(
                |((table_id, schema_id), payload)| crate::fdb_inline_tables::InlineTablePayload {
                    table_id,
                    schema_id,
                    payload,
                },
            )
            .collect(),
        deletes: delete_payloads
            .into_iter()
            .map(|((table_id, schema_id), row_ids)| {
                crate::fdb_inline_tables::InlineTableDeletePayload {
                    table_id,
                    schema_id,
                    row_ids: row_ids.into_iter().collect(),
                }
            })
            .collect(),
    })
}

#[cfg(feature = "foundationdb")]
fn prepare_inline_delete_payloads(
    kv: &impl crate::OrderedCatalogKv,
    catalog: CatalogId,
    deletes: Vec<RuntimeInlineDelete>,
) -> CatalogResult<BTreeMap<(crate::TableId, crate::SchemaId), std::collections::BTreeSet<u64>>> {
    let mut delete_payloads =
        BTreeMap::<(crate::TableId, crate::SchemaId), std::collections::BTreeSet<u64>>::new();
    for delete in deletes {
        for target in delete.targets {
            let schema_id =
                crate::runtime_inline_ops::inline_delete_schema_id(kv, catalog, &target)?;
            delete_payloads
                .entry((target.table_id, schema_id))
                .or_default()
                .extend(target.row_ids);
        }
    }
    Ok(delete_payloads)
}

#[cfg(feature = "foundationdb")]
fn reject_stale_inline_table_metadata(
    kv: &impl crate::OrderedCatalogKv,
    catalog: CatalogId,
    request: &RuntimeInlineRows,
    current_table: Option<&crate::TableRow>,
) -> CatalogResult<()> {
    let Some(read_snapshot) = request.read_snapshot else {
        return Ok(());
    };
    let Some(read_snapshot) =
        crate::snapshot_by_raw_sequence(kv, catalog, crate::RawSnapshotSequence(read_snapshot.0))?
    else {
        return Ok(());
    };
    let Some(current_table) = current_table else {
        return Err(crate::CatalogError::InvalidMutation(format!(
            "conflict committing inline rows: table {} was dropped after read snapshot",
            request.table_id.0
        )));
    };
    if current_table.validity.is_visible_at(read_snapshot.order) {
        return Ok(());
    }
    let Some(read_table) =
        crate::load_table_at(kv, catalog, request.table_id, read_snapshot.order)?
    else {
        return Ok(());
    };
    if !same_user_visible_table_for_inline_insert(&read_table, current_table) {
        return Err(crate::CatalogError::InvalidMutation(format!(
            "conflict committing inline rows: table {} metadata changed after read snapshot",
            request.table_id.0
        )));
    }
    if read_table.partition != current_table.partition {
        return Err(crate::CatalogError::InvalidMutation(format!(
            "conflict committing inline rows: table {} partition metadata changed after read \
             snapshot",
            request.table_id.0
        )));
    }
    Ok(())
}

#[cfg_attr(not(test), allow(dead_code))]
fn same_user_visible_table_for_inline_insert(
    read_table: &crate::TableRow,
    current_table: &crate::TableRow,
) -> bool {
    let mut read_table = read_table.clone();
    let mut current_table = current_table.clone();
    read_table.inlined_data_tables.clear();
    current_table.inlined_data_tables.clear();
    // Rows belong to the table's id, so they also fit a renamed table.
    read_table.name.clone_from(&current_table.name);
    read_table.validity = current_table.validity;
    read_table == current_table
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_delete_inline_rows(
    catalog: CatalogId,
    request: RuntimeInlineDelete,
) -> CatalogResult<crate::InlineTableDeleteCommit> {
    let commit_request = FdbCommitRequest {
        sequence: ProposedSequence::exactly(
            request
                .commit_snapshot
                .map(|snapshot| crate::RawSnapshotSequence(snapshot.0)),
        ),
        ..FdbCommitRequest::standalone(catalog, None)
    };
    let deleted_row_count = request
        .targets
        .iter()
        .map(|target| target.row_ids.len())
        .sum();
    open_foundationdb_catalog()?.commit_unit(&commit_request, |unit| {
        let mutation = prepare_foundationdb_inline_mutations(
            &unit.kv,
            catalog,
            Vec::new(),
            vec![request.clone()],
        )?;
        stage_only_inline_mutation(unit, &prepare_inline_table_mutation(unit, mutation, &[])?)
    })?;
    Ok(crate::InlineTableDeleteCommit {
        deleted_row_count,
        rewritten_payload_count: 0,
    })
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_read_inline_rows(
    _catalog: CatalogId,
    _payload: ReadInlineRowsPayload,
) -> CatalogResult<Vec<u8>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_read_inline_rows_global_stats(
    _catalog: CatalogId,
    _payload: ReadInlineRowsPayload,
) -> CatalogResult<Vec<u8>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_read_inline_rows_aggregate_stats(
    _catalog: CatalogId,
    _payload: ReadInlineRowsPayload,
) -> CatalogResult<Vec<u8>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_read_inline_rows_global_stats_batch(
    _catalog: CatalogId,
    _payloads: Vec<ReadInlineRowsPayload>,
) -> CatalogResult<Vec<u8>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_list_inline_row_changes(
    _catalog: CatalogId,
    _payload: InlineRowChangesPayload,
    _kind: InlineRowChangeKind,
) -> CatalogResult<Vec<u8>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_register_inline_rows(
    _catalog: CatalogId,
    _requests: Vec<RuntimeInlineRows>,
) -> CatalogResult<Vec<crate::InlineTableChunkRow>> {
    foundationdb_runtime_inline_chunks_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_delete_inline_rows(
    _catalog: CatalogId,
    _request: RuntimeInlineDelete,
) -> CatalogResult<crate::InlineTableDeleteCommit> {
    foundationdb_runtime_inline_delete_error()
}

#[cfg(not(feature = "foundationdb"))]
fn foundationdb_runtime_error() -> CatalogResult<Vec<u8>> {
    Err(crate::CatalogError::Backend(
        "foundationdb runtime requires ducklake-catalog --features foundationdb".to_owned(),
    ))
}

#[cfg(not(feature = "foundationdb"))]
fn foundationdb_runtime_inline_chunks_error() -> CatalogResult<Vec<crate::InlineTableChunkRow>> {
    Err(crate::CatalogError::Backend(
        "foundationdb runtime requires ducklake-catalog --features foundationdb".to_owned(),
    ))
}

#[cfg(not(feature = "foundationdb"))]
fn foundationdb_runtime_inline_delete_error() -> CatalogResult<crate::InlineTableDeleteCommit> {
    Err(crate::CatalogError::Backend(
        "foundationdb runtime requires ducklake-catalog --features foundationdb".to_owned(),
    ))
}

#[cfg(test)]
#[path = "runtime_foundationdb_inline_tests.rs"]
mod runtime_foundationdb_inline_tests;
