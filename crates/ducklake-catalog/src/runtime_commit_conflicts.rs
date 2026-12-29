//! What other transactions changed after the snapshot that a committing
//! transaction read. DuckLake compares these ids with its own changes.

use std::collections::BTreeSet;

use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, DataFileChangeKind, DataFileId,
    DataFileRow, DeleteFileId, DeleteFileRow, OrderedCatalogKv, RangeDirection,
    RawSnapshotSequence, SchemaId, TableId,
    change_keys::{
        decode_order_delete_file_change_id, order_delete_file_change_prefix,
        order_delete_file_change_scan_end, snapshot_data_file_change_prefix,
    },
    inline_data::list_inline_file_deletions_between,
    keys::{data_file_key, delete_file_key, prefix_end},
    runtime_metadata_ops::open_foundationdb_catalog,
    runtime_payload::{payload_string_value, payload_string_values, payload_u64_value},
    runtime_snapshots::decode_snapshot_data_file_change_key,
    snapshot_by_raw_sequence,
    table_store::list_table_rows_for_table,
    view_store::list_view_versions,
};

/// Data files that a commit after the snapshot dropped, compacted, or wrote a
/// delete file for.
pub(crate) fn list_removed_data_files_after(
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    let read_order = payload_read_order(&kv, catalog, payload)?;
    data_file_ids_payload(removed_data_files_after(&kv, catalog, read_order)?)
}

/// Data files that a commit after the snapshot deleted rows of inline.
pub(crate) fn list_inline_deleted_data_files_after(
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    let read_order = payload_read_order(&kv, catalog, payload)?;
    let table_id = TableId(payload_u64_value(payload, "table_id", "missing table_id")?);
    data_file_ids_payload(inline_deleted_data_files_after(
        &kv, catalog, table_id, read_order,
    )?)
}

/// The requested data files that no merge has replaced.
pub(crate) fn list_unmerged_data_files(
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    let requested = payload_ids(payload, "data_file_id")?;
    let keys = requested
        .iter()
        .map(|id| data_file_key(catalog, DataFileId(*id)))
        .collect::<Vec<_>>();
    let mut unmerged = BTreeSet::new();
    for value in kv.batch_get(&keys)?.into_iter().flatten() {
        let row = DataFileRow::decode(&value)?;
        if !row.replaced {
            unmerged.insert(row.data_file_id);
        }
    }
    data_file_ids_payload(unmerged)
}

/// The requested tables or views that a commit after the snapshot renamed.
pub(crate) fn list_renamed_relations_after(
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    let read_order = payload_read_order(&kv, catalog, payload)?;
    let kind = payload_string_value(payload, "relation_kind", "missing relation_kind")?;
    let mut output = String::new();
    for id in payload_ids(payload, "relation_id")? {
        let versions = relation_versions(&kv, catalog, &kind, TableId(id))?;
        if was_renamed_after(&versions, read_order) {
            output.push_str(&format!("relation_id\t{id}\n"));
        }
    }
    Ok(output.into_bytes())
}

pub(crate) fn removed_data_files_after(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    read_order: CatalogOrderId,
) -> CatalogResult<BTreeSet<DataFileId>> {
    let prefix = snapshot_data_file_change_prefix(catalog);
    let mut data_files = BTreeSet::new();
    for item in kv.scan_range(
        &after_order(prefix.clone(), read_order),
        &prefix_end(&prefix),
        RangeDirection::Forward,
        usize::MAX,
    )? {
        let change = decode_snapshot_data_file_change_key(&prefix, &item.key, read_order.kind())?;
        if change.kind == DataFileChangeKind::Removed {
            data_files.insert(change.data_file_id);
        }
    }
    let delete_files = delete_files_written_after(kv, catalog, read_order)?;
    let keys = delete_files
        .into_iter()
        .map(|id| delete_file_key(catalog, id))
        .collect::<Vec<_>>();
    // A delete file that is already cleaned up was replaced by a later one,
    // which this range holds as well.
    for value in kv.batch_get(&keys)?.into_iter().flatten() {
        data_files.insert(DeleteFileRow::decode(&value)?.data_file_id);
    }
    Ok(data_files)
}

pub(crate) fn delete_files_written_after(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    read_order: CatalogOrderId,
) -> CatalogResult<BTreeSet<DeleteFileId>> {
    let prefix = order_delete_file_change_prefix(catalog);
    kv.scan_range(
        &order_delete_file_change_scan_end(catalog, read_order),
        &prefix_end(&prefix),
        RangeDirection::Forward,
        usize::MAX,
    )?
    .into_iter()
    .map(|item| decode_order_delete_file_change_id(&prefix, &item.key))
    .collect()
}

pub(crate) fn inline_deleted_data_files_after(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    read_order: CatalogOrderId,
) -> CatalogResult<BTreeSet<DataFileId>> {
    let last_order = CatalogOrderId::from_bytes(read_order.kind(), [0xff; CatalogOrderId::LEN]);
    Ok(
        list_inline_file_deletions_between(kv, catalog, table_id, read_order, last_order)?
            .into_iter()
            .filter(|row| row.validity.begin_order > read_order)
            .map(|row| row.data_file_id)
            .collect(),
    )
}

/// One stored version of a table or view.
struct RelationVersion {
    begin_order: CatalogOrderId,
    schema_id: SchemaId,
    name: String,
}

fn relation_versions(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    kind: &str,
    id: TableId,
) -> CatalogResult<Vec<RelationVersion>> {
    match kind {
        "table" => Ok(list_table_rows_for_table(kv, catalog, id)?
            .into_iter()
            .map(|row| RelationVersion {
                begin_order: row.validity.begin_order,
                schema_id: row.schema_id,
                name: row.name,
            })
            .collect()),
        "view" => Ok(list_view_versions(kv, catalog, id)?
            .into_iter()
            .map(|row| RelationVersion {
                begin_order: row.validity.begin_order,
                schema_id: row.schema_id,
                name: row.name,
            })
            .collect()),
        _ => Err(CatalogError::Decode(format!(
            "unknown relation kind '{kind}'"
        ))),
    }
}

/// Every change stores a new version, so only a changed name is a rename.
fn was_renamed_after(versions: &[RelationVersion], read_order: CatalogOrderId) -> bool {
    versions.windows(2).any(|pair| {
        pair[1].begin_order > read_order
            && (pair[0].schema_id, &pair[0].name) != (pair[1].schema_id, &pair[1].name)
    })
}

/// The first key after everything that `order` wrote under `prefix`.
fn after_order(mut prefix: Vec<u8>, order: CatalogOrderId) -> Vec<u8> {
    prefix.extend_from_slice(&order.as_bytes());
    prefix.push(0xff);
    prefix
}

fn payload_read_order(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<CatalogOrderId> {
    let snapshot_id = payload_u64_value(payload, "snapshot_id", "missing snapshot_id")?;
    // Commit rows outlive snapshot expiry, so an old reader still finds its
    // own.
    snapshot_by_raw_sequence(kv, catalog, RawSnapshotSequence(snapshot_id))?
        .map(|snapshot| snapshot.order)
        .ok_or(CatalogError::NotFound(
            "snapshot of the committing transaction",
        ))
}

fn payload_ids(payload: &[u8], key: &str) -> CatalogResult<BTreeSet<u64>> {
    payload_string_values(payload, key)?
        .into_iter()
        .map(|value| {
            value
                .parse()
                .map_err(|_| CatalogError::Decode(format!("invalid {key} '{value}'")))
        })
        .collect()
}

fn data_file_ids_payload(ids: BTreeSet<DataFileId>) -> CatalogResult<Vec<u8>> {
    Ok(ids
        .into_iter()
        .map(|id| format!("data_file_id\t{}\n", id.0))
        .collect::<String>()
        .into_bytes())
}
