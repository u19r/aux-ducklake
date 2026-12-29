use crate::{
    CatalogId, CatalogResult, TableId,
    runtime_file_listing::ListDataFilesAtPayload,
    runtime_foundationdb::runtime_list_foundationdb_data_files_at,
    runtime_payload::payload_u64_value,
    runtime_protocol::{RuntimeCatalogBackend, RuntimePayload},
};

pub(crate) fn list_data_files_at(
    _backend: RuntimeCatalogBackend,
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<RuntimePayload> {
    let payload = list_data_files_at_payload_values(payload)?;
    runtime_list_foundationdb_data_files_at(catalog, payload)
}

fn list_data_files_at_payload_values(payload: &[u8]) -> CatalogResult<ListDataFilesAtPayload> {
    Ok(ListDataFilesAtPayload {
        snapshot_id: payload_u64_value(
            payload,
            "snapshot_id",
            "ListDataFilesAt missing snapshot_id",
        )?,
        table_id: TableId(payload_u64_value(
            payload,
            "table_id",
            "ListDataFilesAt missing table_id",
        )?),
    })
}
