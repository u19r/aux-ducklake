#[cfg(feature = "foundationdb")]
use std::collections::BTreeSet;

#[cfg(feature = "foundationdb")]
use crate::TableId;
use crate::{
    CatalogId, CatalogResult, DataFileId, list_column_mappings, runtime_metadata_ops::*,
    runtime_protocol::RuntimeCatalogBackend,
};
#[cfg(feature = "foundationdb")]
use crate::{
    DuckLakeSnapshotId, runtime_catalog_snapshot::conflict_snapshot_payload_for_row,
    runtime_payload::payload_u64_value, runtime_snapshots::snapshot_changes_after_payload,
};

pub(crate) fn list_column_mapping_rows(
    _backend: RuntimeCatalogBackend,
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let start_from = optional_payload_u64(payload, "start_from")?;
    let rows = {
        let kv = open_foundationdb_catalog()?;
        list_column_mappings(&kv, catalog, start_from)?
    };
    Ok(column_mappings_payload(&rows).into_bytes())
}

pub(crate) fn list_file_partition_value_rows_for_data_file_ids(
    _backend: RuntimeCatalogBackend,
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let data_file_ids = parse_id_payload(payload, "data_file_id")?
        .into_iter()
        .map(DataFileId)
        .collect();
    let rows = crate::file_partitions::list_file_partition_values_for_data_files(
        &open_foundationdb_catalog()?,
        catalog,
        &data_file_ids,
    )?;
    file_partition_values_payload(rows)
}

pub(crate) fn list_table_sizes(catalog: CatalogId, payload: &[u8]) -> CatalogResult<Vec<u8>> {
    let snapshot_id = crate::runtime_payload::payload_u64_value(
        payload,
        "snapshot_id",
        "ListTableSizes missing snapshot_id",
    )?;
    let kv = open_foundationdb_catalog()?;
    #[cfg(feature = "foundationdb")]
    let kv = kv.with_read_version()?;
    let sequence = crate::RawSnapshotSequence(snapshot_id);
    let snapshot = crate::snapshot_by_raw_sequence(&kv, catalog, sequence)?
        .ok_or(crate::CatalogError::NotFound("table sizes snapshot"))?;
    let sizes = crate::runtime_table_sizes::table_sizes_at(&kv, catalog, &snapshot)?;
    Ok(crate::runtime_table_sizes::table_sizes_payload(&sizes))
}

pub(crate) fn list_global_stats_for_snapshot(
    _backend: RuntimeCatalogBackend,
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    #[cfg(not(feature = "foundationdb"))]
    {
        let _ = catalog;
        let _ = payload;
        Err(crate::CatalogError::Backend(
            "FoundationDB runtime is not enabled".to_owned(),
        ))
    }

    #[cfg(feature = "foundationdb")]
    {
        let snapshot_id = payload_u64_value(
            payload,
            "snapshot_id",
            "ListGlobalStatsForSnapshot missing snapshot_id",
        )?;
        let requested_table_ids = payload_u64_values(payload, "table_id")?
            .into_iter()
            .map(TableId)
            .collect();
        let kv = open_foundationdb_catalog()?;
        global_stats_for_snapshot_payload(&kv, catalog, snapshot_id, &requested_table_ids)
    }
}

pub(crate) fn list_snapshot_stats_and_changes_inputs(
    _backend: RuntimeCatalogBackend,
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    #[cfg(not(feature = "foundationdb"))]
    {
        let _ = catalog;
        let _ = payload;
        Err(crate::CatalogError::Backend(
            "FoundationDB runtime is not enabled".to_owned(),
        ))
    }

    #[cfg(feature = "foundationdb")]
    {
        let base_snapshot_id = payload_u64_value(
            payload,
            "snapshot_id",
            "ListSnapshotStatsAndChangesInputs missing snapshot_id",
        )?;
        let kv = open_foundationdb_catalog()?;
        let read_kv = crate::runtime_file_listing::runtime_read_snapshot_kv(&kv)?;
        let Some(latest) = crate::store::prepared_snapshot_read(
            &read_kv,
            catalog,
            crate::catalog_request_read_set::CatalogHeaderProjection::Conflict,
        )
        .row?
        else {
            return Ok(b"catalog_snapshot_exists=false\n".to_vec());
        };
        let latest_snapshot_id = latest.sequence.0;
        let mut out = String::from_utf8(
            conflict_snapshot_payload_for_row(&read_kv, catalog, latest)?.into_vec(),
        )
        .map_err(|error| {
            crate::CatalogError::Decode(format!("conflict snapshot payload is not utf-8: {error}"))
        })?;
        out.push_str(
            std::str::from_utf8(&snapshot_changes_after_payload(
                &read_kv,
                catalog,
                DuckLakeSnapshotId(base_snapshot_id),
            )?)
            .map_err(|error| {
                crate::CatalogError::Decode(format!(
                    "snapshot changes payload is not utf-8: {error}"
                ))
            })?,
        );
        let committing_table_ids = payload_u64_values(payload, "table_id")?
            .into_iter()
            .map(TableId)
            .collect::<BTreeSet<_>>();
        if committing_table_ids.is_empty() {
            return Ok(out.into_bytes());
        }
        out.push_str(
            std::str::from_utf8(&global_stats_for_snapshot_payload(
                &read_kv,
                catalog,
                latest_snapshot_id,
                &committing_table_ids,
            )?)
            .map_err(|error| {
                crate::CatalogError::Decode(format!("global stats payload is not utf-8: {error}"))
            })?,
        );
        Ok(out.into_bytes())
    }
}
