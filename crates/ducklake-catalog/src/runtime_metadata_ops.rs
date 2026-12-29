use crate::{
    CatalogId, CatalogResult, MetadataSettingRow, OrderedCatalogKv, TableId, list_all_snapshots,
    list_metadata_settings,
    runtime_foundationdb::{
        runtime_foundationdb_initialize_ducklake, runtime_foundationdb_metadata_exists,
        runtime_foundationdb_touch_catalog,
    },
    runtime_payload::{optional_payload_string_value, payload_string_value, payload_u64_value},
    runtime_protocol::RuntimeCatalogBackend,
    runtime_snapshots::{SchemaVersionSnapshotScope, snapshot_schema_versions_by_order},
    schema_version_state::load_schema_version_begin_snapshot,
};

pub(crate) fn attach_metadata(
    backend: RuntimeCatalogBackend,
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let catalog = attach_metadata_catalog_id(backend, catalog, payload)?;
    runtime_foundationdb_touch_catalog(catalog)?;
    Ok(metadata_operation_payload(
        "AttachMetadata",
        backend,
        payload.len(),
        &[
            "metadata_attached=true",
            &format!("runtime_catalog_id={}", catalog.0),
        ],
    ))
}

pub(crate) fn resolve_catalog_id(
    backend: RuntimeCatalogBackend,
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let catalog = attach_metadata_catalog_id(backend, catalog, payload)?;
    Ok(metadata_operation_payload(
        "ResolveCatalogId",
        backend,
        payload.len(),
        &[&format!("runtime_catalog_id={}", catalog.0)],
    ))
}

pub(crate) fn metadata_exists(
    _backend: RuntimeCatalogBackend,
    catalog: CatalogId,
) -> CatalogResult<Vec<u8>> {
    let exists = runtime_foundationdb_metadata_exists(catalog)?;
    Ok(format!("metadata_exists={exists}\n").into_bytes())
}

fn attach_metadata_catalog_id(
    _backend: RuntimeCatalogBackend,
    fallback: CatalogId,
    payload: &[u8],
) -> CatalogResult<CatalogId> {
    if payload.is_empty() {
        return Ok(fallback);
    }
    {
        if let Some(identity) = optional_payload_string_value(payload, "catalog_identity")? {
            return Ok(CatalogId(runtime_catalog_hash([identity.as_str()])));
        }
        let metadata_path = optional_payload_string_value(payload, "metadata_path")?;
        let metadata_schema = optional_payload_string_value(payload, "metadata_schema")?;
        if metadata_path.is_none() && metadata_schema.is_none() {
            return Ok(fallback);
        }
        let metadata_path = metadata_path.unwrap_or_default();
        // DuckLake fills an omitted metadata schema from the attached catalog's
        // default after AttachMetadata. Treat the aux_catalog default as `main`
        // so that the manager replacement during initialization keeps the same
        // FoundationDB catalog identity.
        let metadata_schema = metadata_schema
            .filter(|schema| !schema.is_empty())
            .unwrap_or_else(|| "main".to_owned());
        Ok(CatalogId(runtime_catalog_hash([
            metadata_path.as_str(),
            metadata_schema.as_str(),
        ])))
    }
}

fn runtime_catalog_hash<const N: usize>(fields: [&str; N]) -> u64 {
    const FNV_OFFSET: u64 = 14_695_981_039_346_656_037;
    const FNV_PRIME: u64 = 1_099_511_628_211;
    let mut hash = FNV_OFFSET;
    for field in fields {
        for byte in field.bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        hash ^= u64::from(b'\n');
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    if hash < 2 { hash + 2 } else { hash }
}

pub(crate) fn initialize_ducklake(
    backend: RuntimeCatalogBackend,
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let metadata = initialization_metadata_settings(payload)?;
    let order = runtime_foundationdb_initialize_ducklake(catalog, &metadata)?;
    Ok(format!(
        "runtime_ffi=ok\noperation=InitializeDuckLake\nbackend={}\ncatalog_snapshot_order={order}\n",
        backend.as_str()
    )
    .into_bytes())
}

fn initialization_metadata_settings(payload: &[u8]) -> CatalogResult<Vec<MetadataSettingRow>> {
    let encrypted = payload_string_value(
        payload,
        "encrypted",
        "InitializeDuckLake missing encrypted setting",
    )?;
    if !matches!(encrypted.as_str(), "true" | "false") {
        return Err(crate::CatalogError::Decode(format!(
            "InitializeDuckLake encrypted setting must be true or false, got {encrypted}"
        )));
    }
    Ok(vec![
        MetadataSettingRow::global(
            "version",
            payload_string_value(
                payload,
                "version",
                "InitializeDuckLake missing version setting",
            )?,
        ),
        MetadataSettingRow::global(
            "created_by",
            payload_string_value(
                payload,
                "created_by",
                "InitializeDuckLake missing created_by setting",
            )?,
        ),
        MetadataSettingRow::global(
            "data_path",
            payload_string_value(
                payload,
                "data_path",
                "InitializeDuckLake missing data_path setting",
            )?,
        ),
        MetadataSettingRow::global("encrypted", encrypted),
    ])
}

pub(crate) fn list_config_options(
    _backend: RuntimeCatalogBackend,
    catalog: CatalogId,
) -> CatalogResult<Vec<u8>> {
    let rows = {
        let kv = open_foundationdb_catalog()?;
        list_metadata_settings(&kv, catalog)?
    };
    Ok(config_options_payload(&rows).into_bytes())
}

pub(crate) fn read_metadata_table(catalog: CatalogId, payload: &[u8]) -> CatalogResult<Vec<u8>> {
    let name = payload_string_value(payload, "table_name", "missing table_name")?;
    let kv = open_foundationdb_catalog()?;
    #[cfg(feature = "foundationdb")]
    let kv = kv.with_read_version()?;
    crate::runtime_metadata_tables::metadata_table_payload(&kv, catalog, &name)
}

/// The next row id of each inline table that the payload names, in its order.
pub(crate) fn get_inline_next_row_ids(
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let payload = std::str::from_utf8(payload).map_err(|error| {
        crate::CatalogError::Decode(format!("inline table names are not utf-8: {error}"))
    })?;
    let keys = payload
        .lines()
        .filter_map(|line| line.strip_prefix("inlined_table_name="))
        .map(|name| {
            let (table_id, schema_id) =
                crate::runtime_inline_ops::generated_inline_table_ids(name)?.ok_or_else(|| {
                    crate::CatalogError::Decode(format!("unknown inline table name {name}"))
                })?;
            Ok(crate::keys::inline_next_row_id_key(
                catalog, table_id, schema_id,
            ))
        })
        .collect::<CatalogResult<Vec<_>>>()?;
    let mut out = String::new();
    for value in open_foundationdb_catalog()?.batch_get(&keys)? {
        let next_row_id = crate::inline_data::decode_inline_next_row_id(value.as_deref())?;
        out.push_str(&format!("inline_next_row_id\t{next_row_id}\n"));
    }
    Ok(out.into_bytes())
}

pub(crate) fn list_inlined_tables(catalog: CatalogId, payload: &[u8]) -> CatalogResult<Vec<u8>> {
    let table_id = TableId(payload_u64_value(payload, "table_id", "missing table_id")?);
    let kv = open_foundationdb_catalog()?;
    // Registrations remain readable for retained snapshots after the table is
    // dropped.
    let table = crate::table_store::load_latest_table_version(&kv, catalog, table_id)?;
    let mut out = String::new();
    if let Some(table) = table {
        for inlined in table.inlined_data_tables {
            out.push_str(&format!("inlined_table\t{}\n", inlined.table_name));
        }
    }
    Ok(out.into_bytes())
}

pub(crate) fn list_null_only_columns(catalog: CatalogId, payload: &[u8]) -> CatalogResult<Vec<u8>> {
    let table_id = TableId(payload_u64_value(payload, "table_id", "missing table_id")?);
    let snapshot = crate::DuckLakeSnapshotId(payload_u64_value(
        payload,
        "snapshot_id",
        "missing snapshot_id",
    )?);
    let kv = open_foundationdb_catalog()?;
    let columns = crate::runtime_column_values::list_null_only_columns(
        &kv,
        catalog,
        crate::runtime_column_values::ColumnValuesRequest {
            table_id,
            snapshot_id: snapshot,
            columns: payload_u64_values(payload, "column_id")?
                .into_iter()
                .map(crate::ColumnId)
                .collect(),
        },
    )?;
    Ok(columns
        .into_iter()
        .map(|column| format!("null_only_column\t{}\n", column.0))
        .collect::<String>()
        .into_bytes())
}

pub(crate) fn get_table_schema_versions(
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let table_id = TableId(payload_u64_value(payload, "table_id", "missing table_id")?);
    let snapshot = crate::DuckLakeSnapshotId(payload_u64_value(
        payload,
        "snapshot_id",
        "missing snapshot_id",
    )?);
    let kv = open_foundationdb_catalog()?;
    let versions = crate::runtime_table_schema_versions::TableSchemaVersions::load(
        &kv, catalog, table_id, snapshot,
    )?;
    Ok(format!(
        "creation={}\nlast_change={}\n",
        versions
            .creation
            .map(|value| value.to_string())
            .unwrap_or_default(),
        versions
            .last_change
            .map(|value| value.to_string())
            .unwrap_or_default(),
    )
    .into_bytes())
}

pub(crate) fn list_tables_with_data_files(catalog: CatalogId) -> CatalogResult<Vec<u8>> {
    let kv = open_foundationdb_catalog()?;
    let table_ids = crate::table_store::list_current_table_rows(&kv, catalog)?
        .into_iter()
        .map(|table| table.table_id)
        .collect::<Vec<_>>();
    let prefixes = table_ids
        .iter()
        .map(|table_id| crate::keys::current_data_file_prefix(catalog, *table_id))
        .collect::<Vec<_>>();
    Ok(table_ids
        .into_iter()
        .zip(kv.scan_prefixes(&prefixes, crate::RangeDirection::Forward, 1)?)
        .filter(|(_, files)| !files.is_empty())
        .map(|(table_id, _)| format!("table_id\t{}\n", table_id.0))
        .collect::<String>()
        .into_bytes())
}

pub(crate) fn list_partition_schema_versions(
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let table_id = TableId(payload_u64_value(payload, "table_id", "missing table_id")?);
    let kv = open_foundationdb_catalog()?;
    let versions =
        crate::runtime_table_schema_versions::partition_schema_versions(&kv, catalog, table_id)?;
    Ok(versions
        .into_iter()
        .map(|(partition_id, schema_version)| {
            format!("partition_schema_version\t{partition_id}\t{schema_version}\n")
        })
        .collect::<String>()
        .into_bytes())
}

pub(crate) fn lookup_begin_snapshot_for_schema_version(
    _backend: RuntimeCatalogBackend,
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let table_id = TableId(payload_u64_value(
        payload,
        "table_id",
        "GetBeginSnapshotForSchemaVersion missing table_id",
    )?);
    let schema_version = payload_u64_value(
        payload,
        "schema_version",
        "GetBeginSnapshotForSchemaVersion missing schema_version",
    )?;
    let kv = open_foundationdb_catalog()?;
    render_schema_begin_descriptor(&kv, catalog, table_id, schema_version)
}

fn render_schema_begin_descriptor(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    schema_version: u64,
) -> CatalogResult<Vec<u8>> {
    let stable = load_schema_version_begin_snapshot(kv, catalog, schema_version)?;
    let begin = stable.map_or_else(
        || begin_snapshot_for_schema_version(kv, catalog, table_id, schema_version),
        Ok,
    )?;
    Ok(format!(
        "begin_snapshot_id={begin}\nstable_schema_begin={}\n",
        stable.is_some()
    )
    .into_bytes())
}

fn begin_snapshot_for_schema_version(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    schema_version: u64,
) -> CatalogResult<crate::DuckLakeSnapshotId> {
    if let Some(begin_snapshot) = load_schema_version_begin_snapshot(kv, catalog, schema_version)? {
        return Ok(begin_snapshot);
    }
    let snapshots = list_all_snapshots(kv, catalog)?;
    let table_rows = crate::table_store::list_table_rows_for_table(kv, catalog, table_id)?;
    let schema_versions =
        snapshot_schema_versions_by_order(kv, catalog, SchemaVersionSnapshotScope::All)?;
    for snapshot in &snapshots {
        if schema_versions.get(&snapshot.order).copied() != Some(schema_version) {
            continue;
        }
        let Some(table) = table_rows
            .iter()
            .find(|row| row.table_id == table_id && row.validity.is_visible_at(snapshot.order))
        else {
            continue;
        };
        if table.validity.begin_order <= snapshot.order {
            return Ok(crate::DuckLakeSnapshotId(snapshot.sequence.0));
        }
    }
    for row in &table_rows {
        if row.table_id == table_id
            && row
                .inlined_data_tables
                .iter()
                .any(|inlined| inlined.schema_version == schema_version)
        {
            let Some(snapshot_id) =
                snapshot_sequence_for_order(&snapshots, row.validity.begin_order)
            else {
                return Err(crate::CatalogError::Decode(format!(
                    "no snapshot contains inline schema version {schema_version} for table {}",
                    table_id.0
                )));
            };
            return Ok(crate::DuckLakeSnapshotId(snapshot_id));
        }
    }
    Err(crate::CatalogError::NotFound("table schema version"))
}

mod current_stats;
mod data_files;
mod delete_files;
mod file_statistics_request;
mod file_stats;
pub(crate) use file_statistics_request::list_current_metadata_file_column_stats_rows_for_data_file_ids;
#[cfg(feature = "foundationdb")]
mod file_stats_aggregate;
mod global_stats_merge;
mod global_stats_model;
mod global_stats_requests;
mod metadata_queries;
mod payload_parser;
#[cfg(feature = "foundationdb")]
pub(crate) mod stored_table_stats;

use current_stats::*;
pub(crate) use file_stats::{
    list_column_mapping_rows, list_file_partition_value_rows_for_data_file_ids,
    list_global_stats_for_snapshot, list_snapshot_stats_and_changes_inputs, list_table_sizes,
};
use global_stats_merge::*;
#[cfg(any(test, feature = "foundationdb"))]
use global_stats_model::*;
#[cfg(any(test, feature = "foundationdb"))]
use global_stats_requests::*;
use metadata_queries::*;
pub(crate) use payload_parser::open_foundationdb_catalog;
use payload_parser::*;
#[cfg(feature = "foundationdb")]
pub(crate) use payload_parser::{column_mapping_payload, config_option_changes_payload};

#[cfg(test)]
#[path = "runtime_metadata_ops_tests.rs"]
mod runtime_metadata_ops_tests;
