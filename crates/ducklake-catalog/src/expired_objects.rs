use std::collections::BTreeMap;

use crate::{
    CatalogId, CatalogResult, KvBatch, MacroId, MetadataSettingScope, MutableCatalogKv,
    RangeDirection, SchemaId, TableId, ValidityWindow,
    column_mappings::{list_column_mappings, mapping_entries},
    keys::{
        KeyFamily, family_prefix, macro_object_prefix, schema_object_prefix,
        snapshot_timestamp_prefix, table_object_prefix, table_visibility_key, view_object_prefix,
    },
    maintenance::is_in_use,
    metadata_settings::{list_metadata_settings, metadata_setting_key},
};

/// Keeps a transaction well below its size limit.
const KEYS_PER_TRANSACTION: usize = 10_000;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ObjectId {
    Schema(SchemaId),
    Table(TableId),
    View(TableId),
    Macro(MacroId),
}

impl ObjectId {
    fn versions_prefix(self, catalog: CatalogId) -> Vec<u8> {
        match self {
            Self::Schema(id) => schema_object_prefix(catalog, id),
            Self::Table(id) => table_object_prefix(catalog, id),
            Self::View(id) => view_object_prefix(catalog, id),
            Self::Macro(id) => macro_object_prefix(catalog, id),
        }
    }
}

/// Removes the dropped schemas, tables, views and macros that no remaining
/// snapshot shows, with their settings and name maps. Returns how many objects
/// it removed.
///
/// An object that still exists keeps all of its versions, which tell when its
/// columns changed. A dropped object never changes again, so no commit can
/// conflict with this.
pub(crate) fn remove_expired_objects(
    kv: &mut impl MutableCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<usize> {
    let read_ahead = kv.read_ahead(&[
        family_prefix(catalog, KeyFamily::Object),
        snapshot_timestamp_prefix(catalog),
    ])?;
    let reads = read_ahead.as_ref().unwrap_or(kv);
    let tables = crate::table_store::list_table_rows(reads, catalog)?;
    let schemas = crate::schema_store::list_schema_rows(reads, catalog)?;
    let views = crate::view_store::list_view_rows(reads, catalog)?;
    let macros = crate::macro_store::list_macro_rows(reads, catalog)?;
    let snapshots = crate::store::load_snapshots(reads, catalog)?;

    let mut is_expired = BTreeMap::new();
    let mut add_version = |id, validity: ValidityWindow| {
        *is_expired.entry(id).or_insert(true) &=
            validity.end_order.is_some() && !is_in_use(validity, &snapshots);
    };
    for row in &tables {
        add_version(ObjectId::Table(row.table_id), row.validity);
    }
    for row in schemas {
        add_version(ObjectId::Schema(row.schema_id), row.validity);
    }
    for row in views {
        add_version(ObjectId::View(row.view_id), row.validity);
    }
    for row in macros {
        add_version(ObjectId::Macro(row.macro_id), row.validity);
    }
    is_expired.retain(|_, is_expired| *is_expired);
    if is_expired.is_empty() {
        return Ok(0);
    }

    // The versions go last: a later run finds the rest through them.
    let mut keys = Vec::new();
    for row in list_metadata_settings(kv, catalog)? {
        let owner = match row.scope {
            MetadataSettingScope::Global => continue,
            MetadataSettingScope::Schema(id) => ObjectId::Schema(SchemaId(id)),
            MetadataSettingScope::Table(id) => ObjectId::Table(TableId(id)),
        };
        if is_expired.contains_key(&owner) {
            keys.push(metadata_setting_key(catalog, row.scope, &row.key));
        }
    }
    for row in list_column_mappings(kv, catalog, None)? {
        if is_expired.contains_key(&ObjectId::Table(row.table_id)) {
            keys.extend(
                mapping_entries(catalog, &row)
                    .into_iter()
                    .map(|(key, _)| key),
            );
        }
    }
    for row in &tables {
        if is_expired.contains_key(&ObjectId::Table(row.table_id)) {
            keys.push(table_visibility_key(
                catalog,
                row.validity.begin_order,
                row.table_id,
            ));
        }
    }
    let prefixes = is_expired
        .keys()
        .map(|id| id.versions_prefix(catalog))
        .collect::<Vec<_>>();
    let versions = kv.scan_prefixes(&prefixes, RangeDirection::Forward, usize::MAX)?;
    keys.extend(versions.into_iter().flatten().map(|item| item.key));

    for keys in keys.chunks(KEYS_PER_TRANSACTION) {
        let mut batch = KvBatch::new();
        for key in keys {
            batch.delete(key.clone());
        }
        kv.commit(batch)?;
    }
    crate::store::invalidate_runtime_read_context(catalog);
    Ok(is_expired.len())
}

#[cfg(test)]
#[path = "expired_objects_tests.rs"]
mod expired_objects_tests;
