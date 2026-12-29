use super::remove_expired_objects;
use crate::{
    CatalogId, ColumnMappingRow, FakeOrderedCatalogKv, MacroId, MacroImplementationRow, MacroRow,
    MetadataSettingRow, RawSnapshotSequence, SchemaId, TableId, TableRow,
    column_mappings::{list_column_mappings, put_column_mappings},
    commit_create_macro_rows, commit_create_table_row, commit_drop_macros, commit_drop_tables,
    expire_snapshots, initialize_catalog_if_absent, latest_snapshot, list_metadata_settings,
    macro_store::list_macro_rows,
    set_metadata_setting,
    table_store::list_table_rows,
};

const CATALOG: CatalogId = CatalogId(1);
const DROPPED: TableId = TableId(1);
const LIVE: TableId = TableId(2);

/// Two tables with an option and a name map each. The first one is dropped.
fn catalog_with_dropped_table() -> FakeOrderedCatalogKv {
    let mut kv = FakeOrderedCatalogKv::new();
    initialize_catalog_if_absent(&mut kv, CATALOG).unwrap();
    for id in [DROPPED, LIVE] {
        let order = latest_snapshot(&kv, CATALOG).unwrap().unwrap().order;
        let row = TableRow::new(id, format!("t{}", id.0), order);
        commit_create_table_row(&mut kv, CATALOG, row).unwrap();
        let setting = MetadataSettingRow::table("parquet_version", "2", id.0);
        set_metadata_setting(&mut kv, CATALOG, setting).unwrap();
    }
    let mappings = [DROPPED, LIVE].map(|table_id| ColumnMappingRow {
        mapping_id: table_id.0,
        table_id,
        mapping_type: "map_by_name".to_owned(),
        columns: Vec::new(),
    });
    put_column_mappings(&mut kv, CATALOG, mappings.to_vec()).unwrap();
    commit_drop_tables(&mut kv, CATALOG, &[DROPPED]).unwrap();
    kv
}

fn expire_all_but_latest(kv: &mut FakeOrderedCatalogKv) {
    let latest = latest_snapshot(kv, CATALOG).unwrap().unwrap().sequence.0;
    let sequences = (0..latest).map(RawSnapshotSequence).collect::<Vec<_>>();
    expire_snapshots(kv, CATALOG, &sequences).unwrap();
}

fn remaining_tables(kv: &FakeOrderedCatalogKv) -> [Vec<TableId>; 3] {
    let tables = list_table_rows(kv, CATALOG).unwrap();
    let settings = list_metadata_settings(kv, CATALOG).unwrap();
    let mappings = list_column_mappings(kv, CATALOG, None).unwrap();
    let mut table_ids = tables.iter().map(|row| row.table_id).collect::<Vec<_>>();
    table_ids.dedup();
    [
        table_ids,
        settings
            .iter()
            .filter_map(|row| match row.scope {
                crate::MetadataSettingScope::Table(id) => Some(TableId(id)),
                _ => None,
            })
            .collect(),
        mappings.iter().map(|row| row.table_id).collect(),
    ]
}

#[test]
fn given_dropped_table_when_a_snapshot_still_shows_it_then_everything_stays() {
    let mut kv = catalog_with_dropped_table();

    assert_eq!(remove_expired_objects(&mut kv, CATALOG).unwrap(), 0);
    assert_eq!(remaining_tables(&kv), [(); 3].map(|()| vec![DROPPED, LIVE]));
}

#[test]
fn given_dropped_table_when_its_snapshots_are_expired_then_only_the_live_table_stays() {
    let mut kv = catalog_with_dropped_table();
    expire_all_but_latest(&mut kv);

    assert_eq!(remove_expired_objects(&mut kv, CATALOG).unwrap(), 1);
    assert_eq!(remaining_tables(&kv), [(); 3].map(|()| vec![LIVE]));
    assert_eq!(remove_expired_objects(&mut kv, CATALOG).unwrap(), 0);
}

#[test]
fn given_dropped_macro_when_its_snapshots_are_expired_then_it_is_removed() {
    let mut kv = FakeOrderedCatalogKv::new();
    initialize_catalog_if_absent(&mut kv, CATALOG).unwrap();
    let order = latest_snapshot(&kv, CATALOG).unwrap().unwrap().order;
    let implementation = MacroImplementationRow {
        dialect: "duckdb".to_owned(),
        sql: "1".to_owned(),
        macro_type: "scalar".to_owned(),
        parameters: Vec::new(),
    };
    let row = MacroRow::new(MacroId(5), SchemaId(0), "one", vec![implementation], order);
    commit_create_macro_rows(&mut kv, CATALOG, vec![row], None).unwrap();
    commit_drop_macros(&mut kv, CATALOG, &[MacroId(5)], None).unwrap();
    expire_all_but_latest(&mut kv);

    assert_eq!(remove_expired_objects(&mut kv, CATALOG).unwrap(), 1);
    assert!(list_macro_rows(&kv, CATALOG).unwrap().is_empty());
}
