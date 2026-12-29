use super::metadata_table_payload;
use crate::{
    CatalogId, FakeOrderedCatalogKv, RawSnapshotSequence, TableId, TableRow,
    commit_create_table_row, commit_drop_tables, initialize_catalog_if_absent, latest_snapshot,
};

const CATALOG: CatalogId = CatalogId(1);

fn catalog_with_table() -> FakeOrderedCatalogKv {
    let mut kv = FakeOrderedCatalogKv::new();
    initialize_catalog_if_absent(&mut kv, CATALOG).unwrap();
    let order = latest_snapshot(&kv, CATALOG).unwrap().unwrap().order;
    let row = TableRow::new(TableId(1), "orders", order);
    commit_create_table_row(&mut kv, CATALOG, row).unwrap();
    kv
}

/// The named columns of every row. NULL is an empty field.
fn rows(kv: &FakeOrderedCatalogKv, table: &str, columns: &[&str]) -> Vec<Vec<String>> {
    let payload = String::from_utf8(metadata_table_payload(kv, CATALOG, table).unwrap()).unwrap();
    let mut lines = payload.lines().map(|line| line.split('\t').skip(1));
    let names = lines.next().unwrap().collect::<Vec<_>>();
    let positions = columns.iter().map(|column| {
        let position = names.iter().position(|name| name == column);
        position.unwrap_or_else(|| panic!("no column {column} in {names:?}"))
    });
    let positions = positions.collect::<Vec<_>>();
    lines
        .map(|fields| {
            let fields = fields.collect::<Vec<_>>();
            positions.iter().map(|at| fields[*at].to_owned()).collect()
        })
        .collect()
}

#[test]
fn given_new_catalog_when_reading_schemas_then_the_implicit_main_schema_is_listed() {
    let mut kv = FakeOrderedCatalogKv::new();
    initialize_catalog_if_absent(&mut kv, CATALOG).unwrap();

    let schemas = rows(&kv, "ducklake_schema", &["schema_id", "end_snapshot"]);

    assert_eq!(schemas, [["0", ""]]);
}

#[test]
fn given_dropped_table_when_reading_tables_then_the_row_ends_at_the_drop() {
    let mut kv = catalog_with_table();
    let columns = ["table_id", "begin_snapshot", "end_snapshot"];
    let created = latest_snapshot(&kv, CATALOG).unwrap().unwrap().sequence;
    assert_eq!(
        rows(&kv, "ducklake_table", &columns),
        [["1", &created.0.to_string(), ""]]
    );

    commit_drop_tables(&mut kv, CATALOG, &[TableId(1)]).unwrap();

    let RawSnapshotSequence(dropped) = created.next();
    assert_eq!(
        rows(&kv, "ducklake_table", &columns),
        [["1", &created.0.to_string(), &dropped.to_string()]]
    );
}

#[test]
fn given_unknown_name_when_reading_then_it_is_refused() {
    let kv = catalog_with_table();
    assert!(metadata_table_payload(&kv, CATALOG, "ducklake_inlined_data_1_1").is_err());
}
