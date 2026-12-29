use super::{TableSize, table_sizes_at};
use crate::{
    CatalogId, CatalogOrderId, DataFileId, DataFileRow, DeleteFileId, DeleteFileRow,
    FakeOrderedCatalogKv, TableId, TableRow, commit_append_data_files, commit_create_table_row,
    commit_register_delete_files, initialize_catalog_if_absent, latest_snapshot,
};

#[test]
fn given_a_later_delete_when_sizes_are_read_then_each_snapshot_counts_its_own_files() {
    let catalog = CatalogId(1);
    let table = TableId(7);
    let order = CatalogOrderId::uuid_v7(0);
    let mut kv = FakeOrderedCatalogKv::new();
    initialize_catalog_if_absent(&mut kv, catalog).unwrap();
    commit_create_table_row(&mut kv, catalog, TableRow::new(table, "events", order)).unwrap();
    commit_append_data_files(
        &mut kv,
        catalog,
        [(1, 100), (2, 200)]
            .map(|(id, bytes)| {
                DataFileRow::new(
                    DataFileId(id),
                    table,
                    format!("{id}.parquet"),
                    5,
                    bytes,
                    order,
                )
            })
            .to_vec(),
    )
    .unwrap();
    let before = latest_snapshot(&kv, catalog).unwrap().unwrap();
    commit_register_delete_files(
        &mut kv,
        catalog,
        vec![DeleteFileRow::new(
            DeleteFileId(3),
            DataFileId(1),
            "3.parquet",
            2,
            30,
            order,
        )],
    )
    .unwrap();
    let after = latest_snapshot(&kv, catalog).unwrap().unwrap();

    let size = |snapshot| {
        table_sizes_at(&kv, catalog, snapshot)
            .unwrap()
            .remove(&table)
            .unwrap()
    };

    let files = TableSize {
        file_count: 2,
        file_bytes: 300,
        ..TableSize::default()
    };
    assert_eq!(size(&before), files);
    assert_eq!(
        size(&after),
        TableSize {
            delete_file_count: 1,
            delete_file_bytes: 30,
            ..files
        }
    );
}
