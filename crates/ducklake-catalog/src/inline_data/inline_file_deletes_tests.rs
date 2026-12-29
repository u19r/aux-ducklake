use super::{InlineFileDeletionEntry, InlineFileDeletionRow, scan_inline_file_deletions};
use crate::{
    CatalogId, CatalogOrderId, DataFileId, FakeOrderedCatalogKv, TableId,
    commit_inline_file_deletions, initialize_catalog_if_absent,
    keys::inline_file_deletion_table_prefix, latest_snapshot,
};

const CATALOG: CatalogId = CatalogId(1);
const TABLE: TableId = TableId(2);

fn deletions(file: u64, row_ids: impl Iterator<Item = u64>) -> Vec<InlineFileDeletionRow> {
    row_ids
        .map(|row_id| {
            InlineFileDeletionRow::new(TABLE, DataFileId(file), row_id, CatalogOrderId::uuid_v7(0))
        })
        .collect()
}

#[test]
fn given_scattered_deletions_when_packing_then_entries_are_few_and_keep_every_row() {
    let mut kv = FakeOrderedCatalogKv::new();
    initialize_catalog_if_absent(&mut kv, CATALOG).unwrap();
    let mut rows = deletions(5, (0..100_000).map(|row| row * 3));
    rows.extend(deletions(6, [u64::MAX - 1, u64::MAX].into_iter()));

    let entries = InlineFileDeletionEntry::from_rows(&rows);
    commit_inline_file_deletions(&mut kv, CATALOG, rows.clone()).unwrap();

    let order = latest_snapshot(&kv, CATALOG).unwrap().unwrap().order;
    let stored = scan_inline_file_deletions(
        &kv,
        CATALOG,
        &inline_file_deletion_table_prefix(CATALOG, TABLE),
    )
    .unwrap();
    assert!(entries.len() < 10, "{} entries", entries.len());
    assert!(entries.iter().all(|entry| entry.encode().len() < 33_000));
    assert_eq!(stored.len(), rows.len());
    assert!(stored.iter().zip(&rows).all(|(stored, row)| {
        (
            stored.data_file_id,
            stored.row_id,
            stored.validity.begin_order,
        ) == (row.data_file_id, row.row_id, order)
    }));
}

#[test]
fn given_other_entry_version_when_decoding_then_it_is_rejected() {
    let entry = InlineFileDeletionEntry::from_rows(&deletions(5, 0..3)).remove(0);
    let mut item = crate::kv::RangeItem {
        key: entry.key(CATALOG),
        value: entry.encode(),
    };
    assert_eq!(
        InlineFileDeletionEntry::decode(CATALOG, &item).unwrap(),
        entry
    );

    item.value[0] = 2;

    assert!(InlineFileDeletionEntry::decode(CATALOG, &item).is_err());
}
