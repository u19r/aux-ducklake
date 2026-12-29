use std::{cell::RefCell, collections::BTreeSet};

use crate::{
    CatalogId, CatalogOrderId, FakeOrderedCatalogKv, KvBatch, OrderedCatalogKv, RangeDirection,
    RangeItem, SchemaId, TableId,
    inline_change_feed::{
        InlineRowChangeKind, list_inline_row_deletions, stage_inline_insertion,
        stage_inline_row_deletions,
    },
    keys::{inline_row_deletion_scan_start, inline_table_change_key},
};

struct ScanRecordingKv {
    inner: FakeOrderedCatalogKv,
    scanned_prefixes: RefCell<Vec<Vec<u8>>>,
    scanned_ranges: RefCell<Vec<(Vec<u8>, Vec<u8>)>>,
}

impl ScanRecordingKv {
    fn new(inner: FakeOrderedCatalogKv) -> Self {
        Self {
            inner,
            scanned_prefixes: RefCell::new(Vec::new()),
            scanned_ranges: RefCell::new(Vec::new()),
        }
    }

    fn scanned_ranges(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.scanned_ranges.borrow().clone()
    }
}

impl OrderedCatalogKv for ScanRecordingKv {
    fn get(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
        Ok(self.inner.get(key))
    }

    fn scan_prefix(
        &self,
        prefix: &[u8],
        direction: RangeDirection,
        limit: usize,
    ) -> crate::CatalogResult<Vec<RangeItem>> {
        self.scanned_prefixes.borrow_mut().push(prefix.to_vec());
        Ok(self.inner.scan_prefix(prefix, direction, limit))
    }

    fn scan_range(
        &self,
        start: &[u8],
        end: &[u8],
        direction: RangeDirection,
        limit: usize,
    ) -> crate::CatalogResult<Vec<RangeItem>> {
        self.scanned_ranges
            .borrow_mut()
            .push((start.to_vec(), end.to_vec()));
        Ok(self.inner.scan_range(start, end, direction, limit))
    }

    fn read_conflict_fence(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
        Ok(self.inner.read_conflict_fence(key))
    }
}

#[test]
fn given_deletions_of_several_schemas_when_listing_one_then_scan_covers_only_its_range() {
    let catalog = CatalogId(42);
    let table = TableId(7);
    let wanted_schema = SchemaId(11);
    let other_schema = SchemaId(12);
    let start_order = CatalogOrderId::uuid_v7(10);
    let wanted_order = CatalogOrderId::uuid_v7(20);
    let end_order = CatalogOrderId::uuid_v7(30);
    let later_order = CatalogOrderId::uuid_v7(40);
    let mut kv = FakeOrderedCatalogKv::new();
    let mut batch = KvBatch::new();

    stage_inline_insertion(&mut batch, catalog, table, wanted_order, b"row\t1\tvalue\n").unwrap();
    stage_inline_row_deletions(
        &mut batch,
        catalog,
        table,
        other_schema,
        wanted_order,
        &BTreeSet::from([2]),
    );
    stage_inline_row_deletions(
        &mut batch,
        catalog,
        table,
        wanted_schema,
        wanted_order,
        &BTreeSet::from([3]),
    );
    stage_inline_row_deletions(
        &mut batch,
        catalog,
        table,
        wanted_schema,
        later_order,
        &BTreeSet::from([4]),
    );
    kv.commit(batch).unwrap();
    assert_eq!(
        kv.get(&inline_table_change_key(
            catalog,
            wanted_order,
            InlineRowChangeKind::Inserted,
            table,
        )),
        Some(Vec::new()),
        "insert changes must write the compact table-level change index"
    );

    let recording = ScanRecordingKv::new(kv);
    let rows = list_inline_row_deletions(
        &recording,
        catalog,
        table,
        wanted_schema,
        start_order,
        end_order,
    )
    .unwrap();

    assert_eq!(
        rows.iter().map(|row| row.row_id).collect::<Vec<_>>(),
        vec![3]
    );
    assert_eq!(recording.scanned_ranges().len(), 1);
    assert!(
        recording.scanned_ranges()[0]
            .0
            .starts_with(&inline_row_deletion_scan_start(
                catalog,
                table,
                wanted_schema,
                start_order,
            )),
        "deleted inline row lookup must scan only the wanted schema and orders"
    );
}

#[test]
fn given_scattered_deleted_rows_when_staging_then_one_entry_covers_them() {
    let (catalog, table, schema) = (CatalogId(42), TableId(7), SchemaId(11));
    let order = CatalogOrderId::uuid_v7(20);
    let deleted = BTreeSet::from([1, 2, 3, 7]);
    let mut kv = FakeOrderedCatalogKv::new();
    let mut batch = KvBatch::new();
    stage_inline_row_deletions(&mut batch, catalog, table, schema, order, &deleted);
    assert_eq!(
        batch.writes().len(),
        2,
        "the deletion entry and the table-level entry"
    );
    kv.commit(batch).unwrap();

    let listed = list_inline_row_deletions(&kv, catalog, table, schema, order, order)
        .unwrap()
        .into_iter()
        .map(|change| change.row_id)
        .collect::<BTreeSet<_>>();

    assert_eq!(listed, deleted);
}

#[test]
fn given_many_scattered_deleted_rows_when_encoded_then_entries_stay_small_and_decode_to_the_rows() {
    let (catalog, table, schema) = (CatalogId(42), TableId(7), SchemaId(11));
    let order = CatalogOrderId::uuid_v7(20);
    let deleted = (0..100_000)
        .map(|row_id| row_id * 2)
        .collect::<BTreeSet<_>>();
    let mut kv = FakeOrderedCatalogKv::new();
    let mut batch = KvBatch::new();
    stage_inline_row_deletions(&mut batch, catalog, table, schema, order, &deleted);
    assert!(batch.writes().iter().all(|(_, value)| value.len() < 33_000));
    assert!(batch.writes().len() < 10);
    kv.commit(batch).unwrap();

    let listed = list_inline_row_deletions(&kv, catalog, table, schema, order, order)
        .unwrap()
        .into_iter()
        .map(|change| change.row_id)
        .collect::<BTreeSet<_>>();

    assert_eq!(listed, deleted);
}
