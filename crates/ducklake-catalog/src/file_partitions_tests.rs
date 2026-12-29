#[cfg(test)]
mod tests {
    use std::{cell::Cell, collections::BTreeSet};

    use super::super::{
        FilePartitionValueRow, list_file_partition_values_for_data_files,
        stage_file_partition_value,
    };
    use crate::{
        CatalogId, CatalogOrderId, DataFileId, DataFileRow, FakeOrderedCatalogKv, KvBatch,
        OrderedCatalogKv, PartitionKeyIndex, RangeDirection, RangeItem, TableId,
        commit_append_data_files, list_current_data_files_by_partition_value,
        register_file_partition_value,
    };

    #[test]
    fn given_partitioned_and_unpartitioned_files_when_listing_a_value_then_only_its_files_match() {
        let catalog = CatalogId(1);
        let table = TableId(7);
        let mut kv = FakeOrderedCatalogKv::new();
        let files = commit_append_data_files(
            &mut kv,
            catalog,
            [11, 12, 13]
                .map(|id| data_file(DataFileId(id), table))
                .to_vec(),
        )
        .unwrap();
        for (file, value) in files.iter().zip(["eu", "us"]) {
            register_file_partition_value(
                &mut kv,
                catalog,
                FilePartitionValueRow::new(file.data_file_id, table, PartitionKeyIndex(0), value),
            )
            .unwrap();
        }

        let matched = list_current_data_files_by_partition_value(
            &kv,
            catalog,
            table,
            PartitionKeyIndex(0),
            "eu",
        )
        .unwrap();
        let scanned = super::super::list_current_data_files_for_partition_scan(
            &kv,
            catalog,
            table,
            PartitionKeyIndex(0),
            "eu",
        )
        .unwrap();

        let ids = |rows: &[DataFileRow]| {
            rows.iter()
                .map(|row| row.data_file_id.0)
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&matched), [11]);
        assert_eq!(ids(&scanned), [11, 13]);
    }

    #[test]
    fn given_partition_values_for_file_set_when_loaded_twice_then_second_load_uses_cache() {
        let catalog = CatalogId(123);
        let table = TableId(7);
        let data_file_ids = [DataFileId(11), DataFileId(12)];
        let mut inner = FakeOrderedCatalogKv::new();
        for data_file_id in data_file_ids {
            let partition =
                FilePartitionValueRow::new(data_file_id, table, PartitionKeyIndex(0), "eu");
            let mut batch = KvBatch::new();
            stage_file_partition_value(&mut batch, catalog, &partition);
            inner.commit(batch).unwrap();
        }
        let kv = PartitionValueScanCountingKv::new(inner, catalog);
        let data_file_ids = data_file_ids.into_iter().collect();

        let first =
            list_file_partition_values_for_data_files(&kv, catalog, &data_file_ids).unwrap();
        let second =
            list_file_partition_values_for_data_files(&kv, catalog, &data_file_ids).unwrap();

        assert_eq!(first, second);
        assert_eq!(first.len(), 2);
        assert_eq!(kv.file_partition_value_prefix_scans(), 0);
        assert_eq!(kv.file_partition_value_range_scans(), 1);
    }

    #[test]
    fn given_sparse_partition_file_set_when_loaded_then_batches_exact_prefix_scans() {
        let catalog = CatalogId(125);
        let table = TableId(7);
        let data_file_ids = [DataFileId(11), DataFileId(10_000)];
        let mut inner = FakeOrderedCatalogKv::new();
        for data_file_id in data_file_ids {
            let partition =
                FilePartitionValueRow::new(data_file_id, table, PartitionKeyIndex(0), "eu");
            let mut batch = KvBatch::new();
            stage_file_partition_value(&mut batch, catalog, &partition);
            inner.commit(batch).unwrap();
        }
        let kv = PartitionValueScanCountingKv::new(inner, catalog);
        let data_file_ids = data_file_ids.into_iter().collect();

        let rows = list_file_partition_values_for_data_files(&kv, catalog, &data_file_ids).unwrap();

        assert_eq!(rows.len(), 2);
        assert_eq!(kv.file_partition_value_prefix_scans(), 2);
        assert_eq!(kv.file_partition_value_prefix_batches.get(), 1);
        assert_eq!(kv.file_partition_value_range_scans(), 0);
    }

    #[test]
    fn given_mismatched_partition_file_id_when_loading_sparse_prefixes_then_rejects_corruption() {
        let catalog = CatalogId(126);
        let mut kv = FakeOrderedCatalogKv::new();
        let row =
            FilePartitionValueRow::new(DataFileId(12), TableId(7), PartitionKeyIndex(0), "eu");
        let mut batch = KvBatch::new();
        batch.put(
            crate::keys::file_partition_value_key(catalog, DataFileId(11), PartitionKeyIndex(0)),
            row.encode(),
        );
        kv.commit(batch).unwrap();
        let result = list_file_partition_values_for_data_files(
            &kv,
            catalog,
            &BTreeSet::from([DataFileId(11), DataFileId(10_000)]),
        );
        assert!(matches!(result, Err(crate::CatalogError::Decode(_))));
    }

    #[test]
    fn given_empty_partition_cache_when_partition_is_registered_then_next_load_sees_new_row() {
        let catalog = CatalogId(124);
        let table = TableId(7);
        let data_file_id = DataFileId(11);
        let mut kv = FakeOrderedCatalogKv::new();
        commit_append_data_files(&mut kv, catalog, vec![data_file(data_file_id, table)]).unwrap();
        let data_file_ids = [data_file_id].into_iter().collect();

        assert!(
            list_file_partition_values_for_data_files(&kv, catalog, &data_file_ids)
                .unwrap()
                .is_empty()
        );

        register_file_partition_value(
            &mut kv,
            catalog,
            FilePartitionValueRow::new(data_file_id, table, PartitionKeyIndex(0), "eu"),
        )
        .unwrap();

        let rows = list_file_partition_values_for_data_files(&kv, catalog, &data_file_ids).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].data_file_id, data_file_id);
        assert_eq!(rows[0].partition_value, "eu");
    }

    struct PartitionValueScanCountingKv {
        inner: FakeOrderedCatalogKv,
        catalog: CatalogId,
        file_partition_value_prefix_scans: Cell<usize>,
        file_partition_value_range_scans: Cell<usize>,
        file_partition_value_prefix_batches: Cell<usize>,
    }

    impl PartitionValueScanCountingKv {
        fn new(inner: FakeOrderedCatalogKv, catalog: CatalogId) -> Self {
            Self {
                inner,
                catalog,
                file_partition_value_prefix_scans: Cell::new(0),
                file_partition_value_range_scans: Cell::new(0),
                file_partition_value_prefix_batches: Cell::new(0),
            }
        }

        fn file_partition_value_prefix_scans(&self) -> usize {
            self.file_partition_value_prefix_scans.get()
        }

        fn file_partition_value_range_scans(&self) -> usize {
            self.file_partition_value_range_scans.get()
        }
    }

    impl OrderedCatalogKv for PartitionValueScanCountingKv {
        fn get(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
            OrderedCatalogKv::get(&self.inner, key)
        }

        fn batch_get(&self, keys: &[Vec<u8>]) -> crate::CatalogResult<Vec<Option<Vec<u8>>>> {
            OrderedCatalogKv::batch_get(&self.inner, keys)
        }

        fn scan_prefix(
            &self,
            prefix: &[u8],
            direction: RangeDirection,
            limit: usize,
        ) -> crate::CatalogResult<Vec<RangeItem>> {
            if prefix.starts_with(&crate::keys::family_prefix(
                self.catalog,
                crate::keys::KeyFamily::FilePartitionValue,
            )) {
                self.file_partition_value_prefix_scans.set(
                    self.file_partition_value_prefix_scans
                        .get()
                        .saturating_add(1),
                );
            }
            OrderedCatalogKv::scan_prefix(&self.inner, prefix, direction, limit)
        }

        fn scan_prefixes(
            &self,
            prefixes: &[Vec<u8>],
            direction: RangeDirection,
            limit: usize,
        ) -> crate::CatalogResult<Vec<Vec<RangeItem>>> {
            self.file_partition_value_prefix_batches
                .set(self.file_partition_value_prefix_batches.get() + 1);
            prefixes
                .iter()
                .map(|prefix| self.scan_prefix(prefix, direction, limit))
                .collect()
        }

        fn scan_range(
            &self,
            start: &[u8],
            end: &[u8],
            direction: RangeDirection,
            limit: usize,
        ) -> crate::CatalogResult<Vec<RangeItem>> {
            if start.starts_with(&crate::keys::family_prefix(
                self.catalog,
                crate::keys::KeyFamily::FilePartitionValue,
            )) {
                self.file_partition_value_range_scans.set(
                    self.file_partition_value_range_scans
                        .get()
                        .saturating_add(1),
                );
            }
            OrderedCatalogKv::scan_range(&self.inner, start, end, direction, limit)
        }

        fn read_conflict_fence(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
            OrderedCatalogKv::read_conflict_fence(&self.inner, key)
        }
    }

    fn data_file(data_file_id: DataFileId, table_id: TableId) -> DataFileRow {
        DataFileRow::new(
            data_file_id,
            table_id,
            format!("file-{}.parquet", data_file_id.0),
            5,
            128,
            CatalogOrderId::uuid_v7(0),
        )
    }
}
