use crate::{
    CatalogError, CatalogId, CatalogResult, ColumnId, DataFileId, DataFileRow, FdbOrderedCatalogKv,
    FileColumnStatsRow, FilePartitionValueRow, PartitionKeyIndex,
    fdb_async::{MAX_FDB_READ_RETRIES, is_retryable_async_catalog_error},
    fdb_data_mutation_staging::{stage_maintenance_version, stage_rows_removed},
    fdb_runtime::map_fdb_commit_error,
    file_partitions::remove_cached_file_partition_values,
    file_stats::{
        remove_cached_file_column_stats_for_data_file, remove_cached_file_column_stats_rows,
    },
    keys::{
        KeyFamily, current_data_file_key, data_file_begin_key, data_file_end_key, data_file_key,
        family_prefix, file_column_stats_key, file_partition_value_key,
        file_partition_value_prefix,
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AsyncFileCleanupMetadataCounts {
    pub partition_values: usize,
    pub column_stats: usize,
}

impl FdbOrderedCatalogKv {
    pub async fn remove_expired_data_file_metadata_async(
        &self,
        catalog: CatalogId,
        data_file_id: DataFileId,
    ) -> CatalogResult<bool> {
        let Some(value) = self
            .get_async(&data_file_key(catalog, data_file_id))
            .await?
        else {
            return Ok(false);
        };
        let row = DataFileRow::decode(&value)?;
        if row.validity.end_order.is_none() {
            return Err(CatalogError::InvalidMutation(format!(
                "data file {} is not expired",
                data_file_id.0
            )));
        }
        let trx = self.create_transaction()?;
        if let Some((key, end_order)) = crate::file_history::reclaimed_history_entry(catalog, &row)
        {
            stage_rows_removed(self, &trx, catalog, row.table_id, &key, end_order)?;
        }
        trx.clear(&self.namespaced_key(&data_file_key(catalog, data_file_id)));
        trx.clear(&self.namespaced_key(&data_file_begin_key(
            catalog,
            row.table_id,
            row.validity.begin_order,
            data_file_id,
        )));
        if let Some(end_order) = row.validity.end_order {
            trx.clear(&self.namespaced_key(&data_file_end_key(
                catalog,
                row.table_id,
                end_order,
                data_file_id,
            )));
        }
        trx.clear(&self.namespaced_key(&current_data_file_key(
            catalog,
            row.table_id,
            data_file_id,
        )));
        self.clear_prefix_in_transaction(&trx, &file_partition_value_prefix(catalog, data_file_id));
        self.clear_prefix_in_transaction(&trx, &file_column_stats_prefix(catalog, data_file_id));
        stage_maintenance_version(self, &trx)?;
        trx.commit().await.map_err(map_fdb_commit_error)?;
        crate::immutable_file_metadata::remove_immutable_data_file_metadata(
            self,
            catalog,
            data_file_id,
        );
        remove_cached_file_partition_values(self, catalog, data_file_id);
        remove_cached_file_column_stats_for_data_file(self, catalog, data_file_id);
        Ok(true)
    }

    pub async fn register_file_cleanup_metadata_async(
        &self,
        catalog: CatalogId,
        partition: FilePartitionValueRow,
        stats: FileColumnStatsRow,
    ) -> CatalogResult<()> {
        validate_cleanup_metadata_pair(&partition, &stats)?;
        let mut last_retry_error = None;
        for _ in 0..=MAX_FDB_READ_RETRIES {
            match self
                .try_register_file_cleanup_metadata_async(catalog, &partition, &stats)
                .await
            {
                Ok(()) => return Ok(()),
                Err(error) if is_retryable_async_catalog_error(&error) => {
                    last_retry_error = Some(error);
                }
                Err(error) => return Err(error),
            }
        }
        Err(last_retry_error.unwrap_or_else(|| {
            CatalogError::InvalidMutation(
                "foundationdb async cleanup-metadata retry loop did not run".to_owned(),
            )
        }))
    }

    async fn try_register_file_cleanup_metadata_async(
        &self,
        catalog: CatalogId,
        partition: &FilePartitionValueRow,
        stats: &FileColumnStatsRow,
    ) -> CatalogResult<()> {
        let Some(value) = self
            .get_async(&data_file_key(catalog, partition.data_file_id))
            .await?
        else {
            return Err(CatalogError::NotFound("data file"));
        };
        let data_file = DataFileRow::decode(&value)?;
        if data_file.table_id != partition.table_id {
            return Err(CatalogError::InvalidMutation(format!(
                "metadata table {} does not match data file table {}",
                partition.table_id.0, data_file.table_id.0
            )));
        }

        let trx = self.create_transaction()?;
        trx.set(
            &self.namespaced_key(&file_partition_value_key(
                catalog,
                partition.data_file_id,
                partition.partition_key_index,
            )),
            &partition.encode(),
        );
        trx.set(
            &self.namespaced_key(&file_column_stats_key(
                catalog,
                stats.data_file_id,
                stats.column_id,
            )),
            &stats.encode(),
        );
        stage_maintenance_version(self, &trx)?;
        trx.commit().await.map_err(map_fdb_commit_error)?;
        remove_cached_file_partition_values(self, catalog, partition.data_file_id);
        remove_cached_file_column_stats_rows(self, catalog, std::slice::from_ref(stats));
        Ok(())
    }

    pub async fn file_cleanup_metadata_counts_async(
        &self,
        catalog: CatalogId,
        data_file_id: DataFileId,
        partition_key_index: PartitionKeyIndex,
        column_id: ColumnId,
    ) -> CatalogResult<AsyncFileCleanupMetadataCounts> {
        let partition_value_key =
            file_partition_value_key(catalog, data_file_id, partition_key_index);
        let column_stats_key = file_column_stats_key(catalog, data_file_id, column_id);
        let (partition_values, column_stats) = futures::try_join!(
            self.get_async(&partition_value_key),
            self.get_async(&column_stats_key),
        )?;
        Ok(AsyncFileCleanupMetadataCounts {
            partition_values: usize::from(partition_values.is_some()),
            column_stats: usize::from(column_stats.is_some()),
        })
    }
}

fn validate_cleanup_metadata_pair(
    partition: &FilePartitionValueRow,
    stats: &FileColumnStatsRow,
) -> CatalogResult<()> {
    if partition.data_file_id != stats.data_file_id {
        return Err(CatalogError::InvalidMutation(
            "partition and stats metadata must target the same data file".to_owned(),
        ));
    }
    if partition.table_id != stats.table_id {
        return Err(CatalogError::InvalidMutation(
            "partition and stats metadata must target the same table".to_owned(),
        ));
    }
    Ok(())
}

fn file_column_stats_prefix(catalog: CatalogId, data_file_id: DataFileId) -> Vec<u8> {
    let mut prefix = family_prefix(catalog, KeyFamily::FileColumnStats);
    prefix.extend_from_slice(&data_file_id.0.to_be_bytes());
    prefix.push(b'/');
    prefix
}
