//! Removes inline rows that flushes moved to files once no snapshot needs them.

use crate::{
    CatalogId, CatalogOrderId, CatalogResult, FdbOrderedCatalogKv, OrderedCatalogKv,
    RangeDirection, SnapshotRow,
    fdb_data_mutation_staging::{stage_maintenance_version, stage_rows_removed},
    fdb_runtime::map_fdb_commit_error,
    file_history::{reclaimed_history_key, removed_rows_key},
    inline_data::{
        decode_inline_flush_watermark, decode_inline_table_item, inline_table_payload_prefix,
        inline_table_prefix,
    },
    keys::{
        InlineFlushWatermarkKey, KeyFamily, family_prefix, inline_row_deletion_prefix,
        inline_row_deletion_scan_end, prefix_end,
    },
    store::load_snapshots,
};

const FLUSHES_PER_TRANSACTION: usize = 500;

impl FdbOrderedCatalogKv {
    /// Removes the flushed inline rows that no snapshot reads any more. Returns
    /// the number of flushes whose rows are gone.
    pub(crate) fn remove_unreachable_inline_rows(
        &self,
        catalog: CatalogId,
    ) -> CatalogResult<usize> {
        let read_ahead = self.read_ahead(&[
            family_prefix(catalog, KeyFamily::InlineFlushWatermark),
            crate::keys::snapshot_timestamp_prefix(catalog),
        ])?;
        let reads = read_ahead.as_ref().unwrap_or(self);
        let flushes = reads.list_inline_flushes(catalog)?;
        if flushes.is_empty() {
            return Ok(0);
        }
        let snapshots = load_snapshots(reads, catalog)?;
        let oldest_orders = reads.oldest_inline_orders(catalog, &flushes)?;
        let unreachable = flushes
            .into_iter()
            .zip(oldest_orders)
            .filter(|(flush, oldest)| {
                !oldest.is_some_and(|oldest| is_reachable(&snapshots, oldest, flush.end_order))
            })
            .map(|(flush, _)| flush)
            .collect::<Vec<_>>();
        for flushes in unreachable.chunks(FLUSHES_PER_TRANSACTION) {
            let trx = self.create_transaction()?;
            for flush in flushes {
                self.stage_remove_flushed_rows(&trx, catalog, *flush)?;
            }
            stage_maintenance_version(self, &trx)?;
            crate::fdb_runtime::record_transaction_usage(&trx);
            crate::fdb_runtime::wait_for_fdb("wait.fdb.commit", trx.commit())
                .map_err(map_fdb_commit_error)?;
        }
        Ok(unreachable.len())
    }

    fn list_inline_flushes(
        &self,
        catalog: CatalogId,
    ) -> CatalogResult<Vec<InlineFlushWatermarkKey>> {
        let prefix = family_prefix(catalog, KeyFamily::InlineFlushWatermark);
        let mut flushes = Vec::new();
        for item in self.scan_prefix(&prefix, RangeDirection::Forward, usize::MAX)? {
            if let Some((table_id, end_order, schema_id, max_begin_order)) =
                decode_inline_flush_watermark(&prefix, &item.key, CatalogOrderId::uuid_v7(0))?
            {
                flushes.push(InlineFlushWatermarkKey {
                    table_id,
                    end_order,
                    schema_id,
                    max_begin_order,
                });
            }
        }
        Ok(flushes)
    }

    /// The oldest commit whose rows are still stored in each flush's table.
    fn oldest_inline_orders(
        &self,
        catalog: CatalogId,
        flushes: &[InlineFlushWatermarkKey],
    ) -> CatalogResult<Vec<Option<CatalogOrderId>>> {
        let ranges = flushes
            .iter()
            .map(|flush| crate::kv::CatalogReadRange {
                limit: 1,
                ..crate::kv::CatalogReadRange::of_prefix(&inline_table_prefix(
                    catalog,
                    flush.table_id,
                    flush.schema_id,
                ))
            })
            .collect::<Vec<_>>();
        self.read_set(&[], &ranges)?
            .ranges
            .iter()
            .map(|items| {
                items
                    .first()
                    .map(|item| {
                        decode_inline_table_item(catalog, &item.key, &item.value)
                            .map(|chunk| chunk.validity.begin_order)
                    })
                    .transpose()
            })
            .collect()
    }

    /// The table keeps the order of its last removed flush. Transactions that
    /// began before it, or that read an expired snapshot, then fail instead of
    /// missing the rows.
    fn stage_remove_flushed_rows(
        &self,
        trx: &foundationdb::Transaction,
        catalog: CatalogId,
        flush: InlineFlushWatermarkKey,
    ) -> CatalogResult<()> {
        let InlineFlushWatermarkKey {
            table_id,
            end_order,
            schema_id,
            max_begin_order,
        } = flush;
        for key in [
            reclaimed_history_key(catalog, table_id),
            removed_rows_key(catalog, table_id),
        ] {
            stage_rows_removed(self, trx, catalog, table_id, &key, end_order)?;
        }
        trx.clear_range(
            &self.namespaced_key(&inline_table_prefix(catalog, table_id, schema_id)),
            &self.namespaced_key(&prefix_end(&inline_table_payload_prefix(
                catalog,
                table_id,
                schema_id,
                max_begin_order,
            ))),
        );
        trx.clear_range(
            &self.namespaced_key(&inline_row_deletion_prefix(catalog, table_id, schema_id)),
            &self.namespaced_key(&inline_row_deletion_scan_end(
                catalog,
                table_id,
                schema_id,
                max_begin_order,
            )),
        );
        trx.clear(&self.namespaced_key(&flush.encode(catalog)));
        Ok(())
    }
}

fn is_reachable(
    snapshots: &[SnapshotRow],
    begin_order: CatalogOrderId,
    end_order: CatalogOrderId,
) -> bool {
    snapshots
        .iter()
        .any(|snapshot| (begin_order..end_order).contains(&snapshot.order))
}
