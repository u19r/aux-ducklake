use std::collections::{BTreeMap, BTreeSet};

use foundationdb::options::MutationType;

use crate::{
    CatalogError, CatalogOrderId, CatalogResult, DataFileChangeKind, DataFileId, DataFileRow,
    DeleteFileId, DeleteFileRow, FdbOrderedCatalogKv, FileColumnStatsRow, FilePartitionValueRow,
    InlineFileDeletionRow, RangeDirection, SnapshotRow, TableId,
    conflict_watermarks::stage_fdb_max_file_id_watermark,
    fdb_versionstamp::{
        data_file_begin_key_order_offset, data_file_end_key_order_offset,
        delete_file_timeline_key_order_offset, incomplete_order,
        order_delete_file_change_key_order_offset, snapshot_data_file_change_key_order_offset,
        snapshot_key_order_offset, snapshot_operation_key_order_offset,
        snapshot_timestamp_key_order_offset, table_data_file_change_key_order_offset,
        table_delete_file_change_key_order_offset, versionstamped_value,
    },
    file_history::{last_removal_key, reclaimed_history_value},
    inline_data::InlineFileDeletionEntry,
    keys::{
        current_data_file_key, current_delete_file_key, data_file_begin_key, data_file_end_key,
        data_file_key, delete_file_end_key, delete_file_key, delete_file_timeline_key,
        delete_file_timeline_prefix, file_column_stats_key, file_partition_value_key,
        inline_file_deletion_file_prefix, maintenance_version_key, order_delete_file_change_key,
        prefix_end, scheduled_delete_file_cleanup_key, snapshot_data_file_change_key, snapshot_key,
        snapshot_timestamp_key, table_data_file_change_key, table_delete_file_change_key,
        table_file_stats_version_key, table_version_key,
    },
    kv::{CatalogReadRange, OrderedCatalogKv},
    maintenance::encode_scheduled_delete_cleanup_value,
    rows::current_timestamp_micros,
    snapshot_operations::{SnapshotOperationKind, snapshot_operation_key},
    store::stage_fdb_snapshot_indexes,
};

pub(crate) fn stage_snapshot(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    snapshot: &SnapshotRow,
) -> CatalogResult<()> {
    trx.atomic_op(
        &kv.versionstamped_key(
            &snapshot_key(catalog, snapshot.order),
            snapshot_key_order_offset(catalog),
        )?,
        &snapshot.encode(),
        MutationType::SetVersionstampedKey,
    );
    trx.atomic_op(
        &kv.versionstamped_key(
            &snapshot_timestamp_key(catalog, snapshot.created_at_micros, snapshot.order),
            snapshot_timestamp_key_order_offset(catalog, snapshot.created_at_micros),
        )?,
        &snapshot.encode(),
        MutationType::SetVersionstampedKey,
    );
    stage_fdb_snapshot_indexes(kv, trx, catalog, snapshot)?;
    Ok(())
}

pub(crate) fn stage_snapshot_operation(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    order: CatalogOrderId,
    kind: SnapshotOperationKind,
    table_id: TableId,
) -> CatalogResult<()> {
    if order == incomplete_order() {
        trx.atomic_op(
            &kv.versionstamped_key(
                &snapshot_operation_key(catalog, order, kind, table_id),
                snapshot_operation_key_order_offset(catalog),
            )?,
            &[],
            MutationType::SetVersionstampedKey,
        );
        return Ok(());
    }
    trx.set(
        &kv.namespaced_key(&snapshot_operation_key(catalog, order, kind, table_id)),
        &[],
    );
    Ok(())
}

pub(crate) fn stage_data_file(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    row: &DataFileRow,
) -> CatalogResult<()> {
    stage_data_file_without_watermark(kv, trx, catalog, row)?;
    stage_fdb_max_file_id_watermark(kv, trx, catalog, row.data_file_id.0);
    Ok(())
}

pub(crate) fn stage_data_file_without_watermark(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    row: &DataFileRow,
) -> CatalogResult<()> {
    if row.published_order.is_some() {
        stage_republished_data_file(kv, trx, catalog, row)?;
        return stage_data_file_change(kv, trx, catalog, row.table_id, row.data_file_id);
    }
    trx.atomic_op(
        &kv.namespaced_key(&current_data_file_key(
            catalog,
            row.table_id,
            row.data_file_id,
        )),
        &versionstamped_value(&row.encode(), DataFileRow::BEGIN_ORDER_BYTES_OFFSET)?,
        MutationType::SetVersionstampedValue,
    );
    trx.atomic_op(
        &kv.namespaced_key(&data_file_key(catalog, row.data_file_id)),
        &versionstamped_value(&row.encode(), DataFileRow::BEGIN_ORDER_BYTES_OFFSET)?,
        MutationType::SetVersionstampedValue,
    );
    trx.atomic_op(
        &kv.versionstamped_key(
            &data_file_begin_key(
                catalog,
                row.table_id,
                row.validity.begin_order,
                row.data_file_id,
            ),
            data_file_begin_key_order_offset(catalog, row.table_id),
        )?,
        &row.encode(),
        MutationType::SetVersionstampedKey,
    );
    stage_data_file_change(kv, trx, catalog, row.table_id, row.data_file_id)
}

/// Stages a file that stores rows of earlier snapshots.
fn stage_republished_data_file(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    row: &DataFileRow,
) -> CatalogResult<()> {
    if row.validity.begin_order == incomplete_order()
        || row.published_order != Some(incomplete_order())
    {
        return Err(CatalogError::InvalidMutation(format!(
            "data file {} must begin at an earlier snapshot than the commit that publishes it",
            row.data_file_id.0
        )));
    }
    let order_offset = if row.max_partial_order == row.published_order {
        row.max_partial_order_bytes_offset()
    } else {
        row.published_order_bytes_offset()
    };
    let value = versionstamped_value(&row.encode(), order_offset)?;
    for key in [
        current_data_file_key(catalog, row.table_id, row.data_file_id),
        data_file_key(catalog, row.data_file_id),
        data_file_begin_key(
            catalog,
            row.table_id,
            row.validity.begin_order,
            row.data_file_id,
        ),
    ] {
        trx.atomic_op(
            &kv.namespaced_key(&key),
            &value,
            MutationType::SetVersionstampedValue,
        );
    }
    Ok(())
}

pub(crate) fn stage_delete_file_without_watermark(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    data_file: &DataFileRow,
    row: &DeleteFileRow,
    current: Option<&CurrentDeleteFile>,
) -> CatalogResult<()> {
    let mut row = row.clone();
    if let Some(current) = current {
        row.validity.begin_order =
            stage_close_current_delete_file(kv, trx, catalog, data_file.table_id, current, &row)?;
        if row.max_partial_order.is_none() {
            row.max_partial_order = Some(incomplete_order());
        }
    }
    let delete_file_begin_order = row.validity.begin_order;
    if delete_file_begin_order == incomplete_order()
        && row.max_partial_order == Some(incomplete_order())
    {
        return Err(CatalogError::InvalidMutation(
            "delete file begin and max partial orders cannot both reference the current commit"
                .to_owned(),
        ));
    }
    // Reads of earlier snapshots find the deletes that a file of earlier rows
    // came with by the first of them.
    let timeline_order = if data_file.published_order == Some(incomplete_order()) {
        delete_file_begin_order
    } else {
        incomplete_order()
    };
    let timeline_key = delete_file_timeline_key(
        catalog,
        row.data_file_id,
        timeline_order,
        row.delete_file_id,
    );
    for key in [
        current_delete_file_key(catalog, row.data_file_id),
        delete_file_key(catalog, row.delete_file_id),
    ] {
        set_delete_file(kv, trx, &key, &row)?;
    }
    if timeline_order == incomplete_order() {
        // One commit stamps a key or a value; readers take the order from the
        // key.
        trx.atomic_op(
            &kv.versionstamped_key(
                &timeline_key,
                delete_file_timeline_key_order_offset(catalog, row.data_file_id),
            )?,
            &row.encode(),
            MutationType::SetVersionstampedKey,
        );
    } else {
        set_delete_file(kv, trx, &timeline_key, &row)?;
    }
    stage_table_delete_file_change(
        kv,
        trx,
        catalog,
        data_file.table_id,
        incomplete_order(),
        row.delete_file_id,
    )?;
    Ok(())
}

/// Stores the row with the order of this commit where the row refers to it.
fn set_delete_file(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    key: &[u8],
    row: &DeleteFileRow,
) -> CatalogResult<()> {
    let key = kv.namespaced_key(key);
    let order_offset = if row.validity.begin_order == incomplete_order() {
        DeleteFileRow::BEGIN_ORDER_BYTES_OFFSET
    } else if row.max_partial_order == Some(incomplete_order()) {
        row.max_partial_order_bytes_offset()
    } else {
        trx.set(&key, &row.encode());
        return Ok(());
    };
    trx.atomic_op(
        &key,
        &versionstamped_value(&row.encode(), order_offset)?,
        MutationType::SetVersionstampedValue,
    );
    Ok(())
}

fn stage_table_delete_file_change(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    table_id: TableId,
    order: crate::CatalogOrderId,
    delete_file_id: DeleteFileId,
) -> CatalogResult<()> {
    if order == incomplete_order() {
        trx.atomic_op(
            &kv.versionstamped_key(
                &table_delete_file_change_key(catalog, table_id, order, delete_file_id),
                table_delete_file_change_key_order_offset(catalog, table_id),
            )?,
            &[],
            MutationType::SetVersionstampedKey,
        );
        trx.atomic_op(
            &kv.versionstamped_key(
                &order_delete_file_change_key(catalog, order, table_id, delete_file_id),
                order_delete_file_change_key_order_offset(catalog),
            )?,
            &[],
            MutationType::SetVersionstampedKey,
        );
        return Ok(());
    }
    trx.set(
        &kv.namespaced_key(&table_delete_file_change_key(
            catalog,
            table_id,
            order,
            delete_file_id,
        )),
        &[],
    );
    trx.set(
        &kv.namespaced_key(&order_delete_file_change_key(
            catalog,
            order,
            table_id,
            delete_file_id,
        )),
        &[],
    );
    Ok(())
}

pub(crate) fn stage_file_partition_value(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    row: &FilePartitionValueRow,
) {
    trx.set(
        &kv.namespaced_key(&file_partition_value_key(
            catalog,
            row.data_file_id,
            row.partition_key_index,
        )),
        &row.encode(),
    );
}

pub(crate) fn stage_file_column_stats(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    row: &FileColumnStatsRow,
) {
    trx.set(
        &kv.namespaced_key(&file_column_stats_key(
            catalog,
            row.data_file_id,
            row.column_id,
        )),
        &row.encode(),
    );
}

/// Records that a cleanup removed rows of the table that ended by `end_order`.
/// `newest_end_key` holds the newest such end.
pub(crate) fn stage_rows_removed(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    table_id: TableId,
    newest_end_key: &[u8],
    end_order: crate::CatalogOrderId,
) -> CatalogResult<()> {
    trx.atomic_op(
        &kv.namespaced_key(newest_end_key),
        &reclaimed_history_value(end_order),
        MutationType::ByteMax,
    );
    trx.atomic_op(
        &kv.namespaced_key(&last_removal_key(catalog, table_id)),
        &versionstamped_value(&incomplete_order().as_bytes(), 0)?,
        MutationType::SetVersionstampedValue,
    );
    Ok(())
}

/// Every transaction that changes the catalog without a new snapshot must stage
/// this, or other readers keep what they read before.
pub(crate) fn stage_maintenance_version(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
) -> CatalogResult<()> {
    trx.atomic_op(
        &kv.namespaced_key(&maintenance_version_key()),
        &versionstamped_value(&incomplete_order().as_bytes(), 0)?,
        MutationType::SetVersionstampedValue,
    );
    Ok(())
}

pub(crate) fn stage_table_file_stats_version(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    table_id: TableId,
) -> CatalogResult<()> {
    trx.atomic_op(
        &kv.namespaced_key(&table_file_stats_version_key(catalog, table_id)),
        &versionstamped_value(&incomplete_order().as_bytes(), 0)?,
        MutationType::SetVersionstampedValue,
    );
    Ok(())
}

pub(crate) fn stage_inline_file_deletions(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    rows: &[InlineFileDeletionRow],
) -> CatalogResult<()> {
    for entry in InlineFileDeletionEntry::from_rows(rows) {
        trx.atomic_op(
            &kv.versionstamped_key(
                &entry.key(catalog),
                inline_file_deletion_key_order_offset(catalog, entry.table_id, entry.data_file_id),
            )?,
            &entry.encode(),
            MutationType::SetVersionstampedKey,
        );
    }
    Ok(())
}

/// Tells readers that the commit changes the definition or rows of a table.
pub(crate) fn stage_table_version(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    table_id: TableId,
) -> CatalogResult<()> {
    trx.atomic_op(
        &kv.namespaced_key(&table_version_key(catalog, table_id)),
        &versionstamped_value(&[0; CatalogOrderId::FDB_VERSIONSTAMP_LEN], 0)?,
        MutationType::SetVersionstampedValue,
    );
    Ok(())
}

pub(crate) fn stage_expired_data_file(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    row: &DataFileRow,
) -> CatalogResult<()> {
    let end_order = row.validity.end_order.unwrap_or_else(incomplete_order);
    trx.clear(&kv.namespaced_key(&current_data_file_key(
        catalog,
        row.table_id,
        row.data_file_id,
    )));
    trx.atomic_op(
        &kv.namespaced_key(&data_file_key(catalog, row.data_file_id)),
        &versionstamped_value(&row.encode(), DataFileRow::END_ORDER_BYTES_OFFSET)?,
        MutationType::SetVersionstampedValue,
    );
    trx.atomic_op(
        &kv.namespaced_key(&data_file_begin_key(
            catalog,
            row.table_id,
            row.validity.begin_order,
            row.data_file_id,
        )),
        &versionstamped_value(&row.encode(), DataFileRow::END_ORDER_BYTES_OFFSET)?,
        MutationType::SetVersionstampedValue,
    );
    trx.atomic_op(
        &kv.versionstamped_key(
            &data_file_end_key(catalog, row.table_id, end_order, row.data_file_id),
            data_file_end_key_order_offset(catalog, row.table_id, row.data_file_id),
        )?,
        &row.data_file_id.0.to_be_bytes(),
        MutationType::SetVersionstampedKey,
    );
    stage_removed_data_file_change(kv, trx, catalog, row.table_id, row.data_file_id, end_order)
}

pub(crate) fn stage_expired_delete_file(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    table_id: TableId,
    expired: &CurrentDeleteFile,
) -> CatalogResult<()> {
    let CurrentDeleteFile { row, timeline_key } = expired;
    let end_order = row.validity.end_order.unwrap_or_else(incomplete_order);
    trx.clear(&kv.namespaced_key(&current_delete_file_key(catalog, row.data_file_id)));
    trx.atomic_op(
        &kv.namespaced_key(&delete_file_key(catalog, row.delete_file_id)),
        &versionstamped_value(&row.encode(), DeleteFileRow::END_ORDER_BYTES_OFFSET)?,
        MutationType::SetVersionstampedValue,
    );
    if let Some(key) = timeline_key {
        trx.atomic_op(
            &kv.namespaced_key(key),
            &versionstamped_value(&row.encode(), DeleteFileRow::END_ORDER_BYTES_OFFSET)?,
            MutationType::SetVersionstampedValue,
        );
    }
    trx.atomic_op(
        &kv.versionstamped_key(
            &delete_file_end_key(catalog, table_id, end_order, row.delete_file_id),
            delete_file_end_key_order_offset(catalog, table_id),
        )?,
        &row.delete_file_id.0.to_be_bytes(),
        MutationType::SetVersionstampedKey,
    );
    Ok(())
}

fn stage_data_file_change(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    table_id: TableId,
    data_file_id: DataFileId,
) -> CatalogResult<()> {
    let order = incomplete_order();
    trx.atomic_op(
        &kv.versionstamped_key(
            &table_data_file_change_key(
                catalog,
                table_id,
                order,
                DataFileChangeKind::Added,
                data_file_id,
            ),
            table_data_file_change_key_order_offset(catalog, table_id),
        )?,
        &[],
        MutationType::SetVersionstampedKey,
    );
    trx.atomic_op(
        &kv.versionstamped_key(
            &snapshot_data_file_change_key(
                catalog,
                table_id,
                order,
                DataFileChangeKind::Added,
                data_file_id,
            ),
            snapshot_data_file_change_key_order_offset(catalog),
        )?,
        &[],
        MutationType::SetVersionstampedKey,
    );
    Ok(())
}

fn stage_removed_data_file_change(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    table_id: TableId,
    data_file_id: DataFileId,
    order: CatalogOrderId,
) -> CatalogResult<()> {
    trx.atomic_op(
        &kv.versionstamped_key(
            &table_data_file_change_key(
                catalog,
                table_id,
                order,
                DataFileChangeKind::Removed,
                data_file_id,
            ),
            table_data_file_change_key_order_offset(catalog, table_id),
        )?,
        &[],
        MutationType::SetVersionstampedKey,
    );
    trx.atomic_op(
        &kv.versionstamped_key(
            &snapshot_data_file_change_key(
                catalog,
                table_id,
                order,
                DataFileChangeKind::Removed,
                data_file_id,
            ),
            snapshot_data_file_change_key_order_offset(catalog),
        )?,
        &[],
        MutationType::SetVersionstampedKey,
    );
    Ok(())
}

fn stage_close_current_delete_file(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: crate::CatalogId,
    table_id: TableId,
    current: &CurrentDeleteFile,
    next_delete_file: &DeleteFileRow,
) -> CatalogResult<crate::CatalogOrderId> {
    let mut row = current.row.clone();
    if row.delete_file_id == next_delete_file.delete_file_id {
        return Err(CatalogError::InvalidMutation(format!(
            "delete file {} is already current",
            row.delete_file_id.0
        )));
    }
    let inherited_begin_order = row.validity.begin_order;
    row.validity.end_order = Some(incomplete_order());
    trx.atomic_op(
        &kv.namespaced_key(&delete_file_key(catalog, row.delete_file_id)),
        &versionstamped_value(&row.encode(), DeleteFileRow::END_ORDER_BYTES_OFFSET)?,
        MutationType::SetVersionstampedValue,
    );
    if let Some(key) = &current.timeline_key {
        trx.atomic_op(
            &kv.namespaced_key(key),
            &versionstamped_value(&row.encode(), DeleteFileRow::END_ORDER_BYTES_OFFSET)?,
            MutationType::SetVersionstampedValue,
        );
    }
    trx.atomic_op(
        &kv.versionstamped_key(
            &delete_file_end_key(catalog, table_id, incomplete_order(), row.delete_file_id),
            delete_file_end_key_order_offset(catalog, table_id),
        )?,
        &row.delete_file_id.0.to_be_bytes(),
        MutationType::SetVersionstampedKey,
    );
    kv.stage_transaction_value(
        trx,
        &scheduled_delete_file_cleanup_key(catalog, row.delete_file_id),
        &encode_scheduled_delete_cleanup_value(table_id, current_timestamp_micros()),
    )?;
    Ok(inherited_begin_order)
}

fn delete_file_end_key_order_offset(catalog: crate::CatalogId, table_id: TableId) -> usize {
    delete_file_end_key(catalog, table_id, incomplete_order(), DeleteFileId(0))
        .len()
        .saturating_sub(crate::CatalogOrderId::LEN + 1 + 8)
}

fn inline_file_deletion_key_order_offset(
    catalog: crate::CatalogId,
    table_id: TableId,
    data_file_id: DataFileId,
) -> usize {
    inline_file_deletion_file_prefix(catalog, table_id, data_file_id).len()
}

/// A current delete file, and its key in the timeline of its data file.
pub(crate) struct CurrentDeleteFile {
    pub(crate) row: DeleteFileRow,
    timeline_key: Option<Vec<u8>>,
}

impl CurrentDeleteFile {
    /// Reads the current delete files of `data_file_ids` in the transaction,
    /// so that those which this commit already changed are found changed.
    pub(crate) fn fetch(
        kv: &FdbOrderedCatalogKv,
        trx: &foundationdb::Transaction,
        catalog: crate::CatalogId,
        data_file_ids: &BTreeSet<DataFileId>,
    ) -> CatalogResult<BTreeMap<DataFileId, Self>> {
        let keys = data_file_ids
            .iter()
            .map(|id| current_delete_file_key(catalog, *id))
            .collect::<Vec<_>>();
        let rows = kv
            .fetch_transaction_values(trx, &keys)?
            .into_iter()
            .flatten()
            .map(|value| DeleteFileRow::decode(&value))
            .collect::<CatalogResult<Vec<_>>>()?;
        Ok(Self::with_timeline_keys(kv, catalog, rows)?
            .into_iter()
            .map(|file| (file.row.data_file_id, file))
            .collect())
    }

    pub(crate) fn with_timeline_keys(
        kv: &impl OrderedCatalogKv,
        catalog: crate::CatalogId,
        rows: Vec<DeleteFileRow>,
    ) -> CatalogResult<Vec<Self>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let ranges = rows
            .iter()
            .map(|row| {
                let start = delete_file_timeline_prefix(catalog, row.data_file_id);
                CatalogReadRange {
                    end: prefix_end(&start),
                    start,
                    direction: RangeDirection::Forward,
                    limit: usize::MAX,
                }
            })
            .collect::<Vec<_>>();
        rows.into_iter()
            .zip(kv.read_set(&[], &ranges)?.ranges)
            .map(|(row, timeline)| {
                let mut timeline_key = None;
                for item in timeline {
                    let id = DeleteFileRow::decode(&item.value)?.delete_file_id;
                    if id == row.delete_file_id {
                        timeline_key = Some(item.key);
                        break;
                    }
                }
                Ok(Self { row, timeline_key })
            })
            .collect()
    }
}
