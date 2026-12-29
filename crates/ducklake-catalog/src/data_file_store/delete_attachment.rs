use std::collections::BTreeSet;

use crate::{
    AttachedDataFile, CatalogId, CatalogResult, DataFileRow, OrderedCatalogKv, RangeDirection,
    TableId,
    data_file_store::*,
    ids::CatalogOrderId,
    keys::{
        decode_order_delete_file_change_table_id, order_delete_file_change_prefix,
        order_delete_file_change_scan_end,
    },
};
pub fn list_data_files_with_deletes_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    snapshot_order: CatalogOrderId,
) -> CatalogResult<Vec<AttachedDataFile>> {
    let started = RuntimeMetricStage::start();
    let rows = attach_delete_files_at(
        kv,
        catalog,
        list_data_files_at(kv, catalog, table_id, snapshot_order)?,
        snapshot_order,
    )?;
    record_runtime_method_stage(
        "method.data_file_store.list_data_files_with_deletes_at",
        started,
    );
    Ok(rows)
}

pub(crate) fn attach_delete_files_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    data_files: Vec<DataFileRow>,
    snapshot_order: CatalogOrderId,
) -> CatalogResult<Vec<AttachedDataFile>> {
    let started = RuntimeMetricStage::start();
    if !delete_file_changes_exist_for_files_at(kv, catalog, &data_files, snapshot_order)? {
        record_runtime_method_stage("method.data_file_store.attach_delete_files_at", started);
        return Ok(attach_data_files_without_deletes(data_files));
    }
    let mut attached = Vec::with_capacity(data_files.len());
    for data_file in data_files {
        let delete_file = load_delete_file_at(kv, catalog, data_file.data_file_id, snapshot_order)?;
        attached.push(AttachedDataFile::new(data_file, delete_file));
    }
    record_runtime_method_stage("method.data_file_store.attach_delete_files_at", started);
    Ok(attached)
}

/// A flush can publish a file whose deletes are older than their change keys.
pub(crate) fn materialized_partial_file_requires_delete_lookup(
    file: &DataFileRow,
    snapshot_order: CatalogOrderId,
) -> bool {
    file.max_partial_order.is_some() && file.validity.begin_order <= snapshot_order
}

pub(super) fn delete_file_changes_exist_for_files_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    data_files: &[DataFileRow],
    snapshot_order: CatalogOrderId,
) -> CatalogResult<bool> {
    if data_files
        .iter()
        .any(|file| materialized_partial_file_requires_delete_lookup(file, snapshot_order))
    {
        return Ok(true);
    }
    let mut table_ids = data_files
        .iter()
        .map(|row| row.table_id)
        .collect::<Vec<_>>();
    table_ids.sort_unstable();
    table_ids.dedup();
    for table_id in table_ids {
        if table_delete_file_changes_exist_at(kv, catalog, table_id, snapshot_order)? {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn table_delete_file_changes_exist_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    snapshot_order: CatalogOrderId,
) -> CatalogResult<bool> {
    Ok(delete_file_changed_tables_at(kv, catalog, snapshot_order)?.contains(&table_id))
}

pub(super) fn delete_file_changed_tables_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    snapshot_order: CatalogOrderId,
) -> CatalogResult<BTreeSet<TableId>> {
    let prefix = order_delete_file_change_prefix(catalog);
    let mut tables = BTreeSet::new();
    for item in kv.scan_range(
        &prefix,
        &order_delete_file_change_scan_end(catalog, snapshot_order),
        RangeDirection::Forward,
        usize::MAX,
    )? {
        tables.insert(decode_order_delete_file_change_table_id(
            &prefix, &item.key,
        )?);
    }
    Ok(tables)
}
