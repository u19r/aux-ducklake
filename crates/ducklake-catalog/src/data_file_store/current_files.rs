use crate::{
    AttachedDataFile, CatalogId, CatalogResult, DataFileRow, OrderedCatalogKv, RangeDirection,
    TableId,
    data_file_store::*,
    file_history::FileHistory,
    ids::CatalogOrderId,
    keys::{
        KeyFamily, current_data_file_prefix, current_delete_file_key, data_file_begin_prefix,
        data_file_begin_scan_end, family_prefix,
    },
    store::latest_snapshot,
};
pub fn list_current_data_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
) -> CatalogResult<Vec<DataFileRow>> {
    let started = RuntimeMetricStage::start();
    let rows = scan_current_data_files(kv, catalog, table_id)?;
    record_runtime_method_stage("method.data_file_store.list_current_data_files", started);
    Ok(rows)
}

pub(crate) fn scan_current_data_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
) -> CatalogResult<Vec<DataFileRow>> {
    let mut rows = Vec::new();
    for item in kv.scan_prefix(
        &current_data_file_prefix(catalog, table_id),
        RangeDirection::Forward,
        usize::MAX,
    )? {
        let row = DataFileRow::decode(&item.value)?;
        if row.validity.end_order.is_none() {
            rows.push(row);
        }
    }
    Ok(rows)
}

pub(crate) fn list_all_current_data_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<DataFileRow>> {
    let started = RuntimeMetricStage::start();
    let mut rows = Vec::new();
    for item in kv.scan_prefix(
        &family_prefix(catalog, KeyFamily::CurrentDataFile),
        RangeDirection::Forward,
        usize::MAX,
    )? {
        let row = DataFileRow::decode(&item.value)?;
        if row.validity.end_order.is_none() {
            rows.push(row);
        }
    }
    rows.sort_by_key(|row| (row.table_id.0, row.data_file_id.0));
    record_runtime_method_stage(
        "method.data_file_store.list_all_current_data_files",
        started,
    );
    Ok(rows)
}

pub fn list_data_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<DataFileRow>> {
    let mut rows = kv
        .scan_prefix(
            &crate::keys::family_prefix(catalog, crate::keys::KeyFamily::DataFile),
            RangeDirection::Forward,
            usize::MAX,
        )?
        .into_iter()
        .map(|item| DataFileRow::decode(&item.value))
        .collect::<CatalogResult<Vec<_>>>()?;
    rows.sort_by_key(|row| row.data_file_id.0);
    Ok(rows)
}

/// Every stored delete file, also those that a later one replaced.
pub(crate) fn list_delete_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<crate::DeleteFileRow>> {
    let mut rows = kv
        .scan_prefix(
            &family_prefix(catalog, KeyFamily::DeleteFile),
            RangeDirection::Forward,
            usize::MAX,
        )?
        .iter()
        .map(|item| crate::DeleteFileRow::decode(&item.value))
        .collect::<CatalogResult<Vec<_>>>()?;
    rows.sort_by_key(|row| row.delete_file_id.0);
    Ok(rows)
}

pub fn list_current_data_files_with_deletes(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
) -> CatalogResult<Vec<AttachedDataFile>> {
    attach_current_delete_files(kv, catalog, list_current_data_files(kv, catalog, table_id)?)
}

pub(crate) fn attach_current_delete_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    data_files: Vec<DataFileRow>,
) -> CatalogResult<Vec<AttachedDataFile>> {
    let started = RuntimeMetricStage::start();
    if data_files.is_empty() {
        record_runtime_method_stage(
            "method.data_file_store.attach_current_delete_files",
            started,
        );
        return Ok(Vec::new());
    }
    if let Some(latest) = latest_snapshot(kv, catalog)?
        && !delete_file_changes_exist_for_files_at(kv, catalog, &data_files, latest.order)?
    {
        record_runtime_method_stage(
            "method.data_file_store.attach_current_delete_files",
            started,
        );
        return Ok(attach_data_files_without_deletes(data_files));
    }
    let keys = data_files
        .iter()
        .map(|file| current_delete_file_key(catalog, file.data_file_id))
        .collect::<Vec<_>>();
    let delete_pointers = kv.batch_get(&keys)?;
    let mut attached = Vec::with_capacity(data_files.len());
    for (data_file, pointer) in data_files.into_iter().zip(delete_pointers) {
        let delete_file = pointer
            .map(|value| DeleteFileRow::decode(&value))
            .transpose()?
            .and_then(|row| row.validity.end_order.is_none().then_some(row));
        attached.push(AttachedDataFile::new(data_file, delete_file));
    }
    record_runtime_method_stage(
        "method.data_file_store.attach_current_delete_files",
        started,
    );
    Ok(attached)
}

pub(crate) fn attach_data_files_without_deletes(
    data_files: Vec<DataFileRow>,
) -> Vec<AttachedDataFile> {
    data_files
        .into_iter()
        .map(|data_file| AttachedDataFile::new(data_file, None))
        .collect()
}

pub fn list_data_files_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    snapshot_order: CatalogOrderId,
) -> CatalogResult<Vec<DataFileRow>> {
    let started = RuntimeMetricStage::start();
    let history = FileHistory::load(kv, catalog, snapshot_order)?;
    let mut rows = kv
        .scan_range(
            &data_file_begin_prefix(catalog, table_id),
            &data_file_begin_scan_end(catalog, table_id, snapshot_order),
            RangeDirection::Forward,
            usize::MAX,
        )?
        .iter()
        .map(|item| data_file_from_begin_index_item(catalog, &item.key, &item.value))
        .collect::<CatalogResult<Vec<_>>>()?;
    history.reject_reclaimed(kv, catalog, table_id, &rows)?;
    crate::file_history::reject_removed_rows(kv, catalog, table_id, snapshot_order)?;
    rows.retain(|row| history.is_visible_at(row, snapshot_order));
    record_runtime_method_stage("method.data_file_store.list_data_files_at", started);
    Ok(rows)
}
