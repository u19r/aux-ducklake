use std::{collections::BTreeSet, fmt::Display};

use crate::{
    CatalogId, CatalogOrderId, CatalogOrderKind, CatalogResult, DataFileChangeKind, DataFileRow,
    DeleteFileRow, DeleteScanFile, DuckLakeSnapshotId, OrderedCatalogKv, RangeDirection, TableId,
    delete_change_feed::delete_files_of_inserting_commits,
    file_history::FileHistory,
    keys::{data_file_begin_prefix, data_file_begin_scan_end},
    list_data_file_changes, list_table_deletion_scan_files,
    runtime_snapshot_range::{ChangeFeedEndSnapshot, ChangeFeedStartSnapshot},
    runtime_snapshots::snapshot_by_public_sequence,
    snapshot_ids::{SnapshotIds, required_snapshot_id, snapshot_ids_at},
    snapshot_operations::rewrite_orders_between,
};

#[derive(Clone, Copy)]
pub(crate) struct ChangeFeedPayload {
    pub(crate) table_id: TableId,
    pub(crate) start_snapshot: ChangeFeedStartSnapshot,
    pub(crate) end_snapshot: ChangeFeedEndSnapshot,
}

pub(crate) fn data_file_changes_payload(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    payload: ChangeFeedPayload,
) -> CatalogResult<Vec<u8>> {
    let (start_order, end_order) = snapshot_orders(kv, catalog, payload)?;
    let table_id = payload.table_id;
    let files = insertion_files(kv, catalog, table_id, start_order, end_order)?;
    let rewrites = rewrite_orders_between(kv, catalog, table_id, start_order, end_order)?;
    let delete_files = delete_files_of_inserting_commits(
        kv,
        catalog,
        table_id,
        start_order,
        FileHistory::load(kv, catalog, end_order)?,
        &files,
    )?;
    let mut orders = rewrites.clone();
    for file in &files {
        orders.insert(file.validity.begin_order);
        orders.extend(file.max_partial_order);
    }
    let snapshot_ids = snapshot_ids_at(kv, catalog, &orders)?;
    let start_id = payload.start_snapshot.public_id().0;
    let end_id = payload.end_snapshot.public_id().0;
    let mut out = format!("change_count={}\n", files.len());
    for file in &files {
        let begin_order = file.validity.begin_order;
        let begin_id = required_snapshot_id(&snapshot_ids, begin_order)?;
        let mut filter_min = None;
        let mut filter_max = None;
        let mut excluded = Vec::new();
        if let Some(max_partial_order) = file.max_partial_order {
            filter_min = (begin_id < start_id).then_some(start_id);
            filter_max = (required_snapshot_id(&snapshot_ids, max_partial_order)? > end_id)
                .then_some(end_id);
            for order in rewrites.range(begin_order..=max_partial_order) {
                excluded.push(required_snapshot_id(&snapshot_ids, *order)?.to_string());
            }
        }
        out.push_str("change_file");
        push_field(&mut out, begin_id);
        push_data_file(&mut out, file);
        push_optional_field(&mut out, filter_min);
        push_optional_field(&mut out, filter_max);
        push_field(&mut out, excluded.join(","));
        push_delete_file(&mut out, delete_files.get(&file.data_file_id));
        out.push('\n');
    }
    Ok(out.into_bytes())
}

pub fn insertion_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    start_order: CatalogOrderId,
    end_order: CatalogOrderId,
) -> CatalogResult<Vec<DataFileRow>> {
    if end_order < start_order {
        return Err(crate::CatalogError::InvalidMutation(
            "change-feed end order cannot precede start order".to_owned(),
        ));
    }
    let mut rows = Vec::new();
    for item in kv.scan_range(
        &data_file_begin_prefix(catalog, table_id),
        &data_file_begin_scan_end(catalog, table_id, end_order),
        RangeDirection::Forward,
        usize::MAX,
    )? {
        let row = data_file_from_begin_index_item(catalog, table_id, &item.key, &item.value)?;
        if insertion_file_overlaps_window(&row, start_order, end_order) {
            rows.push(row);
        }
    }
    let history = FileHistory::load(kv, catalog, end_order)?;
    history.reject_reclaimed(kv, catalog, table_id, &rows)?;
    crate::file_history::reject_removed_rows(kv, catalog, table_id, end_order)?;
    crate::file_history::reject_rows_removed_since_pin(kv, catalog, table_id, start_order)?;
    let rewrites = rewrite_orders_between(kv, catalog, table_id, start_order, end_order)?;
    rows.retain(|row| {
        history.stores_rows(row)
            && (row.max_partial_order.is_some() || !rewrites.contains(&row.validity.begin_order))
    });
    rows.sort_by_key(|file| (file.validity.begin_order, file.data_file_id));
    Ok(rows)
}

fn data_file_from_begin_index_item(
    catalog: CatalogId,
    table_id: TableId,
    key: &[u8],
    value: &[u8],
) -> CatalogResult<DataFileRow> {
    let mut row = DataFileRow::decode(value)?;
    row.validity.begin_order =
        data_file_begin_order_from_key(catalog, table_id, key, row.validity.begin_order.kind())?;
    Ok(row)
}

fn data_file_begin_order_from_key(
    catalog: CatalogId,
    table_id: TableId,
    key: &[u8],
    kind: CatalogOrderKind,
) -> CatalogResult<CatalogOrderId> {
    let prefix = data_file_begin_prefix(catalog, table_id);
    let Some(tail) = key.strip_prefix(prefix.as_slice()) else {
        return Err(crate::CatalogError::InvalidKey(
            "data file begin key has wrong prefix".to_owned(),
        ));
    };
    let minimum_len = CatalogOrderId::LEN + 1 + 8;
    if tail.len() != minimum_len || tail[CatalogOrderId::LEN] != b'/' {
        return Err(crate::CatalogError::InvalidKey(format!(
            "data file begin key tail must be {minimum_len} bytes with separator, got {}",
            tail.len()
        )));
    }
    let bytes: [u8; CatalogOrderId::LEN] =
        tail[..CatalogOrderId::LEN].try_into().map_err(|_| {
            crate::CatalogError::InvalidKey("data file begin order is truncated".to_owned())
        })?;
    Ok(CatalogOrderId::from_bytes(kind, bytes))
}

fn insertion_file_overlaps_window(
    file: &DataFileRow,
    start_order: CatalogOrderId,
    end_order: CatalogOrderId,
) -> bool {
    let span_end = file.max_partial_order.unwrap_or(file.validity.begin_order);
    file.validity.begin_order <= end_order && span_end >= start_order
}

pub fn user_visible_data_file_changes(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    start_order: CatalogOrderId,
    end_order: CatalogOrderId,
) -> CatalogResult<Vec<crate::DataFileChange>> {
    let changes = list_data_file_changes(kv, catalog, table_id, start_order, end_order)?;
    let mut added_orders = BTreeSet::new();
    let mut removed_orders = BTreeSet::new();
    for change in &changes {
        match change.kind {
            DataFileChangeKind::Added => {
                added_orders.insert(change.order);
            }
            DataFileChangeKind::Removed => {
                removed_orders.insert(change.order);
            }
        }
    }
    let rewrite_orders = added_orders
        .intersection(&removed_orders)
        .copied()
        .collect::<BTreeSet<_>>();
    Ok(changes
        .into_iter()
        .filter(|change| !rewrite_orders.contains(&change.order))
        .collect())
}

pub(crate) fn table_deletions_payload(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    payload: ChangeFeedPayload,
) -> CatalogResult<Vec<u8>> {
    let (start_order, end_order) = snapshot_orders(kv, catalog, payload)?;
    let scans =
        list_table_deletion_scan_files(kv, catalog, payload.table_id, start_order, end_order)?;
    let mut orders = BTreeSet::new();
    for scan in &scans {
        orders.insert(scan.snapshot_order);
        orders.insert(scan.data_file.validity.begin_order);
        orders.extend(scan.inline_file_deletions.values());
    }
    let snapshot_ids = snapshot_ids_at(kv, catalog, &orders)?;
    let mut out = format!("deletion_scan_count={}\n", scans.len());
    for scan in &scans {
        push_delete_scan(&mut out, &snapshot_ids, scan)?;
    }
    Ok(out.into_bytes())
}

fn snapshot_orders(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    payload: ChangeFeedPayload,
) -> CatalogResult<(CatalogOrderId, CatalogOrderId)> {
    let start_order = change_feed_start_order(kv, catalog, payload.start_snapshot)?;
    let end_order = change_feed_end_order(kv, catalog, payload.end_snapshot)?;
    Ok((start_order, end_order))
}

fn change_feed_start_order(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    snapshot: ChangeFeedStartSnapshot,
) -> CatalogResult<CatalogOrderId> {
    let snapshot_id = snapshot.public_id();
    snapshot_by_public_sequence(kv, catalog, snapshot_id)?
        .map(|snapshot| snapshot.order)
        .ok_or_else(|| missing_snapshot(snapshot_id))
}

fn change_feed_end_order(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    snapshot: ChangeFeedEndSnapshot,
) -> CatalogResult<CatalogOrderId> {
    let snapshot_id = snapshot.public_id();
    snapshot_by_public_sequence(kv, catalog, snapshot_id)?
        .map(|snapshot| snapshot.order)
        .ok_or_else(|| missing_snapshot(snapshot_id))
}

fn push_delete_scan(
    out: &mut String,
    snapshot_ids: &SnapshotIds,
    scan: &DeleteScanFile,
) -> CatalogResult<()> {
    let data_file = &scan.data_file;
    // The rows of a merged file carry the snapshots that inserted them.
    let insert_id = match data_file.max_partial_order {
        Some(_) => None,
        None => Some(required_snapshot_id(
            snapshot_ids,
            data_file.validity.begin_order,
        )?),
    };
    let inline_deletions = scan
        .inline_file_deletions
        .iter()
        .map(|(row_id, order)| {
            required_snapshot_id(snapshot_ids, *order).map(|id| format!("{row_id}:{id}"))
        })
        .collect::<CatalogResult<Vec<_>>>()?;
    out.push_str("delete_scan");
    push_field(
        out,
        if scan.full_file_delete {
            "full"
        } else {
            "partial"
        },
    );
    push_field(
        out,
        required_snapshot_id(snapshot_ids, scan.snapshot_order)?,
    );
    push_data_file(out, data_file);
    push_field(out, data_file.record_count);
    push_optional_field(out, insert_id);
    push_delete_file(out, scan.delete_file.as_ref());
    push_delete_file(out, scan.previous_delete_file.as_ref());
    push_field(out, inline_deletions.join(","));
    out.push('\n');
    Ok(())
}

fn push_field(out: &mut String, value: impl Display) {
    out.push_str(&format!("\t{value}"));
}

fn push_optional_field(out: &mut String, value: Option<u64>) {
    push_field(
        out,
        value.map(|value| value.to_string()).unwrap_or_default(),
    );
}

fn push_data_file(out: &mut String, file: &DataFileRow) {
    push_field(out, file.data_file_id.0);
    push_field(out, file.table_id.0);
    push_field(out, &file.path);
    push_field(out, file.file_size_bytes);
    push_optional_field(out, file.footer_size);
    push_field(out, &file.encryption_key);
    push_optional_field(out, file.row_id_start_known.then_some(file.row_id_start));
    push_optional_field(out, file.mapping_id);
}

fn push_delete_file(out: &mut String, file: Option<&DeleteFileRow>) {
    push_field(out, file.map_or("", |file| &file.path));
    push_optional_field(out, file.map(|file| file.file_size_bytes));
    push_field(out, file.map_or("", |file| &file.encryption_key));
    push_optional_field(out, file.map(|file| file.footer_size));
    push_field(out, file.map_or("", |file| file.format.as_str()));
}

fn missing_snapshot(snapshot_id: DuckLakeSnapshotId) -> crate::CatalogError {
    crate::CatalogError::Decode(format!("snapshot {snapshot_id} does not exist"))
}

#[cfg(test)]
#[path = "runtime_change_feed_tests.rs"]
mod runtime_change_feed_tests;
