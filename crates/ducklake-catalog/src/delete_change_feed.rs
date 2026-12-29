//! Finds the files that hold the rows deleted in a range of snapshots.
//!
//! A new delete file of a data file holds all of its deletes, each with the
//! snapshot that made it. The newest one therefore answers for every earlier
//! snapshot too.

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    CatalogError, CatalogId, CatalogResult, DataFileChangeKind, DataFileId, DataFileRow,
    DeleteFileId, DeleteFileRow, DeleteScanFile, OrderedCatalogKv, RangeDirection, TableId,
    data_file_changes::list_data_file_changes,
    data_file_store::delete_file_from_timeline_item,
    file_history::FileHistory,
    ids::CatalogOrderId,
    inline_data::list_inline_file_deletions_between,
    keys::{
        data_file_key, delete_file_key, delete_file_timeline_order_from_key,
        delete_file_timeline_prefix, prefix_end, table_delete_file_change_prefix,
        table_delete_file_change_scan_start,
    },
    snapshot_operations::rewrite_orders_between,
};

type InlineDeletions = BTreeMap<DataFileId, BTreeMap<u64, CatalogOrderId>>;

pub fn list_table_deletion_scan_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    start_order: CatalogOrderId,
    end_order: CatalogOrderId,
) -> CatalogResult<Vec<DeleteScanFile>> {
    if end_order < start_order {
        return Err(CatalogError::InvalidMutation(
            "deletion change-feed end order cannot precede start order".to_owned(),
        ));
    }
    let history = FileHistory::load(kv, catalog, end_order)?;
    let mut inline = inline_deletions_through(kv, catalog, table_id, end_order)?;
    let removed = removed_data_file_ids(kv, catalog, table_id, start_order, end_order)?;
    let mut data_file_ids =
        data_files_with_deletes_since(kv, catalog, table_id, start_order, history)?;
    data_file_ids.extend(
        inline
            .iter()
            .filter(|(_, rows)| rows.values().any(|order| *order >= start_order))
            .map(|(data_file_id, _)| *data_file_id),
    );
    data_file_ids.extend(&removed);

    let candidates = data_files(kv, catalog, &data_file_ids)?;
    crate::file_history::reject_removed_rows(kv, catalog, table_id, end_order)?;
    crate::file_history::reject_rows_removed_since_pin(kv, catalog, table_id, start_order)?;
    let mut scans = Vec::new();
    for data_file in candidates {
        if data_file.table_id != table_id {
            return Err(CatalogError::InvalidMutation(format!(
                "data file {} belongs to table {} but its deletes were indexed for table {}",
                data_file.data_file_id.0, data_file.table_id.0, table_id.0
            )));
        }
        if !history.stores_rows(&data_file) {
            continue;
        }
        let window = DeletionWindow {
            start_order,
            end_order,
        };
        let delete_file = newest_delete_file(kv, catalog, data_file.data_file_id, history)?
            .filter(|row| row.validity.begin_order <= end_order);
        let mut inline_rows = inline.remove(&data_file.data_file_id).unwrap_or_default();
        if removed.contains(&data_file.data_file_id) {
            let removed_order = data_file.validity.end_order.ok_or_else(|| {
                CatalogError::Decode(format!(
                    "removed data file {} has no end order",
                    data_file.data_file_id.0
                ))
            })?;
            scans.push(
                DeleteScanFile::full(data_file.clone(), delete_file.clone(), removed_order)
                    .with_inline_deletions(std::mem::take(&mut inline_rows)),
            );
        }
        inline_rows.retain(|_, order| *order >= start_order);
        scans.extend(window.partial_scan(data_file, delete_file, inline_rows));
    }
    scans.sort_by_key(|scan| {
        (
            scan.snapshot_order,
            scan.data_file.data_file_id,
            scan.full_file_delete,
        )
    });
    Ok(scans)
}

struct DeletionWindow {
    start_order: CatalogOrderId,
    end_order: CatalogOrderId,
}

impl DeletionWindow {
    fn partial_scan(
        &self,
        data_file: DataFileRow,
        delete_file: Option<DeleteFileRow>,
        inline_rows: BTreeMap<u64, CatalogOrderId>,
    ) -> Option<DeleteScanFile> {
        debug_assert!(inline_rows.values().all(|order| *order <= self.end_order));
        if let Some(delete_file) = delete_file
            && (!inline_rows.is_empty() || self.may_hold_deletes(&data_file, &delete_file))
        {
            let begin_order = delete_file.validity.begin_order;
            let previous = (begin_order < self.start_order).then(|| delete_file.clone());
            return Some(
                DeleteScanFile::partial(data_file, delete_file, previous, begin_order)
                    .with_inline_deletions(inline_rows),
            );
        }
        let first_order = inline_rows.values().min().copied()?;
        Some(DeleteScanFile::inline(data_file, first_order, inline_rows))
    }

    fn may_hold_deletes(&self, data_file: &DataFileRow, delete_file: &DeleteFileRow) -> bool {
        delete_file.validity.begin_order >= self.start_order
            || match delete_file.max_partial_order {
                Some(max_partial_order) => max_partial_order >= self.start_order,
                None => data_file.max_partial_order.is_some(),
            }
    }
}

/// The delete files that remove rows in the commit that inserted them, by data
/// file. Those rows were never visible.
pub(crate) fn delete_files_of_inserting_commits(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    start_order: CatalogOrderId,
    history: FileHistory,
    inserted: &[DataFileRow],
) -> CatalogResult<BTreeMap<DataFileId, DeleteFileRow>> {
    let changed = data_files_with_deletes_since(kv, catalog, table_id, start_order, history)?;
    let mut delete_files = BTreeMap::new();
    for data_file in inserted {
        if data_file.max_partial_order.is_some() || !changed.contains(&data_file.data_file_id) {
            continue;
        }
        if let Some(delete_file) = newest_delete_file(kv, catalog, data_file.data_file_id, history)?
            && delete_file.validity.begin_order == data_file.validity.begin_order
        {
            delete_files.insert(data_file.data_file_id, delete_file);
        }
    }
    Ok(delete_files)
}

/// The data files that lost rows after `after_order`, with one commit that
/// deleted some.
pub(crate) fn data_files_with_deletes_after(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    after_order: CatalogOrderId,
    through_order: CatalogOrderId,
) -> CatalogResult<BTreeMap<DataFileId, CatalogOrderId>> {
    let mut deleted = BTreeMap::new();
    let changes = delete_file_changes_since(kv, catalog, table_id, after_order)?
        .into_iter()
        .filter(|(order, _)| *order > after_order && *order <= through_order)
        .collect::<Vec<_>>();
    let delete_file_ids = changes.iter().map(|(_, id)| *id).collect::<Vec<_>>();
    for ((order, _), delete_file) in
        changes
            .iter()
            .zip(delete_files(kv, catalog, &delete_file_ids)?)
    {
        if let Some(delete_file) = delete_file {
            deleted.insert(delete_file.data_file_id, *order);
        }
    }
    for row in
        list_inline_file_deletions_between(kv, catalog, table_id, after_order, through_order)?
    {
        if row.validity.begin_order > after_order {
            deleted.insert(row.data_file_id, row.validity.begin_order);
        }
    }
    Ok(deleted)
}

fn inline_deletions_through(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    end_order: CatalogOrderId,
) -> CatalogResult<InlineDeletions> {
    let first_order = CatalogOrderId::from_bytes(end_order.kind(), [0; CatalogOrderId::LEN]);
    let mut deletions = InlineDeletions::new();
    for row in list_inline_file_deletions_between(kv, catalog, table_id, first_order, end_order)? {
        deletions
            .entry(row.data_file_id)
            .or_default()
            .insert(row.row_id, row.validity.begin_order);
    }
    Ok(deletions)
}

/// The data files that these snapshots deleted. A rewrite only moves rows.
fn removed_data_file_ids(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    start_order: CatalogOrderId,
    end_order: CatalogOrderId,
) -> CatalogResult<BTreeSet<DataFileId>> {
    let rewrites = rewrite_orders_between(kv, catalog, table_id, start_order, end_order)?;
    Ok(
        list_data_file_changes(kv, catalog, table_id, start_order, end_order)?
            .into_iter()
            .filter(|change| {
                change.kind == DataFileChangeKind::Removed && !rewrites.contains(&change.order)
            })
            .map(|change| change.data_file_id)
            .collect(),
    )
}

fn data_files_with_deletes_since(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    start_order: CatalogOrderId,
    history: FileHistory,
) -> CatalogResult<BTreeSet<DataFileId>> {
    let delete_file_ids = delete_file_changes_since(kv, catalog, table_id, start_order)?
        .into_iter()
        .filter(|(order, _)| history.includes(*order))
        .map(|(_, delete_file_id)| delete_file_id)
        .collect::<Vec<_>>();
    Ok(delete_files(kv, catalog, &delete_file_ids)?
        .into_iter()
        .flatten()
        .map(|row| row.data_file_id)
        .collect())
}

fn delete_file_changes_since(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    start_order: CatalogOrderId,
) -> CatalogResult<Vec<(CatalogOrderId, DeleteFileId)>> {
    let prefix = table_delete_file_change_prefix(catalog, table_id);
    kv.scan_range(
        &table_delete_file_change_scan_start(catalog, table_id, start_order),
        &prefix_end(&prefix),
        RangeDirection::Forward,
        usize::MAX,
    )?
    .into_iter()
    .map(|item| decode_change_key(&prefix, &item.key, start_order))
    .collect()
}

fn decode_change_key(
    prefix: &[u8],
    key: &[u8],
    start_order: CatalogOrderId,
) -> CatalogResult<(CatalogOrderId, DeleteFileId)> {
    let invalid = || CatalogError::InvalidKey("delete-file change key is malformed".to_owned());
    let tail = key.strip_prefix(prefix).ok_or_else(invalid)?;
    let (order, tail) = tail
        .split_first_chunk::<{ CatalogOrderId::LEN }>()
        .ok_or_else(invalid)?;
    let delete_file_id = tail.strip_prefix(b"/").ok_or_else(invalid)?;
    Ok((
        CatalogOrderId::from_bytes(start_order.kind(), *order),
        DeleteFileId(u64::from_be_bytes(
            delete_file_id.try_into().map_err(|_| invalid())?,
        )),
    ))
}

fn newest_delete_file(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    data_file_id: DataFileId,
    history: FileHistory,
) -> CatalogResult<Option<DeleteFileRow>> {
    for item in kv.scan_prefix(
        &delete_file_timeline_prefix(catalog, data_file_id),
        RangeDirection::Reverse,
        usize::MAX,
    )? {
        let row = delete_file_from_timeline_item(catalog, data_file_id, &item)?;
        let published = delete_file_timeline_order_from_key(
            catalog,
            data_file_id,
            &item.key,
            row.validity.begin_order.kind(),
        )?;
        if history.includes(published) {
            return Ok(Some(row));
        }
    }
    Ok(None)
}

/// The rows that still exist. The cleanup removes a file together with the
/// snapshots that read it.
fn data_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    ids: &BTreeSet<DataFileId>,
) -> CatalogResult<Vec<DataFileRow>> {
    let keys = ids
        .iter()
        .map(|id| data_file_key(catalog, *id))
        .collect::<Vec<_>>();
    kv.batch_get(&keys)?
        .into_iter()
        .flatten()
        .map(|value| DataFileRow::decode(&value))
        .collect()
}

fn delete_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    ids: &[DeleteFileId],
) -> CatalogResult<Vec<Option<DeleteFileRow>>> {
    let keys = ids
        .iter()
        .map(|id| delete_file_key(catalog, *id))
        .collect::<Vec<_>>();
    kv.batch_get(&keys)?
        .into_iter()
        .map(|value| value.map(|value| DeleteFileRow::decode(&value)).transpose())
        .collect()
}
