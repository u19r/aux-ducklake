//! Counts and sizes of the files of every table, for `ducklake_table_info`.

use std::{collections::BTreeMap, fmt::Write as _};

use crate::{
    AttachedDataFile, CatalogId, CatalogResult, DeleteFileRow, OrderedCatalogKv, RangeDirection,
    SnapshotRow, TableId,
    data_file_store::{list_all_current_data_files, list_data_files_with_deletes_at},
    keys::{KeyFamily, family_prefix},
    latest_snapshot, list_tables_at,
};

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct TableSize {
    pub(crate) file_count: u64,
    pub(crate) file_bytes: u64,
    pub(crate) delete_file_count: u64,
    pub(crate) delete_file_bytes: u64,
}

impl TableSize {
    fn add(&mut self, attached: &AttachedDataFile) {
        self.file_count += 1;
        self.file_bytes += attached.data_file.file_size_bytes;
        if let Some(delete_file) = &attached.delete_file {
            self.delete_file_count += 1;
            self.delete_file_bytes += delete_file.file_size_bytes;
        }
    }
}

/// The size of each table that has files in the snapshot.
pub(crate) fn table_sizes_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    snapshot: &SnapshotRow,
) -> CatalogResult<BTreeMap<TableId, TableSize>> {
    let mut sizes = BTreeMap::<TableId, TableSize>::new();
    let is_latest = latest_snapshot(kv, catalog)?.is_some_and(|row| row.order == snapshot.order);
    if is_latest {
        for file in current_files(kv, catalog)? {
            sizes.entry(file.data_file.table_id).or_default().add(&file);
        }
        return Ok(sizes);
    }
    for table in list_tables_at(kv, catalog, snapshot.order)? {
        for file in list_data_files_with_deletes_at(kv, catalog, table.table_id, snapshot.order)? {
            sizes.entry(table.table_id).or_default().add(&file);
        }
    }
    Ok(sizes)
}

pub(crate) fn table_sizes_payload(sizes: &BTreeMap<TableId, TableSize>) -> Vec<u8> {
    let mut out = String::new();
    for (table_id, size) in sizes {
        writeln!(
            out,
            "table_size\t{}\t{}\t{}\t{}\t{}",
            table_id.0,
            size.file_count,
            size.file_bytes,
            size.delete_file_count,
            size.delete_file_bytes,
        )
        .expect("writing to String cannot fail");
    }
    out.into_bytes()
}

fn current_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<AttachedDataFile>> {
    let mut delete_files = kv
        .scan_prefix(
            &family_prefix(catalog, KeyFamily::CurrentDeleteFile),
            RangeDirection::Forward,
            usize::MAX,
        )?
        .iter()
        .map(|item| DeleteFileRow::decode(&item.value).map(|row| (row.data_file_id, row)))
        .collect::<CatalogResult<BTreeMap<_, _>>>()?;
    Ok(list_all_current_data_files(kv, catalog)?
        .into_iter()
        .map(|file| {
            let delete_file = delete_files.remove(&file.data_file_id);
            AttachedDataFile::new(file, delete_file)
        })
        .collect())
}

#[cfg(test)]
#[path = "runtime_table_sizes_tests.rs"]
mod runtime_table_sizes_tests;
