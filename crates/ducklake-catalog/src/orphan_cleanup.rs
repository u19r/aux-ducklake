use crate::{
    CatalogId, CatalogResult, DataFileRow, DeleteFileRow, OrderedCatalogKv, RangeDirection,
    keys::{KeyFamily, family_prefix},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KnownCleanupFileRow {
    Data(DataFileRow),
    Delete(DeleteFileRow),
}

impl KnownCleanupFileRow {
    #[must_use]
    pub fn path(&self) -> &str {
        match self {
            Self::Data(row) => &row.path,
            Self::Delete(row) => &row.path,
        }
    }
}

/// Lists every file that the catalog still describes. A delete file counts even
/// when the cleanup already removed its data file.
pub fn list_known_files_for_orphan_cleanup(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<KnownCleanupFileRow>> {
    let scan = |family| {
        kv.scan_prefix(
            &family_prefix(catalog, family),
            RangeDirection::Forward,
            usize::MAX,
        )
    };
    let data_files = scan(KeyFamily::DataFile)?;
    let delete_files = scan(KeyFamily::DeleteFile)?;
    data_files
        .iter()
        .map(|item| DataFileRow::decode(&item.value).map(KnownCleanupFileRow::Data))
        .chain(
            delete_files
                .iter()
                .map(|item| DeleteFileRow::decode(&item.value).map(KnownCleanupFileRow::Delete)),
        )
        .collect()
}
