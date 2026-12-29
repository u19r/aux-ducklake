use crate::{
    CatalogId, CatalogResult, MacroId, MacroRow, TableId, ViewCommentChange, ViewRename, ViewRow,
};
#[cfg(feature = "foundationdb")]
use crate::{DuckLakeSnapshotId, RawSnapshotSequence};

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_drop_tables(
    catalog: CatalogId,
    table_ids: Vec<TableId>,
    commit_snapshot: Option<crate::RawSnapshotSequence>,
) -> CatalogResult<Vec<crate::DroppedTable>> {
    let kv = crate::runtime_foundationdb::open_foundationdb_catalog()?;
    kv.drop_tables_versionstamped_at(catalog, &table_ids, commit_snapshot)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_create_views(
    catalog: CatalogId,
    views: Vec<ViewRow>,
) -> CatalogResult<Vec<ViewRow>> {
    let kv = crate::runtime_foundationdb::open_foundationdb_catalog()?;
    kv.create_views_versionstamped(catalog, views)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_rename_views(
    catalog: CatalogId,
    renames: Vec<ViewRename>,
) -> CatalogResult<usize> {
    let kv = crate::runtime_foundationdb::open_foundationdb_catalog()?;
    kv.rename_views_versionstamped(catalog, &renames)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_drop_views(
    catalog: CatalogId,
    view_ids: Vec<TableId>,
) -> CatalogResult<usize> {
    let kv = crate::runtime_foundationdb::open_foundationdb_catalog()?;
    kv.drop_views_versionstamped(catalog, &view_ids)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_change_view_comment(
    catalog: CatalogId,
    commit_snapshot: Option<DuckLakeSnapshotId>,
    change: ViewCommentChange,
) -> CatalogResult<()> {
    let kv = crate::runtime_foundationdb::open_foundationdb_catalog()?;
    kv.change_view_comment_versionstamped(
        catalog,
        commit_snapshot.map(|snapshot| RawSnapshotSequence(snapshot.0)),
        &change,
    )
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_create_macros(
    catalog: CatalogId,
    macros: Vec<MacroRow>,
    commit_snapshot: Option<crate::RawSnapshotSequence>,
) -> CatalogResult<Vec<MacroRow>> {
    let kv = crate::runtime_foundationdb::open_foundationdb_catalog()?;
    kv.create_macros_versionstamped(catalog, macros, commit_snapshot)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_foundationdb_drop_macros(
    catalog: CatalogId,
    macro_ids: Vec<MacroId>,
    commit_snapshot: Option<crate::RawSnapshotSequence>,
) -> CatalogResult<Vec<crate::DroppedMacro>> {
    let kv = crate::runtime_foundationdb::open_foundationdb_catalog()?;
    kv.drop_macros_versionstamped(catalog, &macro_ids, commit_snapshot)
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_drop_tables(
    _catalog: CatalogId,
    _table_ids: Vec<TableId>,
    _commit_snapshot: Option<crate::RawSnapshotSequence>,
) -> CatalogResult<Vec<crate::DroppedTable>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_create_views(
    _catalog: CatalogId,
    _views: Vec<ViewRow>,
) -> CatalogResult<Vec<ViewRow>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_rename_views(
    _catalog: CatalogId,
    _renames: Vec<ViewRename>,
) -> CatalogResult<usize> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_drop_views(
    _catalog: CatalogId,
    _view_ids: Vec<TableId>,
) -> CatalogResult<usize> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_change_view_comment(
    _catalog: CatalogId,
    _commit_snapshot: Option<crate::DuckLakeSnapshotId>,
    _change: ViewCommentChange,
) -> CatalogResult<()> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_create_macros(
    _catalog: CatalogId,
    _macros: Vec<MacroRow>,
    _commit_snapshot: Option<crate::RawSnapshotSequence>,
) -> CatalogResult<Vec<MacroRow>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn runtime_foundationdb_drop_macros(
    _catalog: CatalogId,
    _macro_ids: Vec<MacroId>,
    _commit_snapshot: Option<crate::RawSnapshotSequence>,
) -> CatalogResult<Vec<crate::DroppedMacro>> {
    foundationdb_runtime_error()
}

#[cfg(not(feature = "foundationdb"))]
fn foundationdb_runtime_error<T>() -> CatalogResult<T> {
    Err(crate::CatalogError::Backend(
        "foundationdb runtime requires ducklake-catalog --features foundationdb".to_owned(),
    ))
}
