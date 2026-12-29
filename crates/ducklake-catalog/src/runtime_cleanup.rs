use crate::{
    CatalogId, CatalogResult, OrderedCatalogKv, list_known_files_for_orphan_cleanup,
    maintenance::list_removable_files,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OldFilesCleanupRequest {
    pub cleanup_all: bool,
    pub schedule_before_micros: Option<i64>,
}

pub(crate) fn old_files_cleanup_payload(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    request: OldFilesCleanupRequest,
) -> CatalogResult<Vec<u8>> {
    let removable = list_removable_files(kv, catalog)?;
    let is_selected = |unused_since_micros: i64| {
        request.cleanup_all
            || request
                .schedule_before_micros
                .is_some_and(|before| unused_since_micros < before)
    };
    let data_files = removable
        .data_files
        .into_iter()
        .filter(|removable| is_selected(removable.unused_since_micros))
        .map(|removable| removable.file)
        .collect::<Vec<_>>();
    let delete_files = removable
        .delete_files
        .into_iter()
        .filter(|removable| !removable.is_listed && is_selected(removable.unused_since_micros))
        .map(|removable| removable.file)
        .collect::<Vec<_>>();
    let mut out = format!(
        "cleanup_file_count={}\n",
        data_files.len() + delete_files.len()
    );
    for file in data_files {
        out.push_str(&format!(
            "cleanup_file\tdata\t{}\t{}\t{}\n",
            file.data_file_id.0, file.table_id.0, file.path
        ));
    }
    for file in delete_files {
        out.push_str(&format!(
            "cleanup_file\tdelete\t{}\t{}\t{}\n",
            file.delete_file.delete_file_id.0, file.table_id.0, file.delete_file.path
        ));
    }
    Ok(out.into_bytes())
}

pub(crate) fn known_files_cleanup_payload(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<u8>> {
    let files = list_known_files_for_orphan_cleanup(kv, catalog)?;
    let mut out = format!("known_file_count={}\n", files.len());
    for file in files {
        out.push_str(&format!("known_file\t{}\n", file.path()));
    }
    Ok(out.into_bytes())
}

#[cfg(test)]
#[path = "runtime_cleanup_tests.rs"]
mod runtime_cleanup_tests;
