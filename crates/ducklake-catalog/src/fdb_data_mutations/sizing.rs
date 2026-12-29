use crate::{CatalogOrderId, DeleteFileRow, ValidityWindow};

pub(super) fn prepare_delete_file_for_versionstamped_commit(
    row: &mut DeleteFileRow,
    placeholder: CatalogOrderId,
) {
    if row.validity.begin_order == CatalogOrderId::uuid_v7(0) {
        row.validity = ValidityWindow::new(placeholder, None);
        return;
    }
    row.validity.end_order = None;
}
