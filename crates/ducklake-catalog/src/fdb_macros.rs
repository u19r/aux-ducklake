use std::collections::BTreeSet;

use foundationdb::options::MutationType;

use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, DroppedMacro, FdbOrderedCatalogKv,
    MacroId, MacroRow, RawSnapshotSequence, ValidityWindow,
    conflict_watermarks::stage_fdb_max_catalog_id_watermark,
    fdb_commit_unit::FdbCommitRequest,
    fdb_versionstamp::{incomplete_order, versionstamped_value},
    keys::{macro_object_key, macro_object_prefix},
    macro_store::{load_macro_at, reject_macro_create_conflicts},
    runtime_commit_attempt_ops::table_commit::MetadataCommitChanges,
};

impl FdbOrderedCatalogKv {
    pub fn create_macros_versionstamped(
        &self,
        catalog: CatalogId,
        macros: Vec<MacroRow>,
        commit_raw_snapshot: Option<RawSnapshotSequence>,
    ) -> CatalogResult<Vec<MacroRow>> {
        if macros.is_empty() {
            return Ok(Vec::new());
        }
        let changes = MetadataCommitChanges {
            public_schema_changed: true,
            created_macros: macros,
            ..MetadataCommitChanges::default()
        };
        let order =
            self.commit_metadata_changes_versionstamped(catalog, commit_raw_snapshot, &changes)?;
        Ok(changes
            .created_macros
            .into_iter()
            .map(|mut macro_row| {
                macro_row.validity = ValidityWindow::new(order, None);
                macro_row
            })
            .collect())
    }

    pub fn drop_macros_versionstamped(
        &self,
        catalog: CatalogId,
        macro_ids: &[MacroId],
        commit_raw_snapshot: Option<RawSnapshotSequence>,
    ) -> CatalogResult<Vec<DroppedMacro>> {
        if macro_ids.is_empty() {
            return Ok(Vec::new());
        }
        let changes = MetadataCommitChanges {
            public_schema_changed: true,
            dropped_macro_ids: macro_ids.to_vec(),
            ..MetadataCommitChanges::default()
        };
        let mut dropped = Vec::new();
        let request = FdbCommitRequest::standalone(catalog, commit_raw_snapshot);
        let outcome = self.commit_metadata_plan(&request, |unit| {
            let latest_order = unit.require_latest()?.order;
            dropped = prepare_macro_drops(&unit.kv, catalog, latest_order, macro_ids)?;
            Ok(changes.clone())
        })?;
        let end_order = outcome.committed_order();
        Ok(dropped
            .into_iter()
            .map(|mut macro_row| {
                macro_row.validity.end_order = end_order;
                DroppedMacro { macro_row }
            })
            .collect())
    }
}

pub(crate) fn prepare_created_macros(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    latest_order: CatalogOrderId,
    dropped_ids: &[MacroId],
    mut macros: Vec<MacroRow>,
    placeholder: CatalogOrderId,
) -> CatalogResult<Vec<MacroRow>> {
    if !macros.is_empty() {
        reject_macro_create_conflicts(kv, catalog, latest_order, dropped_ids, &macros)?;
    }
    for macro_row in &mut macros {
        macro_row.validity = ValidityWindow::new(placeholder, None);
    }
    Ok(macros)
}

/// Loads each dropped macro with its end set to the commit placeholder.
pub(crate) fn prepare_macro_drops(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    latest_order: CatalogOrderId,
    macro_ids: &[MacroId],
) -> CatalogResult<Vec<MacroRow>> {
    reject_duplicate_macro_ids(macro_ids)?;
    macro_ids
        .iter()
        .map(|macro_id| {
            let mut macro_row =
                load_macro_at(kv, catalog, *macro_id, latest_order)?.ok_or_else(|| {
                    CatalogError::InvalidMutation(format!(
                        "conflict dropping macro {}: macro no longer exists",
                        macro_id.0
                    ))
                })?;
            macro_row.validity.end_order = Some(incomplete_order());
            Ok(macro_row)
        })
        .collect()
}

pub(crate) fn stage_macro_changes(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    created: &[MacroRow],
    dropped: &[MacroRow],
) -> CatalogResult<()> {
    for macro_row in dropped {
        trx.atomic_op(
            &kv.namespaced_key(&macro_object_key(
                catalog,
                macro_row.macro_id,
                macro_row.validity.begin_order,
            )),
            &versionstamped_value(&macro_row.encode(), MacroRow::END_ORDER_BYTES_OFFSET)?,
            MutationType::SetVersionstampedValue,
        );
    }
    for macro_row in created {
        trx.atomic_op(
            &kv.versionstamped_key(
                &macro_object_key(catalog, macro_row.macro_id, macro_row.validity.begin_order),
                macro_object_key_order_offset(catalog, macro_row.macro_id),
            )?,
            &macro_row.encode(),
            MutationType::SetVersionstampedKey,
        );
    }
    if let Some(max_macro_id) = created.iter().map(|macro_row| macro_row.macro_id.0).max() {
        stage_fdb_max_catalog_id_watermark(kv, trx, catalog, max_macro_id);
    }
    Ok(())
}

fn macro_object_key_order_offset(catalog: CatalogId, macro_id: MacroId) -> usize {
    macro_object_prefix(catalog, macro_id).len()
}

fn reject_duplicate_macro_ids(macro_ids: &[MacroId]) -> CatalogResult<()> {
    let mut unique = BTreeSet::new();
    for macro_id in macro_ids {
        if !unique.insert(*macro_id) {
            return Err(CatalogError::InvalidMutation(format!(
                "macro {} is listed more than once for drop",
                macro_id.0
            )));
        }
    }
    Ok(())
}
