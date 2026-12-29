use std::collections::{BTreeMap, BTreeSet};

use foundationdb::options::MutationType;

use crate::{
    CatalogError, CatalogId, CatalogResult, FdbOrderedCatalogKv, RawSnapshotSequence, TableId,
    ValidityWindow, ViewCommentChange, ViewRename, ViewRow,
    conflict_watermarks::stage_fdb_max_catalog_id_watermark,
    fdb_commit_unit::{FdbCommitRequest, ProposedSequence},
    fdb_versionstamp::versionstamped_value,
    keys::{view_object_key, view_object_prefix},
    runtime_commit_attempt_ops::table_commit::MetadataCommitChanges,
};

impl FdbOrderedCatalogKv {
    pub fn create_views_versionstamped(
        &self,
        catalog: CatalogId,
        views: Vec<ViewRow>,
    ) -> CatalogResult<Vec<ViewRow>> {
        if views.is_empty() {
            return Ok(views);
        }
        let changes = MetadataCommitChanges {
            public_schema_changed: true,
            created_views: views,
            ..MetadataCommitChanges::default()
        };
        let order = self.commit_metadata_changes_versionstamped(catalog, None, &changes)?;
        Ok(changes
            .created_views
            .into_iter()
            .map(|mut view| {
                view.validity = ValidityWindow::new(order, None);
                view
            })
            .collect())
    }

    pub fn change_view_comment_versionstamped(
        &self,
        catalog: CatalogId,
        commit_raw_snapshot: Option<RawSnapshotSequence>,
        change: &ViewCommentChange,
    ) -> CatalogResult<()> {
        let request = FdbCommitRequest {
            sequence: ProposedSequence::exactly(commit_raw_snapshot),
            ..FdbCommitRequest::standalone(catalog, None)
        };
        self.commit_metadata_plan(&request, |_| {
            Ok(MetadataCommitChanges {
                public_schema_changed: true,
                view_comment_changes: vec![change.clone()],
                ..MetadataCommitChanges::default()
            })
        })
        .map(drop)
    }

    pub fn rename_views_versionstamped(
        &self,
        catalog: CatalogId,
        renames: &[ViewRename],
    ) -> CatalogResult<usize> {
        if renames.is_empty() {
            return Ok(0);
        }
        let changes = MetadataCommitChanges {
            public_schema_changed: true,
            view_renames: renames.to_vec(),
            ..MetadataCommitChanges::default()
        };
        self.commit_metadata_changes_versionstamped(catalog, None, &changes)?;
        Ok(renames.len())
    }

    pub fn drop_views_versionstamped(
        &self,
        catalog: CatalogId,
        view_ids: &[TableId],
    ) -> CatalogResult<usize> {
        if view_ids.is_empty() {
            return Ok(0);
        }
        let changes = MetadataCommitChanges {
            public_schema_changed: true,
            dropped_view_ids: view_ids.to_vec(),
            ..MetadataCommitChanges::default()
        };
        self.commit_metadata_changes_versionstamped(catalog, None, &changes)?;
        Ok(view_ids.len())
    }
}

#[derive(Default)]
pub(crate) struct PreparedViewChanges {
    created: Vec<ViewRow>,
    replacements: BTreeMap<TableId, (ViewRow, Option<ViewRow>)>,
}

pub(crate) fn prepare_view_changes(
    placeholder: crate::CatalogOrderId,
    mut created: Vec<ViewRow>,
    renames: Vec<ViewRename>,
    dropped_ids: &[TableId],
    comment_changes: Vec<ViewCommentChange>,
    current_views: &[ViewRow],
) -> CatalogResult<PreparedViewChanges> {
    reject_duplicate_view_ids(dropped_ids)?;
    reject_duplicate_renames(&renames)?;
    reject_duplicate_created_views(&created)?;
    let current_view_ids = current_views
        .iter()
        .map(|view| view.view_id)
        .collect::<BTreeSet<_>>();
    let dropped_id_set = dropped_ids.iter().copied().collect::<BTreeSet<_>>();
    let mut current_renames = Vec::new();
    for rename in renames {
        if let Some(view) = created
            .iter_mut()
            .find(|view| view.view_id == rename.view_id)
        {
            view.name = rename.new_name;
        } else {
            current_renames.push(rename);
        }
    }
    let mut current_comment_changes = Vec::new();
    for change in comment_changes {
        if let Some(view) = created
            .iter_mut()
            .find(|view| view.view_id == change.view_id)
        {
            change.apply_to(view);
        } else if !dropped_id_set.contains(&change.view_id) {
            current_comment_changes.push(change);
        }
    }
    created.retain(|view| {
        !dropped_id_set.contains(&view.view_id) || current_view_ids.contains(&view.view_id)
    });
    reject_duplicate_created_views(&created)?;
    let created_view_ids = created
        .iter()
        .map(|view| view.view_id)
        .collect::<BTreeSet<_>>();
    let mut replacements = BTreeMap::new();
    for view_id in dropped_ids {
        if created_view_ids.contains(view_id) && !current_view_ids.contains(view_id) {
            continue;
        }
        let previous = current_views
            .iter()
            .find(|view| view.view_id == *view_id)
            .cloned()
            .ok_or(CatalogError::NotFound("view"))?;
        replacements.insert(*view_id, (previous, None));
    }
    for rename in current_renames {
        let previous = current_views
            .iter()
            .find(|view| view.view_id == rename.view_id)
            .cloned()
            .ok_or(CatalogError::NotFound("view"))?;
        if dropped_id_set.contains(&previous.view_id) {
            return Err(CatalogError::InvalidMutation(format!(
                "view {} is both dropped and renamed",
                previous.view_id.0
            )));
        }
        let mut next = previous.clone();
        next.name = rename.new_name;
        replacements.insert(previous.view_id, (previous, Some(next)));
    }
    for change in current_comment_changes {
        let Some(previous) = current_views
            .iter()
            .find(|view| view.view_id == change.view_id)
            .cloned()
        else {
            return Err(CatalogError::NotFound("view"));
        };
        let (_, next) = replacements
            .entry(change.view_id)
            .or_insert_with(|| (previous.clone(), Some(previous)));
        let Some(next) = next else {
            return Err(CatalogError::NotFound("view"));
        };
        change.apply_to(next);
    }
    for view in &mut created {
        view.validity = ValidityWindow::new(placeholder, None);
    }
    for (previous, next) in replacements.values_mut() {
        previous.validity.end_order = Some(placeholder);
        if let Some(next) = next {
            next.validity = ValidityWindow::new(placeholder, None);
        }
    }
    Ok(PreparedViewChanges {
        created,
        replacements,
    })
}

pub(crate) fn stage_view_changes(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    prepared: &PreparedViewChanges,
) -> CatalogResult<()> {
    for (view_id, (previous, next)) in &prepared.replacements {
        trx.atomic_op(
            &kv.namespaced_key(&view_object_key(
                catalog,
                *view_id,
                previous.validity.begin_order,
            )),
            &versionstamped_value(&previous.encode(), ViewRow::END_ORDER_BYTES_OFFSET)?,
            MutationType::SetVersionstampedValue,
        );
        if let Some(next) = next {
            trx.atomic_op(
                &kv.versionstamped_key(
                    &view_object_key(catalog, *view_id, next.validity.begin_order),
                    view_object_key_order_offset(catalog, *view_id),
                )?,
                &versionstamped_value(&next.encode(), ViewRow::BEGIN_ORDER_BYTES_OFFSET)?,
                MutationType::SetVersionstampedKey,
            );
            stage_fdb_max_catalog_id_watermark(kv, trx, catalog, view_id.0);
        }
    }
    for view in &prepared.created {
        trx.atomic_op(
            &kv.versionstamped_key(
                &view_object_key(catalog, view.view_id, view.validity.begin_order),
                view_object_key_order_offset(catalog, view.view_id),
            )?,
            &versionstamped_value(&view.encode(), ViewRow::BEGIN_ORDER_BYTES_OFFSET)?,
            MutationType::SetVersionstampedKey,
        );
        stage_fdb_max_catalog_id_watermark(kv, trx, catalog, view.view_id.0);
    }
    Ok(())
}

fn view_object_key_order_offset(catalog: CatalogId, view_id: TableId) -> usize {
    view_object_prefix(catalog, view_id).len()
}

fn reject_duplicate_renames(renames: &[ViewRename]) -> CatalogResult<()> {
    let mut unique = BTreeSet::new();
    for rename in renames {
        if !unique.insert(rename.view_id) {
            return Err(CatalogError::InvalidMutation(format!(
                "view {} is listed more than once for rename",
                rename.view_id.0
            )));
        }
    }
    Ok(())
}

fn reject_duplicate_view_ids(view_ids: &[TableId]) -> CatalogResult<()> {
    let mut unique = BTreeSet::new();
    for view_id in view_ids {
        if !unique.insert(*view_id) {
            return Err(CatalogError::InvalidMutation(format!(
                "view {} is listed more than once for drop",
                view_id.0
            )));
        }
    }
    Ok(())
}

fn reject_duplicate_created_views(views: &[ViewRow]) -> CatalogResult<()> {
    let mut ids = BTreeSet::new();
    for view in views {
        if !ids.insert(view.view_id) {
            return Err(CatalogError::InvalidMutation(format!(
                "view {} is listed more than once for create",
                view.view_id.0
            )));
        }
    }
    Ok(())
}
