use std::collections::BTreeMap;

#[cfg(test)]
use crate::{
    CatalogError, KvBatch, MutableCatalogKv, RawSnapshotSequence, SnapshotCommitMetadata,
    ValidityWindow,
    keys::{schema_object_key, table_object_key},
    latest_snapshot,
    runtime_commit_attempt_ops::metadata_conflicts::reject_schema_conflicts,
    schema_version_state::stage_next_schema_version,
    store::stage_snapshot,
    table_store::{
        load_current_table_row, stage_current_table_row, stage_remove_current_table_row,
        stage_table_visibility_row,
    },
};
use crate::{
    CatalogId, CatalogResult, MacroId, MacroRow, OrderedCatalogKv, SchemaId, SchemaRow,
    SnapshotRow, TableId, TableRow, TableVersionReplacement, ViewCommentChange, ViewRename,
    ViewRow, schema_version_state::load_schema_version_at,
};

#[derive(Debug, Default)]
pub(super) struct CommitMetadataResult {
    pub(super) changed_table_count: usize,
    pub(super) created_tables: Vec<CreatedTable>,
}

impl CommitMetadataResult {
    pub(super) fn table_id_remaps(&self) -> BTreeMap<TableId, TableId> {
        self.created_tables
            .iter()
            .filter(|table| table.requested_table_id != table.table_id)
            .map(|table| (table.requested_table_id, table.table_id))
            .collect()
    }
}

#[derive(Clone, Debug)]
pub(super) struct CurrentCatalogState {
    pub(super) latest: SnapshotRow,
    public_schema_version: u64,
}

impl CurrentCatalogState {
    pub(super) fn final_schema_version(&self, public_schema_changed: bool) -> u64 {
        self.public_schema_version + u64::from(public_schema_changed)
    }
}

pub(super) fn current_catalog_state(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    latest: SnapshotRow,
) -> CatalogResult<CurrentCatalogState> {
    let public_schema_version = load_schema_version_at(kv, catalog, latest.order)?;
    Ok(CurrentCatalogState {
        latest,
        public_schema_version,
    })
}

#[derive(Clone, Debug)]
pub(super) struct CreatedTable {
    pub(super) requested_table_id: TableId,
    pub(super) table_id: TableId,
}

impl CreatedTable {
    pub(super) fn new(requested_table_id: TableId, persisted: &TableRow) -> Self {
        Self {
            requested_table_id,
            table_id: persisted.table_id,
        }
    }
}

pub(super) struct TableCommitParts {
    pub(super) created: Vec<TableRow>,
    pub(super) replacements: Vec<TableVersionReplacement>,
    pub(super) created_tables: Vec<CreatedTable>,
}

/// The schema, table, view and macro changes that one commit publishes.
#[derive(Clone, Debug, Default)]
pub(crate) struct MetadataCommitChanges {
    pub(crate) public_schema_changed: bool,
    pub(crate) created_schemas: Vec<SchemaRow>,
    pub(crate) dropped_schema_ids: Vec<SchemaId>,
    pub(crate) created_tables: Vec<TableRow>,
    pub(crate) table_replacements: Vec<TableVersionReplacement>,
    pub(crate) dropped_table_ids: Vec<TableId>,
    pub(crate) created_views: Vec<ViewRow>,
    pub(crate) view_renames: Vec<ViewRename>,
    pub(crate) dropped_view_ids: Vec<TableId>,
    pub(crate) view_comment_changes: Vec<ViewCommentChange>,
    pub(crate) created_macros: Vec<MacroRow>,
    pub(crate) dropped_macro_ids: Vec<MacroId>,
}

impl MetadataCommitChanges {
    pub(crate) fn is_empty(&self) -> bool {
        self.change_count() == 0
    }

    pub(crate) fn change_count(&self) -> usize {
        [
            self.created_schemas.len(),
            self.dropped_schema_ids.len(),
            self.created_tables.len(),
            self.table_replacements.len(),
            self.dropped_table_ids.len(),
            self.created_views.len(),
            self.view_renames.len(),
            self.dropped_view_ids.len(),
            self.view_comment_changes.len(),
            self.created_macros.len(),
            self.dropped_macro_ids.len(),
        ]
        .iter()
        .sum()
    }

    /// Whether a reader of the public schema can see any of these changes.
    /// Registering inline storage replaces a table row without such a change.
    pub(super) fn changes_public_schema(&self) -> bool {
        self.change_count() > self.table_replacements.len()
            || self.table_replacements.iter().any(|replacement| {
                !replacement
                    .previous
                    .same_user_visible_schema_as(&replacement.next)
            })
    }
}

#[cfg(test)]
pub(super) trait CommitAttemptTableReplacements: MutableCatalogKv {
    fn commit_metadata_changes(
        &mut self,
        catalog: CatalogId,
        sequence: RawSnapshotSequence,
        commit_metadata: &SnapshotCommitMetadata,
        changes: MetadataCommitChanges,
    ) -> CatalogResult<()>;
}

#[cfg(test)]
impl CommitAttemptTableReplacements for crate::FakeOrderedCatalogKv {
    fn commit_metadata_changes(
        &mut self,
        catalog: CatalogId,
        sequence: RawSnapshotSequence,
        commit_metadata: &SnapshotCommitMetadata,
        changes: MetadataCommitChanges,
    ) -> CatalogResult<()> {
        let latest =
            latest_snapshot(self, catalog)?.ok_or(CatalogError::NotFound("catalog snapshot"))?;
        reject_schema_conflicts(self, catalog, latest.order, &changes)?;
        crate::relation_names::reject_relation_conflicts(self, catalog, latest.order, &changes)?;
        commit_schema_changes_at(
            self,
            catalog,
            sequence,
            Some(commit_metadata),
            changes.created_schemas,
            changes.dropped_schema_ids,
        )?;
        self.commit_table_replacements(
            catalog,
            previous_sequence(sequence)?,
            changes.table_replacements,
        )?;
        commit_replaced_tables_at(
            self,
            catalog,
            sequence,
            commit_metadata,
            &changes.dropped_table_ids,
            changes.created_tables,
        )?;
        for view in changes.created_views {
            crate::commit_create_view_row(self, catalog, view)?;
        }
        for rename in changes.view_renames {
            crate::commit_rename_views(self, catalog, &[rename])?;
        }
        for change in changes.view_comment_changes {
            crate::commit_change_view_comment(self, catalog, &change)?;
        }
        crate::commit_drop_macros(self, catalog, &changes.dropped_macro_ids, Some(sequence))?;
        crate::commit_create_macro_rows(self, catalog, changes.created_macros, Some(sequence))?;
        for view_id in changes.dropped_view_ids {
            crate::commit_drop_views(self, catalog, &[view_id])?;
        }
        Ok(())
    }
}

#[cfg(test)]
pub(super) fn commit_replaced_tables_at(
    kv: &mut impl MutableCatalogKv,
    catalog: CatalogId,
    sequence: RawSnapshotSequence,
    commit_metadata: &SnapshotCommitMetadata,
    dropped_table_ids: &[TableId],
    tables: Vec<TableRow>,
) -> CatalogResult<()> {
    if dropped_table_ids.is_empty() && tables.is_empty() {
        return Ok(());
    }
    let order = kv.generated_order_id()?;
    let snapshot =
        SnapshotRow::new(order, sequence).with_optional_commit_metadata(Some(commit_metadata));
    let mut batch = KvBatch::new();
    stage_snapshot(&mut batch, catalog, &snapshot);
    stage_next_schema_version(kv, &mut batch, catalog, &snapshot)?;
    for table_id in dropped_table_ids {
        let mut table = load_current_table_row(kv, catalog, *table_id)?
            .ok_or(CatalogError::NotFound("table"))?;
        table.validity.end_order = Some(order);
        batch.put(
            table_object_key(catalog, table.table_id, table.validity.begin_order),
            table.encode(),
        );
        stage_table_visibility_row(&mut batch, catalog, &table);
        stage_remove_current_table_row(&mut batch, catalog, &table);
    }
    for mut table in tables {
        table.validity = ValidityWindow::new(order, None);
        batch.put(
            table_object_key(catalog, table.table_id, order),
            table.encode(),
        );
        stage_table_visibility_row(&mut batch, catalog, &table);
        stage_current_table_row(&mut batch, catalog, &table);
    }
    kv.commit(batch)?;
    Ok(())
}

#[cfg(test)]
pub(super) fn commit_schema_changes_at(
    kv: &mut impl MutableCatalogKv,
    catalog: CatalogId,
    sequence: RawSnapshotSequence,
    commit_metadata: Option<&SnapshotCommitMetadata>,
    mut created: Vec<SchemaRow>,
    dropped: Vec<SchemaId>,
) -> CatalogResult<()> {
    if created.is_empty() && dropped.is_empty() {
        return Ok(());
    }
    let latest = latest_snapshot(kv, catalog)?.ok_or(CatalogError::NotFound("catalog snapshot"))?;
    let order = kv.generated_order_id()?;
    let snapshot = SnapshotRow::new(order, sequence).with_optional_commit_metadata(commit_metadata);
    let mut batch = KvBatch::new();
    stage_snapshot(&mut batch, catalog, &snapshot);
    stage_next_schema_version(kv, &mut batch, catalog, &snapshot)?;
    for schema_id in dropped {
        let mut schema = crate::schema_store::load_schema_at(kv, catalog, schema_id, latest.order)?
            .ok_or(CatalogError::NotFound("schema"))?;
        schema.validity.end_order = Some(order);
        batch.put(
            schema_object_key(catalog, schema.schema_id, schema.validity.begin_order),
            schema.encode(),
        );
    }
    for schema in &mut created {
        schema.validity = ValidityWindow::new(order, None);
        batch.put(
            schema_object_key(catalog, schema.schema_id, order),
            schema.encode(),
        );
    }
    kv.commit(batch)?;
    crate::store::invalidate_runtime_read_context(catalog);
    Ok(())
}

#[cfg(test)]
pub(super) fn previous_sequence(
    sequence: RawSnapshotSequence,
) -> CatalogResult<RawSnapshotSequence> {
    sequence
        .0
        .checked_sub(1)
        .map(RawSnapshotSequence)
        .ok_or_else(|| {
            CatalogError::InvalidMutation("commit snapshot id must be greater than 0".to_owned())
        })
}
