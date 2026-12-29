use std::collections::{BTreeMap, BTreeSet};

use crate::{
    CatalogError, CatalogId, CatalogResult, DuckLakeSnapshotId, OrderedCatalogKv, SchemaId,
    SchemaRow, SnapshotRow, TableId, latest_snapshot, list_macros_at, list_views_at, load_table_at,
    load_view_at,
    runtime_commit_attempt_ops::*,
    runtime_object_ops::{
        create_macro_rows, create_view_rows, drop_table_ids, drop_view_ids, macro_ids,
        view_comment_changes, view_renames,
    },
    runtime_schema_change_payload::{
        DdlPayload, WRITE_COLUMNS, parse_column_drops, parse_column_rows, parse_comment_changes,
        parse_partition_changes, parse_sort_changes, parse_table_renames,
    },
    runtime_schema_ops::{create_schemas_payload_values, drop_schemas_payload_values},
    runtime_table_ops::create_tables_payload_values,
    schema_store::list_schemas_at,
    table_store::{list_tables_at, load_current_table_row},
};
/// Turns the metadata intents into the changes to publish and checks them
/// against the current catalog.
pub(super) fn plan_metadata_intents(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    intent: &RuntimeCommitAttemptIntent,
    current: &CurrentCatalogState,
) -> CatalogResult<(MetadataCommitChanges, CommitMetadataResult)> {
    if intent.metadata_intents.is_empty() {
        return Ok(Default::default());
    }
    let stage = RuntimeSpan::enter("method.runtime_commit_attempt.MetadataAssembleFacts");
    let mut tables = TableIntentAssembler::new(kv, catalog, current.latest.order)?;
    let mut changes = MetadataCommitChanges::default();
    let mut touched_existing_table_ids = BTreeSet::new();
    let mut renamed_table_ids = BTreeSet::new();
    for metadata in &intent.metadata_intents {
        let operation = metadata.operation.name();
        let payload =
            payload_with_commit_header(intent, operation, &metadata.payload, true, false)?;
        match metadata.operation {
            RuntimeMetadataOperation::CreateSchemas => {
                let (_, schemas) = create_schemas_payload_values(&payload)?;
                changes.created_schemas.extend(schemas);
            }
            RuntimeMetadataOperation::DropSchemas => {
                changes
                    .dropped_schema_ids
                    .extend(drop_schemas_payload_values(&payload)?);
            }
            RuntimeMetadataOperation::CreateTables => {
                let (_, created_tables) = create_tables_payload_values(&payload)?;
                for table in created_tables {
                    tables.apply_create_table_fact(table)?;
                }
            }
            RuntimeMetadataOperation::DropTables => {
                changes.dropped_table_ids.extend(drop_table_ids(&payload)?);
            }
            RuntimeMetadataOperation::CreateMacros => {
                changes
                    .created_macros
                    .extend(create_macro_rows(&payload)?.1);
            }
            RuntimeMetadataOperation::DropMacros => {
                changes.dropped_macro_ids.extend(macro_ids(&payload)?.1);
            }
            RuntimeMetadataOperation::CreateViews => {
                changes.created_views.extend(create_view_rows(&payload)?);
            }
            RuntimeMetadataOperation::DropViews => {
                changes.dropped_view_ids.extend(drop_view_ids(&payload)?);
            }
            RuntimeMetadataOperation::RenameViews => {
                changes.view_renames.extend(view_renames(&payload)?);
            }
            RuntimeMetadataOperation::WriteColumns => {
                let ddl = DdlPayload::parse(operation, &payload)?;
                for (table_id, column) in
                    parse_column_rows(WRITE_COLUMNS, ddl.rows(), |id, column| (id, column))?
                {
                    touched_existing_table_ids.insert(table_id);
                    tables.apply_write_column_fact(table_id, column)?;
                }
            }
            RuntimeMetadataOperation::RenameTables => {
                let ddl = DdlPayload::parse(operation, &payload)?;
                for rename in parse_table_renames(ddl.rows())? {
                    touched_existing_table_ids.insert(rename.table_id);
                    renamed_table_ids.insert(rename.table_id);
                    tables.apply_rename_table_fact(rename.table_id, rename.new_name)?;
                }
            }
            RuntimeMetadataOperation::ChangeComments => {
                let ddl = DdlPayload::parse(operation, &payload)?;
                let (table_comments, column_comments) = parse_comment_changes(ddl.rows())?;
                for change in table_comments {
                    touched_existing_table_ids.insert(change.table_id);
                    tables.apply_table_comment_fact(change.table_id, change.comment)?;
                }
                for change in column_comments {
                    touched_existing_table_ids.insert(change.table_id);
                    tables.apply_column_comment_fact(
                        change.table_id,
                        change.column_id,
                        change.comment,
                    )?;
                }
            }
            RuntimeMetadataOperation::DropColumns => {
                let ddl = DdlPayload::parse(operation, &payload)?;
                let mut dropped = BTreeMap::<_, BTreeSet<_>>::new();
                for drop in parse_column_drops(ddl.rows())? {
                    dropped
                        .entry(drop.table_id)
                        .or_default()
                        .insert(drop.column_id);
                }
                for (table_id, column_ids) in dropped {
                    touched_existing_table_ids.insert(table_id);
                    tables.apply_drop_columns_fact(table_id, column_ids)?;
                }
            }
            RuntimeMetadataOperation::ChangeSortKeys => {
                let ddl = DdlPayload::parse(operation, &payload)?;
                for change in parse_sort_changes(ddl.rows())? {
                    touched_existing_table_ids.insert(change.table_id);
                    tables.table_mut(change.table_id)?.sort = change.sort;
                }
            }
            RuntimeMetadataOperation::ChangeViewComment => {
                changes
                    .view_comment_changes
                    .extend(view_comment_changes(&payload)?.1);
            }
            RuntimeMetadataOperation::ChangePartitionKeys => {
                let ddl = DdlPayload::parse(operation, &payload)?;
                for change in parse_partition_changes(ddl.rows())? {
                    touched_existing_table_ids.insert(change.table_id);
                    tables.table_mut(change.table_id)?.partition = change.partition;
                }
            }
        }
    }
    stage.finish(true);
    let stage = RuntimeSpan::enter("method.runtime_commit_attempt.MetadataTableParts");
    let TableCommitParts {
        created,
        replacements,
        created_tables,
    } = tables.into_commit_parts()?;
    changes.created_tables = created;
    changes.table_replacements = replacements;
    changes.public_schema_changed = changes.changes_public_schema();
    stage.finish(true);
    let stage = RuntimeSpan::enter("method.runtime_commit_attempt.MetadataConflictChecks");
    reject_stale_existing_table_changes(
        kv,
        catalog,
        intent.read_snapshot,
        &created_tables,
        &touched_existing_table_ids,
        &renamed_table_ids,
    )?;
    reject_view_comment_conflicts(
        kv,
        catalog,
        intent.read_snapshot,
        &changes.view_comment_changes,
    )?;
    stage.finish(true);
    let result = CommitMetadataResult {
        changed_table_count: changes.change_count(),
        created_tables,
    };
    Ok((changes, result))
}

/// Rejects schema changes that no longer fit the current schemas, and new
/// tables, views and macros in a schema that is gone.
pub(crate) fn reject_schema_conflicts(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    latest_order: crate::CatalogOrderId,
    changes: &MetadataCommitChanges,
) -> CatalogResult<()> {
    reject_schema_create_conflicts(
        kv,
        catalog,
        latest_order,
        &changes.created_schemas,
        &changes.dropped_schema_ids,
    )?;
    reject_missing_target_schemas(kv, catalog, latest_order, changes)?;
    reject_schema_drop_conflicts(kv, catalog, latest_order, changes)
}

fn reject_schema_create_conflicts(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    latest_order: crate::CatalogOrderId,
    created_schemas: &[SchemaRow],
    dropped_schema_ids: &[SchemaId],
) -> CatalogResult<()> {
    if created_schemas.is_empty() {
        return Ok(());
    }
    let current = list_schemas_at(kv, catalog, latest_order)?;
    let replacement_schemas: BTreeSet<SchemaId> = dropped_schema_ids.iter().copied().collect();
    let mut schema_ids = current
        .iter()
        .filter(|schema| !replacement_schemas.contains(&schema.schema_id))
        .map(|schema| schema.schema_id)
        .collect::<BTreeSet<_>>();
    let mut schema_names = current
        .iter()
        .filter(|schema| !replacement_schemas.contains(&schema.schema_id))
        .map(|schema| (schema.parent_schema_id, schema.name.to_ascii_lowercase()))
        .collect::<BTreeSet<_>>();
    let parents = current
        .iter()
        .filter(|schema| !replacement_schemas.contains(&schema.schema_id))
        .chain(created_schemas)
        .map(|schema| (schema.schema_id, schema.parent_schema_id))
        .collect::<std::collections::BTreeMap<_, _>>();
    reject_invalid_schema_parents(&parents)?;
    for schema in created_schemas {
        if !schema_ids.insert(schema.schema_id) {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict creating schema {}: schema id {} already exists",
                schema.name, schema.schema_id.0
            )));
        }
        if !schema_names.insert((schema.parent_schema_id, schema.name.to_ascii_lowercase())) {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict creating schema {}: schema name already exists",
                schema.name
            )));
        }
    }
    Ok(())
}

fn reject_invalid_schema_parents(
    parents: &std::collections::BTreeMap<SchemaId, Option<SchemaId>>,
) -> CatalogResult<()> {
    for id in parents.keys() {
        let mut parent = parents[id];
        let mut seen = BTreeSet::from([*id]);
        while let Some(parent_id) = parent {
            if !seen.insert(parent_id) {
                return Err(CatalogError::InvalidMutation(
                    "schema parent cycle".to_owned(),
                ));
            }
            if parent_id == SchemaId(0) {
                break;
            }
            parent = *parents.get(&parent_id).ok_or_else(|| {
                CatalogError::InvalidMutation(format!(
                    "parent schema {} no longer exists",
                    parent_id.0
                ))
            })?;
        }
    }
    Ok(())
}

fn reject_missing_target_schemas(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    latest_order: crate::CatalogOrderId,
    changes: &MetadataCommitChanges,
) -> CatalogResult<()> {
    let tables = changes
        .created_tables
        .iter()
        .map(|table| ("table", &table.name, table.schema_id));
    let views = changes
        .created_views
        .iter()
        .map(|view| ("view", &view.name, view.schema_id));
    let macros = changes
        .created_macros
        .iter()
        .map(|macro_row| ("macro", &macro_row.name, macro_row.schema_id));
    let targets = tables
        .chain(views)
        .chain(macros)
        .filter(|(_, _, schema_id)| *schema_id != SchemaId(0))
        .collect::<Vec<_>>();
    if targets.is_empty() {
        return Ok(());
    }
    let mut visible_schema_ids = list_schemas_at(kv, catalog, latest_order)?
        .into_iter()
        .map(|schema| schema.schema_id)
        .filter(|schema_id| !changes.dropped_schema_ids.contains(schema_id))
        .collect::<BTreeSet<_>>();
    visible_schema_ids.extend(
        changes
            .created_schemas
            .iter()
            .map(|schema| schema.schema_id),
    );
    for (kind, name, schema_id) in targets {
        if !visible_schema_ids.contains(&schema_id) {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict creating {kind} {name}: schema {} no longer exists",
                schema_id.0
            )));
        }
    }
    Ok(())
}

fn reject_schema_drop_conflicts(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    latest_order: crate::CatalogOrderId,
    changes: &MetadataCommitChanges,
) -> CatalogResult<()> {
    if changes.dropped_schema_ids.is_empty() {
        return Ok(());
    }
    let dropped_schema_ids = changes
        .dropped_schema_ids
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    let dropped_table_ids = changes
        .dropped_table_ids
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    let dropped_view_ids = changes
        .dropped_view_ids
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    let dropped_macro_ids = changes
        .dropped_macro_ids
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    for schema in list_schemas_at(kv, catalog, latest_order)? {
        if schema
            .parent_schema_id
            .is_some_and(|id| dropped_schema_ids.contains(&id))
            && !dropped_schema_ids.contains(&schema.schema_id)
        {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict dropping parent schema: child {} exists",
                schema.name
            )));
        }
    }
    for table in list_tables_at(kv, catalog, latest_order)? {
        if dropped_schema_ids.contains(&table.schema_id)
            && !dropped_table_ids.contains(&table.table_id)
        {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict dropping schema {}: table {} exists",
                table.schema_id.0, table.name
            )));
        }
    }
    for view in list_views_at(kv, catalog, latest_order)? {
        if dropped_schema_ids.contains(&view.schema_id) && !dropped_view_ids.contains(&view.view_id)
        {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict dropping schema {}: view {} exists",
                view.schema_id.0, view.name
            )));
        }
    }
    for macro_row in list_macros_at(kv, catalog, latest_order)? {
        if dropped_schema_ids.contains(&macro_row.schema_id)
            && !dropped_macro_ids.contains(&macro_row.macro_id)
        {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict dropping schema {}: macro {} exists",
                macro_row.schema_id.0, macro_row.name
            )));
        }
    }
    Ok(())
}

pub(super) fn reject_stale_existing_table_changes(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    read_snapshot: Option<DuckLakeSnapshotId>,
    created_tables: &[CreatedTable],
    touched_existing_table_ids: &BTreeSet<TableId>,
    renamed_table_ids: &BTreeSet<TableId>,
) -> CatalogResult<()> {
    if touched_existing_table_ids.is_empty() {
        return Ok(());
    }
    let created_table_ids = created_tables
        .iter()
        .flat_map(|table| [table.requested_table_id, table.table_id])
        .collect::<BTreeSet<_>>();
    let stale_checked_table_ids = touched_existing_table_ids
        .difference(&created_table_ids)
        .copied()
        .collect::<BTreeSet<_>>();
    if stale_checked_table_ids.is_empty() {
        return Ok(());
    }
    let Some(read_snapshot) = read_snapshot else {
        return Ok(());
    };
    let latest = latest_snapshot(kv, catalog)?.ok_or(CatalogError::NotFound("catalog snapshot"))?;
    let read_snapshot = conflict_read_snapshot(kv, catalog, read_snapshot, &latest)?;
    for table_id in &stale_checked_table_ids {
        let mut read_table = load_table_at(kv, catalog, *table_id, read_snapshot.order)?
            .ok_or(CatalogError::NotFound("table at read snapshot"))?;
        let Some(current_table) = load_current_table_row(kv, catalog, *table_id)? else {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict changing table {}: table was dropped after read snapshot {}",
                table_id.0, read_snapshot.sequence.0
            )));
        };
        // The change applies to the current row, which keeps its new name.
        if !renamed_table_ids.contains(table_id) {
            read_table.name.clone_from(&current_table.name);
        }
        // Registering inline storage also begins a new row, but it does not
        // change anything that this change was based on.
        if !read_table.same_user_visible_schema_as(&current_table) {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict changing table {}: table metadata changed after read snapshot {}",
                table_id.0, read_snapshot.sequence.0
            )));
        }
    }
    Ok(())
}

pub(super) fn reject_view_comment_conflicts(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    read_snapshot: Option<DuckLakeSnapshotId>,
    changes: &[crate::ViewCommentChange],
) -> CatalogResult<()> {
    if changes.is_empty() {
        return Ok(());
    }
    let Some(read_snapshot) = read_snapshot else {
        return Ok(());
    };
    let Some(latest) = latest_snapshot(kv, catalog)? else {
        return Ok(());
    };
    let read_snapshot = conflict_read_snapshot(kv, catalog, read_snapshot, &latest)?;
    for change in changes {
        let read_view = load_view_at(kv, catalog, change.view_id, read_snapshot.order)?;
        let Some(mut read_view) = read_view else {
            continue;
        };
        let Some(current_view) = load_view_at(kv, catalog, change.view_id, latest.order)? else {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict commenting on view: another transaction has dropped it: view {} was dropped after read snapshot {}",
                change.view_id.0, read_snapshot.sequence.0
            )));
        };
        // The comment goes to the current row, which keeps its new name.
        read_view.name.clone_from(&current_view.name);
        read_view.validity = current_view.validity;
        if read_view != current_view {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict commenting on view: another transaction has altered it: view {} changed after read snapshot {}",
                change.view_id.0, read_snapshot.sequence.0
            )));
        }
    }
    Ok(())
}

pub(super) fn conflict_read_snapshot(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    read_snapshot: DuckLakeSnapshotId,
    latest: &SnapshotRow,
) -> CatalogResult<SnapshotRow> {
    if let Some(snapshot) =
        crate::snapshot_by_raw_sequence(kv, catalog, crate::RawSnapshotSequence(read_snapshot.0))?
    {
        return Ok(snapshot);
    }
    if latest.sequence.0.saturating_add(1) == read_snapshot.0 {
        return Ok(latest.clone());
    }
    Err(CatalogError::InvalidMutation(format!(
        "read snapshot {} is not available for conflict checks; latest catalog snapshot is {}",
        read_snapshot.0, latest.sequence.0
    )))
}
