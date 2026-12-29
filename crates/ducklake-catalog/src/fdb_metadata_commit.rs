use foundationdb::options::MutationType;

use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, FdbOrderedCatalogKv,
    RawSnapshotSequence, SchemaRow, TableRow, TableVersionReplacement, ValidityWindow,
    conflict_watermarks::stage_fdb_max_catalog_id_watermark,
    fdb_commit_unit::{FdbCommitOutcome, FdbCommitRequest, FdbCommitUnit},
    fdb_macros::{prepare_created_macros, prepare_macro_drops, stage_macro_changes},
    fdb_table_drop::{prepare_table_drop, stage_drop},
    fdb_tables::{
        prepare_created_tables, prepare_replacements, stage_current_table_name,
        stage_current_table_row, stage_table_renames, stage_table_visibility_begin,
        stage_table_visibility_end,
    },
    fdb_versionstamp::{
        incomplete_order, schema_object_key_order_offset, table_object_key_order_offset,
        versionstamped_value,
    },
    fdb_views::{prepare_view_changes, stage_view_changes},
    keys::{schema_object_key, table_object_key},
    relation_names::reject_relation_conflicts,
    runtime_commit_attempt_ops::{
        metadata_conflicts::reject_schema_conflicts, table_commit::MetadataCommitChanges,
    },
    runtime_metadata_ops::stored_table_stats::stage_new_table_stats,
    schema_store::load_schema_at,
    schema_version_state::{
        stage_fdb_next_catalog_snapshot_version, stage_fdb_next_schema_version,
    },
    table_store::load_current_table_row,
    view_store::list_views_at,
};

impl FdbOrderedCatalogKv {
    /// Publishes metadata changes as a commit of their own. `plan` runs at the
    /// unit's read version, so its checks hold when the changes commit.
    pub(crate) fn commit_metadata_plan(
        &self,
        request: &FdbCommitRequest,
        mut plan: impl FnMut(&FdbCommitUnit) -> CatalogResult<MetadataCommitChanges>,
    ) -> CatalogResult<FdbCommitOutcome<()>> {
        self.commit_unit(request, |unit| stage_metadata_changes(unit, plan(unit)?))
    }

    /// Publishes `changes` and returns the order at which they became visible.
    pub(crate) fn commit_metadata_changes_versionstamped(
        &self,
        catalog: CatalogId,
        commit_raw_snapshot: Option<RawSnapshotSequence>,
        changes: &MetadataCommitChanges,
    ) -> CatalogResult<CatalogOrderId> {
        let request = FdbCommitRequest::standalone(catalog, commit_raw_snapshot);
        self.commit_metadata_plan(&request, |_| Ok(changes.clone()))?
            .committed_order()
            .ok_or_else(|| {
                CatalogError::InvalidMutation("metadata commit has no changes".to_owned())
            })
    }
}

/// Stages every schema, table, view and macro change of one commit.
pub(crate) fn stage_metadata_changes(
    unit: &FdbCommitUnit,
    changes: MetadataCommitChanges,
) -> CatalogResult<()> {
    let FdbCommitUnit {
        kv,
        trx,
        catalog,
        snapshot,
        ..
    } = unit;
    if changes.is_empty() && !changes.public_schema_changed {
        return Ok(());
    }
    let catalog = *catalog;
    let latest = unit.require_latest()?;
    let placeholder = snapshot.order;
    reject_schema_conflicts(kv, catalog, latest.order, &changes)?;
    reject_relation_conflicts(kv, catalog, latest.order, &changes)?;

    let mut dropped_schemas = Vec::with_capacity(changes.dropped_schema_ids.len());
    for schema_id in &changes.dropped_schema_ids {
        let mut schema = load_schema_at(kv, catalog, *schema_id, latest.order)?
            .ok_or(CatalogError::NotFound("schema"))?;
        schema.validity.end_order = Some(placeholder);
        dropped_schemas.push(schema);
    }
    let mut created_schemas = changes.created_schemas;
    for schema in &mut created_schemas {
        schema.validity = ValidityWindow::new(placeholder, None);
    }

    let table_replacements = prepare_replacements(placeholder, changes.table_replacements);
    let created_tables = prepare_created_tables(placeholder, changes.created_tables);

    let mut table_drops = Vec::with_capacity(changes.dropped_table_ids.len());
    for table_id in &changes.dropped_table_ids {
        let table = load_current_table_row(kv, catalog, *table_id)?
            .ok_or(CatalogError::NotFound("table"))?;
        table_drops.push(prepare_table_drop(kv, catalog, table, placeholder)?);
    }

    let has_view_changes = !changes.created_views.is_empty()
        || !changes.view_renames.is_empty()
        || !changes.dropped_view_ids.is_empty()
        || !changes.view_comment_changes.is_empty();
    let views = if has_view_changes {
        let current_views = list_views_at(kv, catalog, latest.order)?;
        prepare_view_changes(
            placeholder,
            changes.created_views,
            changes.view_renames,
            &changes.dropped_view_ids,
            changes.view_comment_changes,
            &current_views,
        )?
    } else {
        Default::default()
    };

    let macro_drops = prepare_macro_drops(kv, catalog, latest.order, &changes.dropped_macro_ids)?;
    let created_macros = prepare_created_macros(
        kv,
        catalog,
        latest.order,
        &changes.dropped_macro_ids,
        changes.created_macros,
        placeholder,
    )?;

    if changes.public_schema_changed {
        stage_fdb_next_schema_version(kv, trx, catalog, snapshot)?;
    } else {
        stage_fdb_next_catalog_snapshot_version(kv, trx, catalog)?;
    }
    stage_schemas(kv, trx, catalog, &created_schemas, &dropped_schemas)?;
    // A new or renamed table can take the name of a dropped one.
    for drop in &table_drops {
        stage_drop(kv, trx, catalog, drop)?;
    }
    stage_tables(kv, trx, catalog, &created_tables, &table_replacements)?;
    for table in &created_tables {
        stage_new_table_stats(unit, table)?;
    }
    stage_view_changes(kv, trx, catalog, &views)?;

    stage_macro_changes(kv, trx, catalog, &created_macros, &macro_drops)?;
    unit.mark_changed();
    Ok(())
}

fn stage_schemas(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    created: &[SchemaRow],
    dropped: &[SchemaRow],
) -> CatalogResult<()> {
    for schema in dropped {
        trx.atomic_op(
            &kv.namespaced_key(&schema_object_key(
                catalog,
                schema.schema_id,
                schema.validity.begin_order,
            )),
            &versionstamped_value(&schema.encode(), SchemaRow::END_ORDER_BYTES_OFFSET)?,
            MutationType::SetVersionstampedValue,
        );
    }
    for schema in created {
        trx.atomic_op(
            &kv.versionstamped_key(
                &schema_object_key(catalog, schema.schema_id, schema.validity.begin_order),
                schema_object_key_order_offset(catalog, schema.schema_id),
            )?,
            &schema.encode(),
            MutationType::SetVersionstampedKey,
        );
    }
    if let Some(max_schema_id) = created.iter().map(|schema| schema.schema_id.0).max() {
        stage_fdb_max_catalog_id_watermark(kv, trx, catalog, max_schema_id);
    }
    Ok(())
}

fn stage_tables(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    created: &[TableRow],
    replacements: &[TableVersionReplacement],
) -> CatalogResult<()> {
    for replacement in replacements {
        stage_table_replacement(kv, trx, catalog, replacement)?;
    }
    stage_table_renames(kv, trx, catalog, replacements);
    stage_created_tables(kv, trx, catalog, created)?;
    let max_table_id = created
        .iter()
        .map(|table| table.table_id.0)
        .chain(
            replacements
                .iter()
                .map(|replacement| replacement.table_id.0),
        )
        .max();
    if let Some(max_table_id) = max_table_id {
        stage_fdb_max_catalog_id_watermark(kv, trx, catalog, max_table_id);
    }
    Ok(())
}

/// Ends the previous version of a table and begins the next one, which
/// `stage_table_renames` finds by its name. A previous
/// version that this commit itself began is overwritten instead, because its
/// keys are the same.
pub(crate) fn stage_table_replacement(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    replacement: &TableVersionReplacement,
) -> CatalogResult<()> {
    let TableVersionReplacement {
        table_id,
        previous,
        next,
    } = replacement;
    if previous.validity.begin_order != incomplete_order() {
        trx.atomic_op(
            &kv.namespaced_key(&table_object_key(
                catalog,
                *table_id,
                previous.validity.begin_order,
            )),
            &versionstamped_value(&previous.encode(), TableRow::END_ORDER_BYTES_OFFSET)?,
            MutationType::SetVersionstampedValue,
        );
        stage_table_visibility_end(kv, trx, catalog, previous)?;
    }
    trx.atomic_op(
        &kv.versionstamped_key(
            &table_object_key(catalog, *table_id, next.validity.begin_order),
            table_object_key_order_offset(catalog, *table_id),
        )?,
        &versionstamped_value(&next.encode(), TableRow::BEGIN_ORDER_BYTES_OFFSET)?,
        MutationType::SetVersionstampedKey,
    );
    stage_current_table_row(kv, trx, catalog, next)?;
    stage_table_visibility_begin(kv, trx, catalog, next)
}

fn stage_created_tables(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    created: &[TableRow],
) -> CatalogResult<()> {
    for table in created {
        trx.atomic_op(
            &kv.versionstamped_key(
                &table_object_key(catalog, table.table_id, table.validity.begin_order),
                table_object_key_order_offset(catalog, table.table_id),
            )?,
            &versionstamped_value(&table.encode(), TableRow::BEGIN_ORDER_BYTES_OFFSET)?,
            MutationType::SetVersionstampedKey,
        );
        stage_current_table_name(kv, trx, catalog, table);
        stage_current_table_row(kv, trx, catalog, table)?;
        stage_table_visibility_begin(kv, trx, catalog, table)?;
    }
    if let Some(max_table_id) = created.iter().map(|table| table.table_id.0).max() {
        stage_fdb_max_catalog_id_watermark(kv, trx, catalog, max_table_id);
    }
    Ok(())
}
