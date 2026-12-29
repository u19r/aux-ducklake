use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use crate::{
    CatalogId, CatalogOrderId, CatalogOrderKind, CatalogResult, DataFileChangeKind,
    DuckLakeSnapshotId, InlineRowChangeKind, MacroRow, OrderedCatalogKv, RangeDirection,
    RawSnapshotSequence, SchemaRow, SnapshotRow, TableRow, ViewRow,
    inline_data::inline_file_deletion_changed_table_ids_at,
    keys::{
        inline_table_change_order_prefix, order_delete_file_change_prefix,
        order_delete_file_change_scan_end, order_delete_file_change_scan_start, prefix_end,
        snapshot_data_file_change_prefix, snapshot_key, snapshot_prefix, snapshot_timestamp_key,
    },
    latest_snapshot, list_all_snapshots, list_snapshots, list_snapshots_older_than,
    macro_store::list_macro_rows,
    runtime_catalog_snapshot::snapshot_watermarks,
    schema_store::{list_schema_rows, load_schema_at},
    schema_version_state::{load_schema_version_at, load_schema_versions_at},
    snapshot_changes::load_long_changes,
    snapshot_operations::{SnapshotOperationKind, snapshot_operation_table_ids_at},
    table_store::list_table_rows,
    view_store::list_view_rows,
};

const EMPTY_SNAPSHOT_STRING_FIELD: &str = "\\0";

pub fn snapshot_schema_version(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    order: CatalogOrderId,
) -> CatalogResult<u64> {
    load_schema_version_at(kv, catalog, order)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum SchemaVersionSnapshotScope {
    All,
    Active,
}

pub(crate) fn snapshot_schema_versions_by_order(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    scope: SchemaVersionSnapshotScope,
) -> CatalogResult<SharedOrderMap> {
    let Some(latest) = latest_snapshot(kv, catalog)? else {
        return Ok(SharedOrderMap::new(BTreeMap::new()));
    };
    let orders = scope.fetch_orders(kv, catalog, latest.order.kind())?;
    Ok(SharedOrderMap::new(load_schema_versions_at(
        kv, catalog, &orders,
    )?))
}

impl SchemaVersionSnapshotScope {
    fn fetch_orders(
        self,
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        kind: CatalogOrderKind,
    ) -> CatalogResult<BTreeSet<CatalogOrderId>> {
        match self {
            Self::All => Ok(list_all_snapshots(kv, catalog)?
                .into_iter()
                .map(|snapshot| snapshot.order)
                .collect()),
            Self::Active => kv
                .scan_prefix(
                    &crate::keys::snapshot_timestamp_prefix(catalog),
                    RangeDirection::Forward,
                    usize::MAX,
                )?
                .into_iter()
                .map(|item| {
                    crate::keys::decode_snapshot_timestamp_key(catalog, &item.key)
                        .map(|(_, order)| CatalogOrderId::from_bytes(kind, order.as_bytes()))
                })
                .collect(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct SharedOrderMap {
    inner: Arc<BTreeMap<CatalogOrderId, u64>>,
}

impl SharedOrderMap {
    fn new(inner: BTreeMap<CatalogOrderId, u64>) -> Self {
        Self {
            inner: Arc::new(inner),
        }
    }

    pub(crate) fn get(&self, order: &CatalogOrderId) -> Option<&u64> {
        self.as_ref().get(order)
    }

    pub(crate) fn as_ref(&self) -> &BTreeMap<CatalogOrderId, u64> {
        &self.inner
    }
}

#[derive(Clone)]
pub(crate) struct ListSnapshotsPayload {
    pub(crate) older_than_micros: Option<i64>,
    pub(crate) requested_ducklake_ids: Option<Vec<DuckLakeSnapshotId>>,
    pub(crate) protect_latest: bool,
}

pub(crate) fn list_snapshots_payload(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    payload: ListSnapshotsPayload,
) -> CatalogResult<Vec<u8>> {
    let snapshots = selected_snapshots(kv, catalog, payload)?;
    let schema_versions = load_schema_versions_at(
        kv,
        catalog,
        &snapshots.iter().map(|snapshot| snapshot.order).collect(),
    )?;
    let changes = SnapshotChanges::load(kv, catalog, &snapshots)?;
    let next_file_id = snapshots
        .last()
        .map(|snapshot| snapshot_watermarks(kv, catalog, snapshot.order))
        .transpose()?
        .map_or(0, |watermarks| watermarks.next_file_id);
    let mut out = format!("snapshot_count={}\n", snapshots.len());
    for snapshot in &snapshots {
        let schema_version = schema_versions.get(&snapshot.order).copied().unwrap_or(0);
        let changes_made = changes.text(kv, catalog, snapshot)?;
        push_snapshot(
            &mut out,
            snapshot,
            schema_version,
            next_file_id,
            &changes_made,
        );
    }
    Ok(out.into_bytes())
}

pub(crate) fn snapshot_changes_after_payload(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    base_public_snapshot_id: DuckLakeSnapshotId,
) -> CatalogResult<Vec<u8>> {
    let snapshots = snapshots_after(kv, catalog, base_public_snapshot_id)?;
    let source = SnapshotChanges::load(kv, catalog, &snapshots)?;
    let mut changes = Vec::new();
    for snapshot in &snapshots {
        let changes_made = source.text(kv, catalog, snapshot)?;
        if !changes_made.is_empty() {
            changes.push(changes_made);
        }
    }
    Ok(format!("changes_made={}\n", changes.join(",")).into_bytes())
}

/// The commits after a snapshot, also those whose snapshot expired since.
fn snapshots_after(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    base: DuckLakeSnapshotId,
) -> CatalogResult<Vec<SnapshotRow>> {
    let base = crate::snapshot_by_raw_sequence(kv, catalog, RawSnapshotSequence(base.0))?
        .ok_or(crate::CatalogError::NotFound("base snapshot"))?;
    kv.scan_range(
        &prefix_end(&snapshot_key(catalog, base.order)),
        &prefix_end(&snapshot_prefix(catalog)),
        RangeDirection::Forward,
        usize::MAX,
    )?
    .iter()
    .map(|item| crate::store::decode_snapshot_item(catalog, &item.key, &item.value))
    .collect()
}

/// The snapshot with this id, unless it has expired.
pub fn snapshot_by_public_sequence(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    snapshot_id: DuckLakeSnapshotId,
) -> CatalogResult<Option<SnapshotRow>> {
    if let Some(latest) = latest_snapshot(kv, catalog)?
        && latest.sequence.0 == snapshot_id.0
    {
        return Ok(Some(latest));
    }
    let sequence = RawSnapshotSequence(snapshot_id.0);
    let Some(snapshot) = crate::snapshot_by_raw_sequence(kv, catalog, sequence)? else {
        return Ok(None);
    };
    // commits still resolve an expired snapshot, but nothing can read it any
    // more
    let is_listed = kv
        .get(&snapshot_timestamp_key(
            catalog,
            snapshot.created_at_micros,
            snapshot.order,
        ))?
        .is_some();
    Ok(is_listed.then_some(snapshot))
}

pub fn next_public_snapshot_sequence(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<DuckLakeSnapshotId> {
    Ok(
        latest_snapshot(kv, catalog)?.map_or(DuckLakeSnapshotId(0), |snapshot| {
            DuckLakeSnapshotId(snapshot.sequence.next().0)
        }),
    )
}

fn selected_snapshots(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    payload: ListSnapshotsPayload,
) -> CatalogResult<Vec<SnapshotRow>> {
    let mut snapshots = if let Some(older_than_micros) = payload.older_than_micros {
        list_snapshots_older_than(kv, catalog, older_than_micros)?
    } else {
        list_snapshots(kv, catalog)?
    };
    if let Some(requested) = payload.requested_ducklake_ids {
        let requested = requested
            .into_iter()
            .map(|id| RawSnapshotSequence(id.0))
            .collect::<BTreeSet<_>>();
        snapshots.retain(|snapshot| requested.contains(&snapshot.sequence));
    }
    if payload.protect_latest
        && let Some(latest) = latest_snapshot(kv, catalog)?
    {
        snapshots.retain(|snapshot| snapshot.sequence != latest.sequence);
    }
    Ok(snapshots)
}

/// Finds the changes of listed snapshots. Only a commit through the Rust API
/// needs the catalog history, from which its changes are derived.
struct SnapshotChanges {
    history: Option<SnapshotHistory>,
}

struct SnapshotHistory {
    schemas: Vec<SchemaRow>,
    tables: Vec<TableRow>,
    views: Vec<ViewRow>,
    macros: Vec<MacroRow>,
}

impl SnapshotChanges {
    fn load<'a>(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        snapshots: impl IntoIterator<Item = &'a SnapshotRow>,
    ) -> CatalogResult<Self> {
        let is_derived = snapshots
            .into_iter()
            .any(|snapshot| snapshot.changes_made.is_none() && !snapshot.changes_stored_apart);
        Ok(Self {
            history: is_derived
                .then(|| SnapshotHistory::load(kv, catalog))
                .transpose()?,
        })
    }

    fn text(
        &self,
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        snapshot: &SnapshotRow,
    ) -> CatalogResult<String> {
        if let Some(changes_made) = &snapshot.changes_made {
            return Ok(changes_made.clone());
        }
        if snapshot.changes_stored_apart {
            return load_long_changes(kv, catalog, snapshot.order);
        }
        let Some(history) = &self.history else {
            return Err(crate::CatalogError::Decode(format!(
                "snapshot {} has no recorded changes",
                snapshot.sequence
            )));
        };
        let changes_made = history.changes_at(kv, catalog, snapshot.order)?;
        if changes_made.is_empty() && snapshot.sequence == RawSnapshotSequence::initial() {
            return Ok("created_schema:\"main\"".to_owned());
        }
        Ok(changes_made)
    }
}

impl SnapshotHistory {
    fn load(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<Self> {
        Ok(Self {
            schemas: list_schema_rows(kv, catalog)?,
            tables: list_table_rows(kv, catalog)?,
            views: list_view_rows(kv, catalog)?,
            macros: list_macro_rows(kv, catalog)?,
        })
    }

    fn changes_at(
        &self,
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        order: CatalogOrderId,
    ) -> CatalogResult<String> {
        let metadata = SnapshotMetadataChangeIndex::new(
            &self.schemas,
            &self.tables,
            &self.views,
            &self.macros,
        );
        let facts = SnapshotChangeFacts::load(kv, catalog, order)?;
        snapshot_changes_made_from_facts(kv, catalog, order, &metadata, facts)
    }
}

fn push_snapshot(
    out: &mut String,
    snapshot: &SnapshotRow,
    schema_version: u64,
    next_file_id: u64,
    changes_made: &str,
) {
    out.push_str(&format!(
        "snapshot\t{}\t{}\t{schema_version}\t{next_file_id}\t{changes_made}\t{}\t{}",
        snapshot.sequence.0,
        snapshot.created_at_micros,
        snapshot_author_field(snapshot),
        snapshot_optional_field(snapshot.commit_message.as_deref())
    ));
    if let Some(commit_extra_info) = snapshot.commit_extra_info.as_deref() {
        out.push('\t');
        out.push_str(snapshot_string_field(commit_extra_info));
    }
    out.push('\n');
}

pub(crate) fn snapshot_author_field(snapshot: &SnapshotRow) -> &str {
    if snapshot.created_by == "aux-ducklake" {
        ""
    } else {
        snapshot_string_field(snapshot.created_by.as_str())
    }
}

fn snapshot_optional_field(value: Option<&str>) -> &str {
    value.map_or("", snapshot_string_field)
}

fn snapshot_string_field(value: &str) -> &str {
    if value.is_empty() {
        EMPTY_SNAPSHOT_STRING_FIELD
    } else {
        value
    }
}

#[derive(Clone, Copy)]
enum MetadataEvent<'a, T> {
    Begin(&'a T),
    End(&'a T),
}

struct SnapshotMetadataChangeIndex<'a> {
    schemas: BTreeMap<CatalogOrderId, Vec<MetadataEvent<'a, SchemaRow>>>,
    tables: BTreeMap<CatalogOrderId, Vec<MetadataEvent<'a, TableRow>>>,
    table_begins: BTreeMap<(CatalogOrderId, crate::TableId), &'a TableRow>,
    table_ends: BTreeMap<(CatalogOrderId, crate::TableId), &'a TableRow>,
    views: BTreeMap<CatalogOrderId, Vec<MetadataEvent<'a, ViewRow>>>,
    view_begins: BTreeMap<(CatalogOrderId, crate::TableId), &'a ViewRow>,
    macros: BTreeMap<CatalogOrderId, Vec<MetadataEvent<'a, MacroRow>>>,
}

impl<'a> SnapshotMetadataChangeIndex<'a> {
    fn new(
        schemas: &'a [SchemaRow],
        tables: &'a [TableRow],
        views: &'a [ViewRow],
        macros: &'a [MacroRow],
    ) -> Self {
        let mut index = Self {
            schemas: BTreeMap::new(),
            tables: BTreeMap::new(),
            table_begins: BTreeMap::new(),
            table_ends: BTreeMap::new(),
            views: BTreeMap::new(),
            view_begins: BTreeMap::new(),
            macros: BTreeMap::new(),
        };
        for schema in schemas {
            index
                .schemas
                .entry(schema.validity.begin_order)
                .or_default()
                .push(MetadataEvent::Begin(schema));
            if let Some(order) = schema.validity.end_order {
                index
                    .schemas
                    .entry(order)
                    .or_default()
                    .push(MetadataEvent::End(schema));
            }
        }
        for table in tables {
            index
                .tables
                .entry(table.validity.begin_order)
                .or_default()
                .push(MetadataEvent::Begin(table));
            index
                .table_begins
                .insert((table.validity.begin_order, table.table_id), table);
            if let Some(order) = table.validity.end_order {
                index
                    .tables
                    .entry(order)
                    .or_default()
                    .push(MetadataEvent::End(table));
                index.table_ends.insert((order, table.table_id), table);
            }
        }
        for view in views {
            index
                .views
                .entry(view.validity.begin_order)
                .or_default()
                .push(MetadataEvent::Begin(view));
            index
                .view_begins
                .insert((view.validity.begin_order, view.view_id), view);
            if let Some(order) = view.validity.end_order {
                index
                    .views
                    .entry(order)
                    .or_default()
                    .push(MetadataEvent::End(view));
            }
        }
        for macro_row in macros {
            index
                .macros
                .entry(macro_row.validity.begin_order)
                .or_default()
                .push(MetadataEvent::Begin(macro_row));
            if let Some(order) = macro_row.validity.end_order {
                index
                    .macros
                    .entry(order)
                    .or_default()
                    .push(MetadataEvent::End(macro_row));
            }
        }
        index
    }

    fn changes_at(
        &self,
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        order: CatalogOrderId,
    ) -> CatalogResult<Vec<String>> {
        let mut changes = Vec::new();
        for event in self.schemas.get(&order).into_iter().flatten() {
            match event {
                MetadataEvent::Begin(schema) => {
                    changes.push(format!("created_schema:{}", quoted_value(&schema.name)));
                }
                MetadataEvent::End(schema) => {
                    changes.push(format!("dropped_schema:{}", schema.schema_id.0));
                }
            }
        }

        let table_events = self.tables.get(&order).map_or(&[][..], Vec::as_slice);
        let altered_tables = table_events
            .iter()
            .filter_map(|event| match event {
                MetadataEvent::End(table) => self
                    .table_begins
                    .get(&(order, table.table_id))
                    .filter(|next| !table.same_user_visible_schema_as(next))
                    .map(|_| table.table_id),
                MetadataEvent::Begin(_) => None,
            })
            .collect::<BTreeSet<_>>();
        let renamed_tables = table_events
            .iter()
            .filter_map(|event| match event {
                MetadataEvent::Begin(table) => self
                    .table_ends
                    .get(&(order, table.table_id))
                    .filter(|previous| {
                        previous.name != table.name || previous.schema_id != table.schema_id
                    })
                    .map(|_| table.table_id),
                MetadataEvent::End(_) => None,
            })
            .collect::<BTreeSet<_>>();
        for event in table_events {
            match event {
                MetadataEvent::Begin(table) => {
                    if self
                        .table_ends
                        .get(&(order, table.table_id))
                        .is_some_and(|previous| previous.same_user_visible_schema_as(table))
                    {
                        continue;
                    }
                    if altered_tables.contains(&table.table_id)
                        && !renamed_tables.contains(&table.table_id)
                    {
                        continue;
                    }
                    let schema_name = schema_name_at(kv, catalog, table.schema_id, order)?;
                    changes.push(format!(
                        "created_table:{}.{}",
                        quoted_value(&schema_name),
                        quoted_value(&table.name)
                    ));
                    if !renamed_tables.contains(&table.table_id)
                        && (table.partition.is_some() || table.sort.is_some())
                    {
                        changes.push(format!("altered_table:{}", table.table_id.0));
                    }
                }
                MetadataEvent::End(table) => {
                    if altered_tables.contains(&table.table_id) {
                        changes.push(format!("altered_table:{}", table.table_id.0));
                    } else if self
                        .table_begins
                        .get(&(order, table.table_id))
                        .is_some_and(|next| table.same_user_visible_schema_as(next))
                    {
                        continue;
                    } else {
                        changes.push(format!("dropped_table:{}", table.table_id.0));
                    }
                }
            }
        }

        let view_events = self.views.get(&order).map_or(&[][..], Vec::as_slice);
        let altered_views = view_events
            .iter()
            .filter_map(|event| match event {
                MetadataEvent::End(view)
                    if self.view_begins.contains_key(&(order, view.view_id)) =>
                {
                    Some(view.view_id)
                }
                MetadataEvent::Begin(_) | MetadataEvent::End(_) => None,
            })
            .collect::<BTreeSet<_>>();
        for event in view_events {
            match event {
                MetadataEvent::Begin(view) => {
                    if altered_views.contains(&view.view_id) {
                        continue;
                    }
                    let schema_name = schema_name_at(kv, catalog, view.schema_id, order)?;
                    changes.push(format!(
                        "created_view:{}.{}",
                        quoted_value(&schema_name),
                        quoted_value(&view.name)
                    ));
                }
                MetadataEvent::End(view) => {
                    if altered_views.contains(&view.view_id) {
                        changes.push(format!("altered_view:{}", view.view_id.0));
                    } else {
                        changes.push(format!("dropped_view:{}", view.view_id.0));
                    }
                }
            }
        }

        for event in self.macros.get(&order).into_iter().flatten() {
            let (macro_row, prefix) = match event {
                MetadataEvent::Begin(macro_row) => {
                    let prefix = if macro_row
                        .implementations
                        .iter()
                        .any(|implementation| implementation.macro_type == "table")
                    {
                        "created_table_macro"
                    } else {
                        "created_scalar_macro"
                    };
                    (macro_row, prefix)
                }
                MetadataEvent::End(macro_row) => {
                    let prefix = if macro_row
                        .implementations
                        .iter()
                        .any(|implementation| implementation.macro_type == "table")
                    {
                        "dropped_table_macro"
                    } else {
                        "dropped_scalar_macro"
                    };
                    changes.push(format!("{prefix}:{}", macro_row.macro_id.0));
                    continue;
                }
            };
            let schema_name = schema_name_at(kv, catalog, macro_row.schema_id, order)?;
            changes.push(format!(
                "{prefix}:{}.{}",
                quoted_value(&schema_name),
                quoted_value(&macro_row.name)
            ));
        }
        Ok(changes)
    }
}

pub fn snapshot_changes_made(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    order: CatalogOrderId,
) -> CatalogResult<String> {
    SnapshotHistory::load(kv, catalog)?.changes_at(kv, catalog, order)
}

struct SnapshotChangeFacts {
    data_file_changes: Vec<SnapshotDataFileChange>,
    delete_marked: BTreeSet<crate::TableId>,
    inlined_inserted: BTreeSet<crate::TableId>,
    inlined_deleted: BTreeSet<crate::TableId>,
    inline_file_deleted: BTreeSet<crate::TableId>,
    flushed_inlined: BTreeSet<crate::TableId>,
    explicit_rewrite_deletes: BTreeSet<crate::TableId>,
    explicit_merges: BTreeSet<crate::TableId>,
}

impl SnapshotChangeFacts {
    fn load(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        order: CatalogOrderId,
    ) -> CatalogResult<Self> {
        Ok(Self {
            data_file_changes: snapshot_data_file_changes_at(kv, catalog, order)?,
            delete_marked: snapshot_delete_file_changed_table_ids_at(kv, catalog, order)?,
            inlined_inserted: snapshot_inline_row_changed_table_ids_at(
                kv,
                catalog,
                order,
                InlineRowChangeKind::Inserted,
            )?,
            inlined_deleted: snapshot_inline_row_changed_table_ids_at(
                kv,
                catalog,
                order,
                InlineRowChangeKind::Deleted,
            )?,
            inline_file_deleted: inline_file_deletion_changed_table_ids_at(kv, catalog, order)?,
            flushed_inlined: snapshot_flushed_inline_table_ids_at(kv, catalog, order)?,
            explicit_rewrite_deletes: snapshot_operation_table_ids_at(
                kv,
                catalog,
                order,
                SnapshotOperationKind::RewriteDelete,
            )?,
            explicit_merges: snapshot_operation_table_ids_at(
                kv,
                catalog,
                order,
                SnapshotOperationKind::MergeAdjacent,
            )?,
        })
    }
}

fn snapshot_changes_made_from_facts(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    order: CatalogOrderId,
    metadata: &SnapshotMetadataChangeIndex<'_>,
    facts: SnapshotChangeFacts,
) -> CatalogResult<String> {
    let mut added = BTreeSet::new();
    let mut removed = BTreeSet::new();
    for change in &facts.data_file_changes {
        match change.kind {
            DataFileChangeKind::Added => {
                added.insert(change.table_id);
            }
            DataFileChangeKind::Removed => {
                removed.insert(change.table_id);
            }
        }
    }
    let mut delete_marked = facts.delete_marked;
    let flushed_inlined = facts
        .flushed_inlined
        .intersection(&added)
        .copied()
        .collect::<BTreeSet<_>>();
    let rewrite_deletes = facts.explicit_rewrite_deletes;
    let merge_adjacent = facts.explicit_merges;
    let rewrites = rewrite_deletes
        .union(&merge_adjacent)
        .copied()
        .collect::<BTreeSet<_>>();
    let inserted = added
        .difference(&rewrites)
        .copied()
        .filter(|table_id| !flushed_inlined.contains(table_id))
        .collect::<BTreeSet<_>>();
    let deleted = removed
        .difference(&rewrites)
        .copied()
        .collect::<BTreeSet<_>>();
    delete_marked.extend(deleted);
    delete_marked = delete_marked
        .difference(&rewrite_deletes)
        .copied()
        .collect::<BTreeSet<_>>();
    let mut changes = metadata.changes_at(kv, catalog, order)?;
    changes.extend(
        facts
            .inlined_inserted
            .into_iter()
            .map(|table_id| format!("inlined_insert:{}", table_id.0)),
    );
    changes.extend(
        facts
            .inlined_deleted
            .into_iter()
            .chain(facts.inline_file_deleted)
            .map(|table_id| format!("inlined_delete:{}", table_id.0)),
    );
    changes.extend(
        flushed_inlined
            .into_iter()
            .map(|table_id| format!("flushed_inlined:{}", table_id.0)),
    );
    changes.extend(
        inserted
            .into_iter()
            .map(|table_id| format!("inserted_into_table:{}", table_id.0)),
    );
    changes.extend(
        delete_marked
            .into_iter()
            .map(|table_id| format!("deleted_from_table:{}", table_id.0)),
    );
    changes.extend(
        merge_adjacent
            .into_iter()
            .map(|table_id| format!("merge_adjacent:{}", table_id.0)),
    );
    changes.extend(
        rewrite_deletes
            .into_iter()
            .map(|table_id| format!("rewrite_delete:{}", table_id.0)),
    );
    Ok(changes.join(","))
}

fn snapshot_inline_row_changed_table_ids_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    order: CatalogOrderId,
    kind: InlineRowChangeKind,
) -> CatalogResult<BTreeSet<crate::TableId>> {
    let prefix = inline_table_change_order_prefix(catalog, order, kind);
    kv.scan_prefix(&prefix, RangeDirection::Forward, usize::MAX)?
        .iter()
        .map(|item| {
            item.key[prefix.len()..]
                .try_into()
                .map(|table_id| crate::TableId(u64::from_be_bytes(table_id)))
                .map_err(|_| {
                    crate::CatalogError::InvalidKey(
                        "inline table change has an invalid table id".to_owned(),
                    )
                })
        })
        .collect()
}

fn snapshot_flushed_inline_table_ids_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    order: CatalogOrderId,
) -> CatalogResult<BTreeSet<crate::TableId>> {
    snapshot_operation_table_ids_at(kv, catalog, order, SnapshotOperationKind::InlineFlush)
}

fn schema_name_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    schema_id: crate::SchemaId,
    order: CatalogOrderId,
) -> CatalogResult<String> {
    if schema_id.0 == 0 {
        return Ok("main".to_owned());
    }
    let schema_name = load_schema_at(kv, catalog, schema_id, order)?
        .map(|schema| schema.name)
        .unwrap_or_else(|| schema_id.0.to_string());
    Ok(schema_name)
}

fn quoted_value(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

fn snapshot_delete_file_changed_table_ids_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    order: CatalogOrderId,
) -> CatalogResult<BTreeSet<crate::TableId>> {
    let prefix = order_delete_file_change_prefix(catalog);
    let mut tables = BTreeSet::new();
    for item in kv.scan_range(
        &order_delete_file_change_scan_start(catalog, order),
        &order_delete_file_change_scan_end(catalog, order),
        RangeDirection::Forward,
        usize::MAX,
    )? {
        let (change_order, table_id) =
            decode_order_delete_file_change_key(&prefix, &item.key, order.kind())?;
        if change_order != order {
            continue;
        }
        tables.insert(table_id);
    }
    Ok(tables)
}

fn decode_order_delete_file_change_key(
    prefix: &[u8],
    key: &[u8],
    order_kind: CatalogOrderKind,
) -> CatalogResult<(CatalogOrderId, crate::TableId)> {
    let Some(tail) = key.strip_prefix(prefix) else {
        return Err(crate::CatalogError::InvalidKey(
            "order delete-file change key has wrong prefix".to_owned(),
        ));
    };
    let order_end = CatalogOrderId::LEN;
    let table_start = order_end + 1;
    let table_end = table_start + 8;
    let expected_len = table_end + 1 + 8;
    if tail.len() != expected_len {
        return Err(crate::CatalogError::InvalidKey(format!(
            "order delete-file change key tail must be {expected_len} bytes, got {}",
            tail.len()
        )));
    }
    if tail[order_end] != b'/' || tail[table_end] != b'/' {
        return Err(crate::CatalogError::InvalidKey(
            "order delete-file change key separator is invalid".to_owned(),
        ));
    }
    let order = CatalogOrderId::from_bytes(
        order_kind,
        tail[..order_end].try_into().map_err(|_| {
            crate::CatalogError::InvalidKey("delete change order is truncated".to_owned())
        })?,
    );
    let table_id = crate::TableId(u64::from_be_bytes(
        tail[table_start..table_end].try_into().map_err(|_| {
            crate::CatalogError::InvalidKey("delete change table id is truncated".to_owned())
        })?,
    ));
    Ok((order, table_id))
}

#[derive(Clone)]
pub(crate) struct SnapshotDataFileChange {
    pub(crate) table_id: crate::TableId,
    pub(crate) kind: DataFileChangeKind,
    pub(crate) data_file_id: crate::DataFileId,
}

pub(crate) fn snapshot_data_file_changes_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    order: CatalogOrderId,
) -> CatalogResult<Vec<SnapshotDataFileChange>> {
    let prefix = snapshot_data_file_change_prefix(catalog);
    let mut start = prefix.clone();
    start.extend_from_slice(&order.as_bytes());
    let mut end = start.clone();
    end.push(0xff);
    kv.scan_range(&start, &end, RangeDirection::Forward, usize::MAX)?
        .into_iter()
        .map(|item| decode_snapshot_data_file_change_key(&prefix, &item.key, order.kind()))
        .collect()
}

pub(crate) fn decode_snapshot_data_file_change_key(
    prefix: &[u8],
    key: &[u8],
    order_kind: CatalogOrderKind,
) -> CatalogResult<SnapshotDataFileChange> {
    let Some(tail) = key.strip_prefix(prefix) else {
        return Err(crate::CatalogError::InvalidKey(
            "snapshot data-file change key has wrong prefix".to_owned(),
        ));
    };
    let expected_len = CatalogOrderId::LEN + 1 + 8 + 1 + 1 + 1 + 8;
    if tail.len() != expected_len {
        return Err(crate::CatalogError::InvalidKey(format!(
            "snapshot data-file change key tail must be {expected_len} bytes, got {}",
            tail.len()
        )));
    }

    let order_end = CatalogOrderId::LEN;
    let table_start = order_end + 1;
    let table_end = table_start + 8;
    let kind_index = table_end + 1;
    if tail[order_end] != b'/' || tail[table_end] != b'/' || tail[kind_index + 1] != b'/' {
        return Err(crate::CatalogError::InvalidKey(
            "snapshot data-file change key separators are invalid".to_owned(),
        ));
    }

    let _order = CatalogOrderId::from_bytes(
        order_kind,
        tail[..order_end]
            .try_into()
            .map_err(|_| crate::CatalogError::InvalidKey("change order is truncated".to_owned()))?,
    );
    let table_id = crate::TableId(u64::from_be_bytes(
        tail[table_start..table_end]
            .try_into()
            .map_err(|_| crate::CatalogError::InvalidKey("table id is truncated".to_owned()))?,
    ));
    let data_file_start = kind_index + 2;
    let data_file_id = crate::DataFileId(u64::from_be_bytes(
        tail[data_file_start..]
            .try_into()
            .map_err(|_| crate::CatalogError::InvalidKey("data file id is truncated".to_owned()))?,
    ));
    Ok(SnapshotDataFileChange {
        table_id,
        kind: DataFileChangeKind::from_code(tail[kind_index])?,
        data_file_id,
    })
}

#[cfg(test)]
#[path = "runtime_snapshots_tests.rs"]
mod runtime_snapshots_tests;
