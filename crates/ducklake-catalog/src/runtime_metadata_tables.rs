//! Renders the catalog as the rows of DuckLake's metadata tables, so that SQL
//! can inspect what FoundationDB holds. DuckLake itself does not read these.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
};

use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, DataFileId, DataFileRow,
    OrderedCatalogKv, RangeDirection, SchemaId, SchemaRow, SnapshotRow, TableId, TableRow,
    ValidityWindow, ViewRow,
    inline_data::inline_table_prefix,
    maintenance::{
        DeleteFilePhysicalCleanupDecision, delete_file_physical_cleanup_decision,
        row_is_unreachable,
    },
    metadata_settings::MetadataSettingScope,
    runtime_read_context::implicit_main_schema,
    runtime_table_schema_versions::has_schema_change,
    runtime_tabular_payload::{encode_optional_text, encode_text},
    schema_version_state::load_schema_versions_at,
};

/// Marks a path that is relative to the data path of the catalog.
const IN_DATA_PATH: &str = "d:";

/// The rows of one metadata table. A column that the payload leaves out is
/// NULL.
struct MetadataTable {
    payload: String,
    columns: usize,
}

impl MetadataTable {
    fn new(columns: &[&str]) -> Self {
        Self {
            payload: format!("columns\t{}\n", columns.join("\t")),
            columns: columns.len(),
        }
    }

    /// Adds a row of encoded fields, where an empty field is NULL.
    fn push(&mut self, fields: &[Cow<'_, str>]) {
        debug_assert_eq!(fields.len(), self.columns);
        self.payload.push_str("row");
        for field in fields {
            self.payload.push('\t');
            self.payload.push_str(field);
        }
        self.payload.push('\n');
    }
}

fn number(value: u64) -> Cow<'static, str> {
    Cow::Owned(value.to_string())
}

fn optional<T: ToString>(value: Option<T>) -> Cow<'static, str> {
    Cow::Owned(value.map_or_else(String::new, |value| value.to_string()))
}

fn flag(value: bool) -> Cow<'static, str> {
    Cow::Borrowed(if value { "true" } else { "false" })
}

/// Text that the catalog stores in its encoded form.
fn stored(value: &str) -> Cow<'_, str> {
    if value.is_empty() {
        encode_text(value)
    } else {
        Cow::Borrowed(value)
    }
}

/// A stored path without its kind, and whether it is relative.
fn stored_path(path: &str) -> [Cow<'_, str>; 2] {
    match path.strip_prefix(IN_DATA_PATH) {
        Some(relative) => [stored(relative), flag(true)],
        None => [
            Cow::Borrowed(path.split_once(':').map_or(path, |(_, full)| full)),
            flag(false),
        ],
    }
}

/// A path relative to the directory that contains it, as DuckLake stores it.
/// Any other path keeps the kind that tells the caller how to resolve it.
fn path_in<'a>(directory: Option<&str>, path: &'a str) -> [Cow<'a, str>; 2] {
    let relative = directory
        .filter(|directory| !directory.is_empty())
        .and_then(|directory| path.strip_prefix(directory));
    match relative {
        Some(relative) => [stored(relative), flag(true)],
        None => [Cow::Borrowed(path), flag(false)],
    }
}

/// The snapshot that each commit belongs to, also the expired ones.
struct SnapshotNumbers(BTreeMap<CatalogOrderId, u64>);

impl SnapshotNumbers {
    fn load(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<Self> {
        Ok(Self(
            crate::list_all_snapshots(kv, catalog)?
                .into_iter()
                .map(|snapshot| (snapshot.order, snapshot.sequence.0))
                .collect(),
        ))
    }

    /// A commit without a snapshot of its own changed the snapshot before it.
    fn at(&self, order: CatalogOrderId) -> Option<u64> {
        self.0.range(..=order).next_back().map(|(_, id)| *id)
    }

    fn window(&self, validity: ValidityWindow) -> [Cow<'static, str>; 2] {
        [
            optional(self.at(validity.begin_order)),
            optional(validity.end_order.and_then(|order| self.at(order))),
        ]
    }
}

/// Merges the versions of an object into the times at which each of its parts
/// stayed the same, in the order in which they began.
fn spans<V, P: PartialEq>(
    versions: &[V],
    validity: impl Fn(&V) -> ValidityWindow,
    parts: impl Fn(&V) -> Vec<P>,
) -> Vec<(P, ValidityWindow)> {
    let mut finished = Vec::new();
    let mut open: Vec<(P, ValidityWindow)> = Vec::new();
    for version in versions {
        let window = validity(version);
        let mut current = parts(version);
        for (part, mut span) in std::mem::take(&mut open) {
            let is_same = span.end_order == Some(window.begin_order);
            match current.iter().position(|candidate| *candidate == part) {
                Some(position) if is_same => {
                    current.remove(position);
                    span.end_order = window.end_order;
                    open.push((part, span));
                }
                _ => finished.push((part, span)),
            }
        }
        open.extend(current.into_iter().map(|part| (part, window)));
    }
    finished.extend(open);
    finished.sort_by_key(|(_, span)| span.begin_order);
    finished
}

struct TableHistory(BTreeMap<TableId, Vec<TableRow>>);

impl TableHistory {
    fn load(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<Self> {
        let mut tables = BTreeMap::<_, Vec<_>>::new();
        for row in crate::table_store::list_table_rows(kv, catalog)? {
            tables.entry(row.table_id).or_default().push(row);
        }
        for versions in tables.values_mut() {
            versions.sort_by_key(|row| row.validity.begin_order);
        }
        Ok(Self(tables))
    }

    fn spans<P: PartialEq>(
        &self,
        parts: impl Fn(&TableRow) -> Vec<P>,
    ) -> Vec<(TableId, P, ValidityWindow)> {
        let mut result = self
            .0
            .iter()
            .flat_map(|(table_id, versions)| {
                spans(versions, |row| row.validity, &parts)
                    .into_iter()
                    .map(|(part, span)| (*table_id, part, span))
            })
            .collect::<Vec<_>>();
        result.sort_by_key(|(_, _, span)| span.begin_order);
        result
    }

    fn directory(&self, table_id: TableId) -> Option<&str> {
        self.0
            .get(&table_id)
            .and_then(|versions| versions.last())
            .map(|table| table.path.as_str())
    }
}

fn view_history(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<BTreeMap<TableId, Vec<ViewRow>>> {
    let mut views = BTreeMap::<_, Vec<_>>::new();
    for row in crate::view_store::list_view_rows(kv, catalog)? {
        views.entry(row.view_id).or_default().push(row);
    }
    for versions in views.values_mut() {
        versions.sort_by_key(|row: &ViewRow| row.validity.begin_order);
    }
    Ok(views)
}

/// The rows of a metadata table.
pub(crate) fn metadata_table_payload(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    name: &str,
) -> CatalogResult<Vec<u8>> {
    let table = match name {
        "ducklake_metadata" => settings(kv, catalog)?,
        "ducklake_snapshot" => snapshots(kv, catalog)?,
        "ducklake_snapshot_changes" => snapshot_changes(kv, catalog)?,
        "ducklake_schema" => schemas(kv, catalog)?,
        "ducklake_table" => tables(kv, catalog)?,
        "ducklake_view" => views(kv, catalog)?,
        "ducklake_tag" => tags(kv, catalog)?,
        "ducklake_column_tag" => column_tags(kv, catalog)?,
        "ducklake_view_column_tag" => view_column_tags(kv, catalog)?,
        "ducklake_column" => columns(kv, catalog)?,
        "ducklake_schema_versions" => schema_versions(kv, catalog)?,
        "ducklake_inlined_data_tables" => inlined_data_tables(kv, catalog)?,
        "ducklake_partition_info" => partition_info(kv, catalog)?,
        "ducklake_partition_column" => partition_columns(kv, catalog)?,
        "ducklake_sort_info" => sort_info(kv, catalog)?,
        "ducklake_sort_expression" => sort_expressions(kv, catalog)?,
        "ducklake_macro" => macros(kv, catalog)?,
        "ducklake_macro_impl" => macro_implementations(kv, catalog)?,
        "ducklake_macro_parameters" => macro_parameters(kv, catalog)?,
        "ducklake_data_file" => data_files(kv, catalog)?,
        "ducklake_delete_file" => delete_files(kv, catalog)?,
        "ducklake_file_column_stats" => file_column_stats(kv, catalog)?,
        "ducklake_file_partition_value" => file_partition_values(kv, catalog)?,
        "ducklake_files_scheduled_for_deletion" => scheduled_files(kv, catalog)?,
        "ducklake_column_mapping" => column_mappings(kv, catalog)?,
        "ducklake_name_mapping" => name_mappings(kv, catalog)?,
        _ => {
            return Err(CatalogError::Decode(format!(
                "the metadata table {name} cannot be read"
            )));
        }
    };
    Ok(table.payload.into_bytes())
}

fn settings(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&["key", "value", "scope", "scope_id"]);
    for row in crate::list_metadata_settings(kv, catalog)? {
        let (scope, id) = match row.scope {
            MetadataSettingScope::Global => ("", None),
            MetadataSettingScope::Schema(id) => ("schema", Some(id)),
            MetadataSettingScope::Table(id) => ("table", Some(id)),
        };
        out.push(&[
            stored(&row.key),
            stored(&row.value),
            scope.into(),
            optional(id),
        ]);
    }
    Ok(out)
}

fn snapshots(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "snapshot_id",
        "snapshot_time",
        "schema_version",
        "next_catalog_id",
        "next_file_id",
    ]);
    let snapshots = crate::list_snapshots(kv, catalog)?;
    let schema_versions = load_schema_versions_at(
        kv,
        catalog,
        &snapshots.iter().map(|snapshot| snapshot.order).collect(),
    )?;
    let latest = snapshots.last().map(|snapshot| snapshot.order);
    for snapshot in &snapshots {
        // The catalog keeps only the current counters.
        let counters = (Some(snapshot.order) == latest)
            .then(|| {
                crate::runtime_catalog_snapshot::snapshot_watermarks(kv, catalog, snapshot.order)
            })
            .transpose()?;
        out.push(&[
            number(snapshot.sequence.0),
            Cow::Owned(snapshot.created_at_micros.to_string()),
            number(schema_versions.get(&snapshot.order).copied().unwrap_or(0)),
            optional(counters.as_ref().map(|counters| counters.next_catalog_id)),
            optional(counters.as_ref().map(|counters| counters.next_file_id)),
        ]);
    }
    Ok(out)
}

fn snapshot_changes(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "snapshot_id",
        "changes_made",
        "author",
        "commit_message",
        "commit_extra_info",
    ]);
    for snapshot in crate::list_snapshots(kv, catalog)? {
        let long_changes = snapshot
            .changes_stored_apart
            .then(|| crate::snapshot_changes::load_long_changes(kv, catalog, snapshot.order))
            .transpose()?;
        let changes = long_changes.as_ref().or(snapshot.changes_made.as_ref());
        out.push(&[
            number(snapshot.sequence.0),
            Cow::Borrowed(changes.map(String::as_str).unwrap_or_default()),
            Cow::Borrowed(crate::runtime_snapshots::snapshot_author_field(&snapshot)),
            Cow::Borrowed(snapshot.commit_message.as_deref().unwrap_or_default()),
            Cow::Borrowed(snapshot.commit_extra_info.as_deref().unwrap_or_default()),
        ]);
    }
    Ok(out)
}

/// Every version of every schema, with the main schema first.
fn schema_rows(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<Vec<SchemaRow>> {
    let mut rows = crate::schema_store::list_schema_rows(kv, catalog)?;
    let main = implicit_main_schema();
    if rows.iter().all(|row| row.schema_id != main.schema_id) {
        rows.insert(0, main);
    }
    Ok(rows)
}

fn schemas(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "schema_id",
        "schema_uuid",
        "begin_snapshot",
        "end_snapshot",
        "schema_name",
        "path",
        "path_is_relative",
        "parent_schema_id",
    ]);
    let numbers = SnapshotNumbers::load(kv, catalog)?;
    for schema in schema_rows(kv, catalog)? {
        let begin = numbers.at(schema.validity.begin_order).unwrap_or(0);
        let [_, end] = numbers.window(schema.validity);
        let [path, is_relative] = stored_path(&schema.path);
        out.push(&[
            number(schema.schema_id.0),
            stored(&schema.uuid),
            number(begin),
            end,
            stored(&schema.name),
            path,
            is_relative,
            optional(schema.parent_schema_id.map(|id| id.0)),
        ]);
    }
    Ok(out)
}

fn tables(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "table_id",
        "table_uuid",
        "begin_snapshot",
        "end_snapshot",
        "schema_id",
        "table_name",
        "path",
        "path_is_relative",
    ]);
    let numbers = SnapshotNumbers::load(kv, catalog)?;
    let directories = schema_rows(kv, catalog)?
        .into_iter()
        .map(|schema| (schema.schema_id, schema.path))
        .collect::<BTreeMap<_, _>>();
    let parts = |row: &TableRow| {
        vec![(
            row.schema_id,
            row.uuid.clone(),
            row.name.clone(),
            row.path.clone(),
        )]
    };
    for (table_id, (schema_id, uuid, name, path), span) in
        TableHistory::load(kv, catalog)?.spans(parts)
    {
        let [begin, end] = numbers.window(span);
        let directory = directories.get(&schema_id).map(String::as_str);
        let [path, is_relative] = path_in(directory, &path);
        out.push(&[
            number(table_id.0),
            stored(&uuid),
            begin,
            end,
            number(schema_id.0),
            stored(&name),
            path,
            is_relative,
        ]);
    }
    Ok(out)
}

fn views(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "view_id",
        "view_uuid",
        "begin_snapshot",
        "end_snapshot",
        "schema_id",
        "view_name",
        "dialect",
        "sql",
        "column_aliases",
    ]);
    let numbers = SnapshotNumbers::load(kv, catalog)?;
    for versions in view_history(kv, catalog)?.values() {
        let definition = |row: &ViewRow| {
            let mut row = row.clone();
            row.comment = None;
            row.column_comments.clear();
            row.validity = versions[0].validity;
            vec![row]
        };
        for (view, span) in spans(versions, |row| row.validity, definition) {
            let [begin, end] = numbers.window(span);
            let aliases = view
                .column_aliases
                .iter()
                .map(|alias| format!("\"{}\"", alias.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(",");
            out.push(&[
                number(view.view_id.0),
                stored(&view.uuid),
                begin,
                end,
                number(view.schema_id.0),
                stored(&view.name),
                stored(&view.dialect),
                stored(&view.sql),
                stored(&aliases),
            ]);
        }
    }
    Ok(out)
}

fn tags(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "object_id",
        "begin_snapshot",
        "end_snapshot",
        "key",
        "value",
    ]);
    let numbers = SnapshotNumbers::load(kv, catalog)?;
    let mut comments = TableHistory::load(kv, catalog)?
        .spans(|row| row.comment.iter().cloned().collect::<Vec<_>>());
    for (view_id, versions) in view_history(kv, catalog)? {
        let view_comments = spans(
            &versions,
            |row| row.validity,
            |row: &ViewRow| row.comment.iter().cloned().collect::<Vec<_>>(),
        );
        comments.extend(
            view_comments
                .into_iter()
                .map(|(comment, span)| (view_id, comment, span)),
        );
    }
    comments.sort_by_key(|(_, _, span)| span.begin_order);
    for (object_id, comment, span) in comments {
        let [begin, end] = numbers.window(span);
        out.push(&[
            number(object_id.0),
            begin,
            end,
            "comment".into(),
            stored(&comment),
        ]);
    }
    Ok(out)
}

fn column_tags(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "table_id",
        "column_id",
        "begin_snapshot",
        "end_snapshot",
        "key",
        "value",
    ]);
    let numbers = SnapshotNumbers::load(kv, catalog)?;
    let comments = |row: &TableRow| {
        row.columns
            .iter()
            .filter_map(|column| Some((column.column_id, column.comment.clone()?)))
            .collect::<Vec<_>>()
    };
    for (table_id, (column_id, comment), span) in TableHistory::load(kv, catalog)?.spans(comments) {
        let [begin, end] = numbers.window(span);
        out.push(&[
            number(table_id.0),
            number(column_id.0),
            begin,
            end,
            "comment".into(),
            stored(&comment),
        ]);
    }
    Ok(out)
}

fn view_column_tags(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "view_id",
        "column_name",
        "begin_snapshot",
        "end_snapshot",
        "key",
        "value",
    ]);
    let numbers = SnapshotNumbers::load(kv, catalog)?;
    for (view_id, versions) in view_history(kv, catalog)? {
        let comments = |row: &ViewRow| row.column_comments.clone().into_iter().collect::<Vec<_>>();
        for ((column, comment), span) in spans(&versions, |row| row.validity, comments) {
            let [begin, end] = numbers.window(span);
            out.push(&[
                number(view_id.0),
                stored(&column),
                begin,
                end,
                "comment".into(),
                stored(&comment),
            ]);
        }
    }
    Ok(out)
}

fn columns(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "column_id",
        "begin_snapshot",
        "end_snapshot",
        "table_id",
        "column_order",
        "column_name",
        "column_type",
        "initial_default",
        "default_value",
        "nulls_allowed",
        "parent_column",
        "default_value_type",
        "default_value_dialect",
    ]);
    let numbers = SnapshotNumbers::load(kv, catalog)?;
    let definitions = |row: &TableRow| {
        let mut columns = row.columns.clone();
        for column in &mut columns {
            column.comment = None;
            column.created_with_table = false;
        }
        columns
    };
    for (table_id, column, span) in TableHistory::load(kv, catalog)?.spans(definitions) {
        let [begin, end] = numbers.window(span);
        out.push(&[
            number(column.column_id.0),
            begin,
            end,
            number(table_id.0),
            number(column.column_id.0),
            stored(&column.name),
            stored(&column.column_type),
            Cow::Borrowed(column.initial_default.as_deref().unwrap_or_default()),
            Cow::Borrowed(column.default_value.as_deref().unwrap_or("NULL")),
            flag(column.nulls_allowed),
            optional(column.parent_id.map(|id| id.0)),
            stored(&column.default_value_type),
            "duckdb".into(),
        ]);
    }
    Ok(out)
}

fn schema_versions(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&["begin_snapshot", "schema_version", "table_id"]);
    let numbers = SnapshotNumbers::load(kv, catalog)?;
    let mut changes = Vec::new();
    for (table_id, versions) in &TableHistory::load(kv, catalog)?.0 {
        changes.push((versions[0].validity.begin_order, *table_id));
        changes.extend(
            versions
                .windows(2)
                .filter(|pair| has_schema_change(&pair[0], &pair[1]))
                .map(|pair| (pair[1].validity.begin_order, *table_id)),
        );
    }
    changes.sort_unstable();
    let orders = changes.iter().map(|(order, _)| *order).collect();
    let schema_versions = load_schema_versions_at(kv, catalog, &orders)?;
    for (order, table_id) in changes {
        out.push(&[
            optional(numbers.at(order)),
            optional(schema_versions.get(&order)),
            number(table_id.0),
        ]);
    }
    Ok(out)
}

/// The latest inlined table of each table, and the earlier ones that still have
/// rows. A registration by itself stores nothing.
fn inlined_data_tables(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&["table_id", "table_name", "schema_version"]);
    let mut registered = Vec::new();
    for (table_id, mut versions) in TableHistory::load(kv, catalog)?.0 {
        let Some(table) = versions.pop() else {
            continue;
        };
        let is_dropped = table.validity.end_order.is_some();
        let count = table.inlined_data_tables.len();
        for (index, inlined) in table.inlined_data_tables.into_iter().enumerate() {
            registered.push((table_id, inlined, !is_dropped && index + 1 == count));
        }
    }
    let prefixes = registered
        .iter()
        .map(|(table_id, inlined, _)| {
            inline_table_prefix(catalog, *table_id, SchemaId(inlined.schema_version))
        })
        .collect::<Vec<_>>();
    let chunks = kv.scan_prefixes(&prefixes, RangeDirection::Forward, 1)?;
    for ((table_id, inlined, is_current), chunks) in registered.iter().zip(chunks) {
        if *is_current || !chunks.is_empty() {
            out.push(&[
                number(table_id.0),
                stored(&inlined.table_name),
                number(inlined.schema_version),
            ]);
        }
    }
    Ok(out)
}

fn partition_info(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out =
        MetadataTable::new(&["partition_id", "table_id", "begin_snapshot", "end_snapshot"]);
    let numbers = SnapshotNumbers::load(kv, catalog)?;
    let ids = |row: &TableRow| {
        row.partition
            .iter()
            .map(|partition| partition.partition_id)
            .collect::<Vec<_>>()
    };
    for (table_id, partition_id, span) in TableHistory::load(kv, catalog)?.spans(ids) {
        let [begin, end] = numbers.window(span);
        out.push(&[number(partition_id), number(table_id.0), begin, end]);
    }
    Ok(out)
}

fn partition_columns(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "partition_id",
        "table_id",
        "partition_key_index",
        "column_id",
        "transform",
    ]);
    let specs = |row: &TableRow| row.partition.iter().cloned().collect::<Vec<_>>();
    let mut seen = BTreeSet::new();
    for (table_id, partition, _) in TableHistory::load(kv, catalog)?.spans(specs) {
        if !seen.insert((table_id, partition.partition_id)) {
            continue;
        }
        for field in &partition.fields {
            out.push(&[
                number(partition.partition_id),
                number(table_id.0),
                number(field.partition_key_index),
                number(field.column_id.0),
                stored(&field.transform),
            ]);
        }
    }
    Ok(out)
}

fn sort_info(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&["sort_id", "table_id", "begin_snapshot", "end_snapshot"]);
    let numbers = SnapshotNumbers::load(kv, catalog)?;
    let ids = |row: &TableRow| row.sort.iter().map(|sort| sort.sort_id).collect::<Vec<_>>();
    for (table_id, sort_id, span) in TableHistory::load(kv, catalog)?.spans(ids) {
        let [begin, end] = numbers.window(span);
        out.push(&[number(sort_id), number(table_id.0), begin, end]);
    }
    Ok(out)
}

fn sort_expressions(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "sort_id",
        "table_id",
        "sort_key_index",
        "expression",
        "dialect",
        "sort_direction",
        "null_order",
    ]);
    let specs = |row: &TableRow| row.sort.iter().cloned().collect::<Vec<_>>();
    let mut seen = BTreeSet::new();
    for (table_id, sort, _) in TableHistory::load(kv, catalog)?.spans(specs) {
        if !seen.insert((table_id, sort.sort_id)) {
            continue;
        }
        for field in &sort.fields {
            out.push(&[
                number(sort.sort_id),
                number(table_id.0),
                number(field.sort_key_index),
                stored(&field.expression),
                stored(&field.dialect),
                stored(&field.sort_direction),
                stored(&field.null_order),
            ]);
        }
    }
    Ok(out)
}

fn macros(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "schema_id",
        "macro_id",
        "macro_name",
        "begin_snapshot",
        "end_snapshot",
    ]);
    let numbers = SnapshotNumbers::load(kv, catalog)?;
    for row in crate::macro_store::list_macro_rows(kv, catalog)? {
        let [begin, end] = numbers.window(row.validity);
        out.push(&[
            number(row.schema_id.0),
            number(row.macro_id.0),
            stored(&row.name),
            begin,
            end,
        ]);
    }
    Ok(out)
}

fn macro_implementations(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&["macro_id", "impl_id", "dialect", "sql", "type"]);
    for row in crate::macro_store::list_macro_rows(kv, catalog)? {
        for (impl_id, implementation) in (0..).zip(&row.implementations) {
            out.push(&[
                number(row.macro_id.0),
                number(impl_id),
                stored(&implementation.dialect),
                stored(&implementation.sql),
                stored(&implementation.macro_type),
            ]);
        }
    }
    Ok(out)
}

fn macro_parameters(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "macro_id",
        "impl_id",
        "column_id",
        "parameter_name",
        "parameter_type",
        "default_value",
        "default_value_type",
    ]);
    for row in crate::macro_store::list_macro_rows(kv, catalog)? {
        for (impl_id, implementation) in (0..).zip(&row.implementations) {
            for (column_id, parameter) in (0..).zip(&implementation.parameters) {
                out.push(&[
                    number(row.macro_id.0),
                    number(impl_id),
                    number(column_id),
                    stored(&parameter.parameter_name),
                    stored(&parameter.parameter_type),
                    stored(&parameter.default_value),
                    stored(&parameter.default_value_type),
                ]);
            }
        }
    }
    Ok(out)
}

fn data_files(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "data_file_id",
        "table_id",
        "begin_snapshot",
        "end_snapshot",
        "path",
        "path_is_relative",
        "file_format",
        "record_count",
        "file_size_bytes",
        "footer_size",
        "row_id_start",
        "partition_id",
        "encryption_key",
        "mapping_id",
        "partial_max",
    ]);
    let numbers = SnapshotNumbers::load(kv, catalog)?;
    let tables = TableHistory::load(kv, catalog)?;
    for file in ListedFiles::load(kv, catalog)?.data_files.values() {
        let [begin, end] = numbers.window(file.validity);
        let [path, is_relative] = path_in(tables.directory(file.table_id), &file.path);
        out.push(&[
            number(file.data_file_id.0),
            number(file.table_id.0),
            begin,
            end,
            path,
            is_relative,
            "parquet".into(),
            number(file.record_count),
            number(file.file_size_bytes),
            optional(file.footer_size),
            optional(file.row_id_start_known.then_some(file.row_id_start)),
            optional(file.partition_id),
            Cow::Borrowed(&file.encryption_key),
            optional(file.mapping_id),
            optional(file.max_partial_order.and_then(|order| numbers.at(order))),
        ]);
    }
    Ok(out)
}

fn delete_files(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "delete_file_id",
        "table_id",
        "begin_snapshot",
        "end_snapshot",
        "data_file_id",
        "path",
        "path_is_relative",
        "format",
        "delete_count",
        "file_size_bytes",
        "footer_size",
        "encryption_key",
        "partial_max",
    ]);
    let numbers = SnapshotNumbers::load(kv, catalog)?;
    let tables = TableHistory::load(kv, catalog)?;
    let listed = ListedFiles::load(kv, catalog)?;
    let files = crate::data_file_store::list_delete_files(kv, catalog)?;
    for file in &files {
        // The delete files go with their data file.
        let Some(data_file) = listed.data_files.get(&file.data_file_id) else {
            continue;
        };
        if delete_file_physical_cleanup_decision(file, &listed.snapshots)
            == DeleteFilePhysicalCleanupDecision::SafeToRemove
        {
            continue;
        }
        let table_id = data_file.table_id;
        let [begin, end] = numbers.window(file.validity);
        let [path, is_relative] = path_in(tables.directory(table_id), &file.path);
        out.push(&[
            number(file.delete_file_id.0),
            number(table_id.0),
            begin,
            end,
            number(file.data_file_id.0),
            path,
            is_relative,
            file.format.as_str().into(),
            number(file.record_count),
            number(file.file_size_bytes),
            number(file.footer_size),
            Cow::Borrowed(&file.encryption_key),
            optional(file.max_partial_order.and_then(|order| numbers.at(order))),
        ]);
    }
    Ok(out)
}

/// The data files that a retained snapshot reads. The others wait for their
/// deletion, or a merged file answers for them.
struct ListedFiles {
    data_files: BTreeMap<DataFileId, DataFileRow>,
    snapshots: Vec<SnapshotRow>,
}

impl ListedFiles {
    fn load(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<Self> {
        let snapshots = crate::store::load_snapshots(kv, catalog)?;
        let data_files = crate::list_data_files(kv, catalog)?
            .into_iter()
            .filter(|file| !file.replaced && !row_is_unreachable(file, &snapshots))
            .map(|file| (file.data_file_id, file))
            .collect();
        Ok(Self {
            data_files,
            snapshots,
        })
    }
}

fn file_column_stats(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "data_file_id",
        "table_id",
        "column_id",
        "value_count",
        "null_count",
        "min_value",
        "max_value",
        "contains_nan",
        "extra_stats",
        "min_is_exact",
        "max_is_exact",
    ]);
    let listed = ListedFiles::load(kv, catalog)?;
    let mut rows = crate::list_file_column_stats(kv, catalog)?;
    // Readers never see a bound of the type that a column had before.
    crate::retyped_file_bounds::restate_retyped_file_bounds(kv, catalog, &mut rows)?;
    for row in rows {
        if !listed.data_files.contains_key(&row.data_file_id) {
            continue;
        }
        out.push(&[
            number(row.data_file_id.0),
            number(row.table_id.0),
            number(row.column_id.0),
            optional(row.value_count),
            optional(row.known_null_count()),
            encode_optional_text(row.min_value.as_deref()),
            encode_optional_text(row.max_value.as_deref()),
            optional(row.contains_nan),
            encode_optional_text(row.extra_stats.as_deref()),
            optional(row.min_value.as_ref().map(|_| row.exact_bounds.min)),
            optional(row.max_value.as_ref().map(|_| row.exact_bounds.max)),
        ]);
    }
    Ok(out)
}

fn file_partition_values(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "data_file_id",
        "table_id",
        "partition_key_index",
        "partition_value",
    ]);
    let listed = ListedFiles::load(kv, catalog)?;
    for row in crate::list_file_partition_values(kv, catalog)? {
        if !listed.data_files.contains_key(&row.data_file_id) {
            continue;
        }
        out.push(&[
            number(row.data_file_id.0),
            number(row.table_id.0),
            number(row.partition_key_index.0.into()),
            Cow::Borrowed(&row.partition_value),
        ]);
    }
    Ok(out)
}

fn scheduled_files(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out =
        MetadataTable::new(&["data_file_id", "path", "path_is_relative", "schedule_start"]);
    let files = crate::maintenance::list_removable_files(kv, catalog)?;
    let data_files = files.data_files.iter().map(|removable| {
        let file = &removable.file;
        (
            file.data_file_id.0,
            &file.path,
            removable.unused_since_micros,
        )
    });
    let delete_files = files.delete_files.iter().map(|removable| {
        let file = &removable.file.delete_file;
        (
            file.delete_file_id.0,
            &file.path,
            removable.unused_since_micros,
        )
    });
    let mut scheduled = data_files.chain(delete_files).collect::<Vec<_>>();
    scheduled.sort_unstable();
    for (id, path, since) in scheduled {
        let [path, is_relative] = stored_path(path);
        out.push(&[number(id), path, is_relative, Cow::Owned(since.to_string())]);
    }
    Ok(out)
}

fn column_mappings(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&["mapping_id", "table_id", "type"]);
    for row in crate::list_column_mappings(kv, catalog, None)? {
        out.push(&[
            number(row.mapping_id),
            number(row.table_id.0),
            stored(&row.mapping_type),
        ]);
    }
    Ok(out)
}

fn name_mappings(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<MetadataTable> {
    let mut out = MetadataTable::new(&[
        "mapping_id",
        "column_id",
        "source_name",
        "target_field_id",
        "parent_column",
        "is_partition",
    ]);
    for row in crate::list_column_mappings(kv, catalog, None)? {
        for column in &row.columns {
            out.push(&[
                number(row.mapping_id),
                number(column.column_id.0),
                stored(&column.source_name),
                number(column.target_field_id),
                optional(column.parent_column),
                flag(column.is_partition),
            ]);
        }
    }
    Ok(out)
}

#[cfg(test)]
#[path = "runtime_metadata_tables_tests.rs"]
mod runtime_metadata_tables_tests;
