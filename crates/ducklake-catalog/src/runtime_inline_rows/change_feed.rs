use std::collections::BTreeSet;

use crate::{
    CatalogId, CatalogOrderId, CatalogResult, InlineRowChangeKind, OrderedCatalogKv,
    inline_column_types::inline_columns_payload,
    inline_data::InlineTablePayloadRow,
    inline_read_schema::table_row_for_inline_schema,
    list_inline_row_payload_changes, public_snapshot_sequence_for_order,
    runtime_inline_rows::*,
    runtime_snapshot_range::{ChangeFeedEndSnapshot, ChangeFeedStartSnapshot},
    snapshot_by_public_sequence,
    snapshot_ids::{required_snapshot_id, snapshot_ids_at},
};

pub(crate) fn inline_row_changes_payload(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    payload: InlineRowChangesPayload,
    kind: InlineRowChangeKind,
) -> CatalogResult<Vec<u8>> {
    let end_order = change_feed_end_order(kv, catalog, payload.end_snapshot)?;
    let start_snapshot_id = payload.start_snapshot.public_id().0;
    let end_snapshot_id = payload.end_snapshot.public_id().0;
    let inline_table = InlineTableName::parse(&payload.table_name);
    let (table, schema_id) = load_inlined_table(kv, catalog, end_order, inline_table)?;
    let schema_table = table_row_for_inline_schema(kv, catalog, table.table_id, schema_id.0)?;
    let changes = if start_snapshot_id > end_snapshot_id {
        // Such a range is empty, and it can start after the newest snapshot.
        Vec::new()
    } else {
        list_inline_row_payload_changes(
            kv,
            catalog,
            table.table_id,
            schema_id,
            change_feed_start_order(kv, catalog, payload.start_snapshot)?,
            end_order,
            kind,
        )?
    };
    let snapshot_ids = snapshot_ids_at(
        kv,
        catalog,
        &changes.iter().map(|change| change.change.order).collect(),
    )?;
    let mut rendered_changes = Vec::new();
    for change in changes {
        let sequence = required_snapshot_id(&snapshot_ids, change.change.order)?;
        if sequence < start_snapshot_id || sequence > end_snapshot_id {
            continue;
        }
        let (begin_snapshot, end_snapshot) = match kind {
            InlineRowChangeKind::Inserted => (sequence.to_string(), String::new()),
            InlineRowChangeKind::Deleted => (String::new(), sequence.to_string()),
        };
        let line = String::from_utf8(change.payload).map_err(|error| {
            crate::CatalogError::Decode(format!("inline row payload is not utf8: {error}"))
        })?;
        let fields = inline_row_fields(&line)?;
        fields[1].parse::<u64>().map_err(|error| {
            crate::CatalogError::Decode(format!("inline row id {} is invalid: {error}", fields[1]))
        })?;
        rendered_changes.push(format!(
            "row_change\t{}\t{}\t{}\t{}\n",
            begin_snapshot,
            end_snapshot,
            fields[1],
            fields[2..].join("\t")
        ));
    }
    let mut out = inline_columns_payload(&schema_table)?;
    out.push_str(&format!(
        "inline_row_change_count={}\n",
        rendered_changes.len()
    ));
    for rendered in rendered_changes {
        out.push_str(&rendered);
    }
    Ok(out.into_bytes())
}

#[derive(Clone)]
pub(super) struct InlineReadRenderContext {
    snapshot_sequences: std::collections::BTreeMap<CatalogOrderId, u64>,
    pub(super) deleted_rows: InlineDeletionIndex,
}

impl InlineReadRenderContext {
    pub(super) fn fetch(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        request: &InlineTableSnapshotContext,
        payloads: &[InlineTablePayloadRow],
    ) -> CatalogResult<Self> {
        let deleted_rows = RawInlineDeletionIndex::load(
            kv,
            catalog,
            request.table.table_id,
            request.schema_id,
            request.snapshot.order,
        )?;
        let mut orders = payloads
            .iter()
            .map(|row| row.begin_order)
            .collect::<BTreeSet<_>>();
        orders.extend(deleted_rows.orders());
        let snapshot_sequences = snapshot_ids_at(kv, catalog, &orders)?;
        let read_snapshot =
            resolve_inline_read_sequence(kv, catalog, request.snapshot.order, &snapshot_sequences)?;
        let deleted_rows = deleted_rows.resolve_sequences(&snapshot_sequences, read_snapshot)?;
        Ok(Self {
            snapshot_sequences,
            deleted_rows,
        })
    }

    pub(super) fn snapshot_sequence(&self, order: CatalogOrderId) -> Option<u64> {
        self.snapshot_sequences.get(&order).copied()
    }
}

fn resolve_inline_read_sequence(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    order: CatalogOrderId,
    data_sequences: &std::collections::BTreeMap<CatalogOrderId, u64>,
) -> CatalogResult<u64> {
    match data_sequences.get(&order) {
        Some(sequence) => Ok(*sequence),
        None => public_snapshot_sequence_for_order(kv, catalog, order)?
            .map(|sequence| sequence.0)
            .ok_or_else(|| missing_snapshot_order(order)),
    }
}

pub(super) fn change_feed_start_order(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    snapshot: ChangeFeedStartSnapshot,
) -> CatalogResult<CatalogOrderId> {
    let snapshot_id = snapshot.public_id();
    snapshot_by_public_sequence(kv, catalog, snapshot_id)?
        .map(|snapshot| snapshot.order)
        .ok_or_else(|| missing_snapshot(snapshot_id))
}

pub(super) fn change_feed_end_order(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    snapshot: ChangeFeedEndSnapshot,
) -> CatalogResult<CatalogOrderId> {
    let snapshot_id = snapshot.public_id();
    snapshot_by_public_sequence(kv, catalog, snapshot_id)?
        .map(|snapshot| snapshot.order)
        .ok_or_else(|| missing_snapshot(snapshot_id))
}

pub(super) fn inline_row_fields(line: &str) -> CatalogResult<Vec<&str>> {
    let trimmed = line.trim_end_matches('\n');
    let fields = trimmed.split('\t').collect::<Vec<_>>();
    if fields.len() < 2 || fields[0] != "row" {
        return Err(crate::CatalogError::Decode(format!(
            "inline row payload has invalid shape: {line}"
        )));
    }
    Ok(fields)
}

pub(super) struct SnapshotAwareRowsInput<'a> {
    pub(super) begin_order: CatalogOrderId,
    pub(super) payload: &'a [u8],
    pub(super) include_deleted: bool,
    pub(super) stats_mode: InlineStatsMode,
    pub(super) render_context: &'a InlineReadRenderContext,
}

pub(super) fn append_snapshot_aware_rows(
    input: SnapshotAwareRowsInput<'_>,
    catalog_stats: &mut InlineCatalogStats,
    out: &mut String,
) -> CatalogResult<()> {
    let begin_snapshot = input
        .render_context
        .snapshot_sequence(input.begin_order)
        .ok_or_else(|| missing_snapshot_order(input.begin_order))?;
    let rows = std::str::from_utf8(input.payload).map_err(|error| {
        crate::CatalogError::Decode(format!("inline row payload is not utf8: {error}"))
    })?;
    for line in rows.lines().filter(|line| !line.is_empty()) {
        let fields = inline_row_fields(line)?;
        let row_id = fields[1].parse::<u64>().map_err(|error| {
            crate::CatalogError::Decode(format!("inline row id {} is invalid: {error}", fields[1]))
        })?;
        catalog_stats.observe_row_id(row_id);
        if matches!(input.stats_mode, InlineStatsMode::Conservative) {
            catalog_stats.accumulate_visible_row(row_id, &fields[2..])?;
        }
        if !input.include_deleted
            && input
                .render_context
                .deleted_rows
                .hides_row_version(row_id, begin_snapshot)
        {
            continue;
        }
        if matches!(input.stats_mode, InlineStatsMode::ExactVisible) {
            catalog_stats.accumulate_visible_row(row_id, &fields[2..])?;
        }
        let end_snapshot = input
            .render_context
            .deleted_rows
            .end_snapshot_for(row_id, begin_snapshot)
            .map(|snapshot| snapshot.to_string())
            .unwrap_or_default();
        out.push_str(&format!(
            "row_change\t{}\t{}\t{}\t{}\n",
            begin_snapshot,
            end_snapshot,
            fields[1],
            fields[2..].join("\t")
        ));
    }
    Ok(())
}
