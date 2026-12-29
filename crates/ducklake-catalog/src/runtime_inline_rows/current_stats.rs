use std::fmt::Write;

use crate::{
    CatalogId, CatalogResult, FdbOrderedCatalogKv,
    inline_column_types::inline_columns_payload,
    latest_snapshot,
    runtime_inline_rows::*,
    runtime_inline_snapshot::capture::{
        captured_inline_current_rows, captured_inline_current_rows_or_latest,
    },
};

enum CurrentInlineStats {
    Unavailable,
    MissingTable,
    Available {
        current_rows: crate::runtime_inline_snapshot::capture::CapturedInlineRowsPayload,
        schema_table: Box<crate::TableRow>,
    },
}

pub(crate) fn read_foundationdb_inline_rows_global_stats_payload(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    payload: ReadInlineRowsPayload,
) -> CatalogResult<Vec<u8>> {
    read_foundationdb_inline_rows_global_stats_payload_with_fallback(
        kv,
        catalog,
        payload,
        InlineStatsMode::Conservative,
    )
}

pub(crate) fn read_foundationdb_inline_rows_payload(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    payload: ReadInlineRowsPayload,
) -> CatalogResult<Vec<u8>> {
    // Capture construction pins its own view. A completed capture needs no new
    // GRV.
    if let Some(output) = read_current_inline_rows_payload(kv, catalog, &payload)? {
        return Ok(output);
    }
    let read_kv = read_ahead_of_history(
        &crate::runtime_file_listing::runtime_read_snapshot_kv(kv)?,
        catalog,
        &payload.table_name,
    )?;
    read_inline_rows_payload(&read_kv, catalog, payload)
}

/// Reads all that the stored history of an inline table takes in one round
/// trip.
fn read_ahead_of_history(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    table_name: &str,
) -> CatalogResult<FdbOrderedCatalogKv> {
    let Some((table, schema)) = crate::runtime_inline_ops::generated_inline_table_ids(table_name)?
    else {
        return Ok(kv.clone());
    };
    let ranges = [
        crate::keys::table_object_prefix(catalog, table),
        crate::runtime_inline_snapshot::history::inline_flush_watermark_table_prefix(
            catalog, table,
        ),
        crate::inline_data::inline_table_prefix(catalog, table, schema),
        crate::keys::inline_row_deletion_prefix(catalog, table, schema),
    ];
    kv.with_read_ahead(
        vec![
            crate::file_history::reclaimed_history_key(catalog, table),
            crate::file_history::removed_rows_key(catalog, table),
        ],
        ranges
            .iter()
            .map(|prefix| crate::kv::CatalogReadRange::of_prefix(prefix))
            .collect(),
    )
}

fn read_current_inline_rows_payload(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    payload: &ReadInlineRowsPayload,
) -> CatalogResult<Option<Vec<u8>>> {
    if payload.include_deleted {
        return Ok(None);
    }
    let snapshot = inline_read_snapshot(kv, catalog, payload.snapshot)?
        .ok_or_else(|| crate::CatalogError::Decode("catalog snapshot does not exist".to_owned()))?;
    let context = match InlineTableSnapshotContext::load_for_table_name(
        kv,
        catalog,
        &payload.table_name,
        snapshot,
    ) {
        Ok(context) => context,
        Err(crate::CatalogError::NotFound(_)) => return Ok(None),
        Err(error) => return Err(error),
    };
    let current_rows = context.fetch_current_rows(kv, catalog)?;
    let Some(current_rows) = current_rows else {
        return Ok(None);
    };
    let mut out = inline_columns_payload(&context.schema_table)?;
    writeln!(out, "inline_payload_count={}", current_rows.rows.len()).map_err(|error| {
        crate::CatalogError::Decode(format!(
            "failed to render current inline payload count: {error}"
        ))
    })?;
    for (row_id, row) in &current_rows.rows {
        let values = row.payload.splitn(3, '\t').nth(2).unwrap_or_default();
        writeln!(
            out,
            "row_change\t{}\t\t{}\t{}",
            row.begin_sequence.0, row_id, values
        )
        .map_err(|error| {
            crate::CatalogError::Decode(format!("failed to render current inline row: {error}"))
        })?;
    }
    Ok(Some(out.into_bytes()))
}

pub(crate) fn read_foundationdb_inline_rows_global_stats_exact_payload(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    payload: ReadInlineRowsPayload,
) -> CatalogResult<Vec<u8>> {
    read_foundationdb_inline_rows_global_stats_payload_with_fallback(
        kv,
        catalog,
        payload,
        InlineStatsMode::ExactVisible,
    )
}

fn read_foundationdb_inline_rows_global_stats_payload_with_fallback(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    payload: ReadInlineRowsPayload,
    fallback_mode: InlineStatsMode,
) -> CatalogResult<Vec<u8>> {
    match load_current_inline_stats(kv, catalog, &payload)? {
        CurrentInlineStats::Unavailable => match fallback_mode {
            InlineStatsMode::Conservative => {
                read_inline_rows_global_stats_payload(kv, catalog, payload)
            }
            InlineStatsMode::ExactVisible => read_inline_rows_payload_with_stats_request_and_mode(
                kv,
                catalog,
                payload,
                InlineStatsRequest::Global,
                fallback_mode,
            ),
        },
        CurrentInlineStats::MissingTable => Ok(empty_global_inline_stats_payload()),
        CurrentInlineStats::Available {
            current_rows,
            schema_table,
        } => {
            let mut out = inline_columns_payload(&schema_table)?;
            writeln!(out, "inline_payload_count={}", current_rows.rows.len()).map_err(|error| {
                crate::CatalogError::Decode(format!(
                    "failed to render current inline payload count: {error}"
                ))
            })?;
            out.push_str(&current_rows.derive_stats(&schema_table)?.global);
            Ok(out.into_bytes())
        }
    }
}

pub(crate) fn read_foundationdb_inline_rows_aggregate_stats_payload(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    payload: ReadInlineRowsPayload,
) -> CatalogResult<Vec<u8>> {
    match load_current_inline_stats(kv, catalog, &payload)? {
        CurrentInlineStats::Unavailable => {
            read_inline_rows_aggregate_stats_payload(kv, catalog, payload)
        }
        CurrentInlineStats::MissingTable => Ok(b"inline_aggregate_stats\t0\n".to_vec()),
        CurrentInlineStats::Available {
            current_rows,
            schema_table,
        } => {
            let stats = current_rows.derive_stats(&schema_table)?;
            Ok(stats.aggregate.as_bytes().to_vec())
        }
    }
}

fn load_current_inline_stats(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    payload: &ReadInlineRowsPayload,
) -> CatalogResult<CurrentInlineStats> {
    if payload.include_deleted {
        return Ok(CurrentInlineStats::Unavailable);
    }
    let snapshot = inline_read_snapshot(kv, catalog, payload.snapshot)?
        .ok_or_else(|| crate::CatalogError::Decode("catalog snapshot does not exist".to_owned()))?;
    let context = match InlineTableSnapshotContext::load_for_table_name(
        kv,
        catalog,
        &payload.table_name,
        snapshot,
    ) {
        Ok(context) => context,
        Err(crate::CatalogError::NotFound(_)) => return Ok(CurrentInlineStats::MissingTable),
        Err(error) => return Err(error),
    };
    let started = RuntimeMetricStage::start();
    let current_rows = context.fetch_current_rows(kv, catalog)?;
    let Some(current_rows) = current_rows else {
        return Ok(CurrentInlineStats::Unavailable);
    };
    record_inline_stage("ReadInlineRowsForCurrentStats", "Index", started);
    Ok(CurrentInlineStats::Available {
        current_rows,
        schema_table: Box::new(context.schema_table),
    })
}

impl InlineTableSnapshotContext {
    fn fetch_current_rows(
        &self,
        kv: &FdbOrderedCatalogKv,
        catalog: CatalogId,
    ) -> CatalogResult<Option<crate::runtime_inline_snapshot::capture::CapturedInlineRowsPayload>>
    {
        let current_snapshot_capture_required =
            crate::runtime_inline_snapshot::capture::capture_inline_current_rows_at_read_version(
                kv,
                catalog,
                &self.table,
                self.snapshot.order,
            )?;
        captured_inline_current_rows_or_latest(
            captured_inline_current_rows(
                kv,
                catalog,
                self.table.table_id,
                self.schema_id,
                self.snapshot.order,
            ),
            current_snapshot_capture_required,
            || {
                let Some(latest) = latest_snapshot(kv, catalog)? else {
                    return Ok(None);
                };
                if self.snapshot.order != latest.order {
                    return Ok(None);
                }
                let request = crate::runtime_inline_snapshot::live_rows::InlineRowsRequest {
                    catalog,
                    table: self.table.table_id,
                    table_uuid: &self.table.uuid,
                    schemas: vec![self.schema_id],
                    snapshot: self.snapshot.order,
                };
                Ok(request.fetch(kv, usize::MAX)?.remove(&self.schema_id))
            },
        )
    }
}

/// The statistics of new inline rows of `table`, by row id.
pub(crate) fn inline_rows_stats_payload(
    table: &crate::TableRow,
    rows: &std::collections::BTreeMap<u64, Vec<u8>>,
) -> CatalogResult<String> {
    let mut stats = InlineCatalogStats::for_inline_schema(table);
    for (row_id, row) in rows {
        stats.accumulate_current_row_payload(*row_id, row)?;
    }
    let mut payload = String::new();
    stats.append_to(&mut payload)?;
    Ok(payload)
}

impl crate::runtime_inline_snapshot::capture::CapturedInlineRows {
    /// The statistics of the rows, whose columns `schema` defines.
    fn derive_stats(
        &self,
        schema: &crate::TableRow,
    ) -> CatalogResult<&crate::runtime_inline_snapshot::capture::CapturedInlineStats> {
        if let Some(stats) = self.stats.get() {
            return Ok(stats);
        }
        let mut stats = InlineCatalogStats::for_inline_schema(schema);
        stats.observe_next_row_id(self.next_row_id);
        for (row_id, row) in &self.rows {
            stats.accumulate_current_row_payload(*row_id, row.payload.as_bytes())?;
        }
        let mut global = String::new();
        stats.append_to(&mut global)?;
        let mut aggregate = "inline_active_delete_count\t0\n".to_owned();
        stats.append_aggregate_to(&mut aggregate)?;
        Ok(self.stats.get_or_init(|| {
            crate::runtime_inline_snapshot::capture::CapturedInlineStats { global, aggregate }
        }))
    }
}
