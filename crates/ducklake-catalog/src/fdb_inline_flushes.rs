use std::ops::Deref;

use foundationdb::options::{ConflictRangeType, MutationType};

use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, FdbOrderedCatalogKv,
    InlineFileDeletionRow, InlineTableFlush, SchemaId, TableId, ValidityWindow,
    conflict_watermarks::stage_fdb_max_file_id_watermark,
    fdb_inline_tables::stage_live_rows,
    fdb_runtime::map_fdb_error,
    fdb_versionstamp::{incomplete_order, versionstamped_value},
    inline_data::{
        InlineFileDeletionEntry, inline_table_payload_prefix, inline_table_prefix,
        last_order_to_flush, list_inline_file_deletion_rows_for_table_at,
    },
    keys::{
        InlineFlushWatermarkKey, KeyFamily, family_prefix, inline_live_rows_prefix, prefix_end,
    },
    kv::OrderedCatalogKv,
    object_keys::conflict_fence_key,
    runtime_inline_snapshot::live_rows::InlineRowsRequest,
    snapshot_operations::{
        SnapshotOperationKind, snapshot_operation_key, snapshot_operation_order_offset,
    },
    store::snapshot_by_raw_sequence,
};

/// The keys of the inline file deletions that a commit has already ended.
type EndedDeletions = std::collections::BTreeSet<Vec<u8>>;

pub(crate) fn stage_prepared_inline_flushes(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    prepared: &[PreparedInlineFlush],
) -> CatalogResult<usize> {
    let mut fenced = std::collections::BTreeSet::new();
    let mut ended_deletions = std::collections::BTreeSet::new();
    let mut staged_items = 0_usize;
    for flush in prepared {
        if fenced.insert(flush.flush.table_id) {
            stage_inline_flush_fence(kv, trx, catalog, flush)?;
        }
        let staged = stage_inline_flush(kv, trx, catalog, flush, &mut ended_deletions)?;
        staged_items = staged_items.saturating_add(staged);
    }
    Ok(staged_items)
}

fn stage_inline_flush(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    prepared: &PreparedInlineFlush,
    ended_deletions: &mut EndedDeletions,
) -> CatalogResult<usize> {
    stage_file_deletion_ends(kv, trx, catalog, prepared, ended_deletions)?;
    if prepared.flush.flush_inline_data {
        stage_payload_watermark(kv, trx, catalog, prepared)?;
        stage_flushed_rows(kv, trx, catalog, prepared);
        trx.atomic_op(
            &kv.versionstamped_key(
                &snapshot_operation_key(
                    catalog,
                    crate::fdb_versionstamp::incomplete_order(),
                    SnapshotOperationKind::InlineFlush,
                    prepared.flush.table_id,
                ),
                snapshot_operation_order_offset(catalog),
            )?,
            &[],
            MutationType::SetVersionstampedKey,
        );
    } else {
        protect_file_deletion_range(kv, trx, catalog, prepared)?;
    }
    stage_fdb_max_file_id_watermark(kv, trx, catalog, prepared.flush.flush_snapshot_sequence.0);
    Ok(prepared
        .inline_file_deletions
        .len()
        .saturating_add(usize::from(prepared.last_order.is_some())))
}

#[derive(Debug, Clone)]
pub(crate) struct PreparedInlineFlush {
    flush: InlineTableFlush,
    fence_value: Option<Vec<u8>>,
    inline_file_deletions: Vec<InlineFileDeletionRow>,
    /// The newest commit whose inline rows the flush moves.
    last_order: Option<CatalogOrderId>,
    flushed_row_ids: Vec<u64>,
    /// The live rows of commits after the flushed snapshot.
    kept_row_ids: Vec<u64>,
}

impl PreparedInlineFlush {
    pub(crate) fn table_id(&self) -> TableId {
        self.flush.table_id
    }

    pub(crate) fn moves_rows_of(&self, table_id: TableId, schema_id: SchemaId) -> bool {
        self.flush.flush_inline_data
            && (self.flush.table_id, self.flush.schema_id) == (table_id, schema_id)
    }

    /// The inline rows that this flush moves out of their inline table.
    pub(crate) fn flushed_rows(&self) -> impl Iterator<Item = (TableId, SchemaId, u64)> {
        self.flushed_row_ids
            .iter()
            .map(|row_id| (self.flush.table_id, self.flush.schema_id, *row_id))
    }
}

pub(crate) fn prepare_inline_flushes(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    flushes: &[InlineTableFlush],
) -> CatalogResult<Vec<PreparedInlineFlush>> {
    // Coalesce data and file-deletion flushes independently. Their source
    // frontiers can differ even when they commit at the same catalog order.
    let mut coalesced = std::collections::BTreeMap::new();
    for flush in flushes {
        coalesced
            .entry((flush.table_id, flush.schema_id, flush.flush_inline_data))
            .and_modify(|existing: &mut InlineTableFlush| {
                if flush.flush_snapshot_sequence > existing.flush_snapshot_sequence {
                    *existing = *flush;
                }
            })
            .or_insert(*flush);
    }
    coalesced
        .values()
        .map(|flush| prepare_inline_flush(kv, catalog, *flush))
        .collect()
}

fn prepare_inline_flush(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    flush: InlineTableFlush,
) -> CatalogResult<PreparedInlineFlush> {
    // Capture the generation before loading observations. The native attempt
    // must reject them if another flush completes before this attempt starts.
    let fence_value = kv.get(&inline_flush_fence_key(catalog, flush))?;
    let Some(flush_snapshot) =
        snapshot_by_raw_sequence(kv, catalog, flush.flush_snapshot_sequence)?
    else {
        return Err(CatalogError::InvalidMutation(format!(
            "inline flush references missing snapshot {}",
            flush.flush_snapshot_sequence
        )));
    };
    let inline_file_deletions = list_inline_file_deletion_rows_for_table_at(
        kv,
        catalog,
        flush.table_id,
        flush_snapshot.order,
    )?;
    if !flush.flush_inline_data {
        return Ok(PreparedInlineFlush {
            flush,
            fence_value,
            inline_file_deletions,
            last_order: None,
            flushed_row_ids: Vec::new(),
            kept_row_ids: Vec::new(),
        });
    }
    let last_order =
        last_order_to_flush(kv, catalog, flush, flush_snapshot.order, incomplete_order())?;
    let (flushed_row_ids, kept_row_ids) =
        list_live_row_orders(kv, catalog, flush.table_id, flush.schema_id)?
            .into_iter()
            .partition::<Vec<_>, _>(|(_, begin_order)| *begin_order <= flush_snapshot.order);
    let into_row_ids =
        |rows: Vec<(u64, CatalogOrderId)>| rows.into_iter().map(|(row_id, _)| row_id).collect();
    Ok(PreparedInlineFlush {
        flush,
        fence_value,
        inline_file_deletions,
        last_order,
        flushed_row_ids: into_row_ids(flushed_row_ids),
        kept_row_ids: into_row_ids(kept_row_ids),
    })
}

fn list_live_row_orders(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    schema_id: SchemaId,
) -> CatalogResult<Vec<(u64, CatalogOrderId)>> {
    let latest =
        crate::latest_snapshot(kv, catalog)?.ok_or(CatalogError::NotFound("catalog snapshot"))?;
    let table = crate::table_store::load_current_table_row(kv, catalog, table_id)?;
    let rows = InlineRowsRequest {
        catalog,
        table: table_id,
        table_uuid: table.as_ref().map_or("", |table| table.uuid.as_str()),
        schemas: vec![schema_id],
        snapshot: latest.order,
    }
    .fetch(kv, usize::MAX)?;
    Ok(rows
        .get(&schema_id)
        .map(|rows| {
            rows.rows
                .iter()
                .map(|(row_id, row)| (*row_id, row.begin_order))
                .collect()
        })
        .unwrap_or_default())
}

fn stage_inline_flush_fence(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    prepared: &PreparedInlineFlush,
) -> CatalogResult<()> {
    let key = inline_flush_fence_key(catalog, prepared.flush);
    let namespaced = kv.namespaced_key(&key);
    let value = crate::fdb_runtime::wait_for_fdb("wait.fdb.get", trx.get(&namespaced, false))
        .map_err(map_fdb_error)?
        .map(|value| value.deref().to_vec());
    if value != prepared.fence_value {
        return Err(CatalogError::ConflictFenceChanged { fence: key });
    }
    let current = value
        .as_deref()
        .map(decode_flush_fence)
        .transpose()?
        .unwrap_or(0);
    trx.set(&namespaced, &current.saturating_add(1).to_be_bytes());
    Ok(())
}

fn inline_flush_fence_key(catalog: CatalogId, flush: InlineTableFlush) -> Vec<u8> {
    // Inlined file deletions belong to the table, across all inline schemas.
    let mut scope = b"inline-table-flush/".to_vec();
    scope.extend_from_slice(&flush.table_id.0.to_be_bytes());
    conflict_fence_key(catalog, &scope)
}

fn decode_flush_fence(bytes: &[u8]) -> CatalogResult<u64> {
    let array: [u8; 8] = bytes
        .try_into()
        .map_err(|_| CatalogError::Decode("inline flush fence is not 8 bytes".to_owned()))?;
    Ok(u64::from_be_bytes(array))
}

fn inline_flush_watermark_order_offset(catalog: CatalogId) -> usize {
    family_prefix(catalog, KeyFamily::InlineFlushWatermark)
        .len()
        .saturating_add(8 + 1)
}

fn stage_file_deletion_ends(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    prepared: &PreparedInlineFlush,
    ended: &mut EndedDeletions,
) -> CatalogResult<()> {
    let rows = prepared
        .inline_file_deletions
        .iter()
        .map(|row| InlineFileDeletionRow {
            validity: ValidityWindow::new(row.validity.begin_order, Some(incomplete_order())),
            ..row.clone()
        })
        .collect::<Vec<_>>();
    for entry in InlineFileDeletionEntry::from_rows(&rows) {
        let key = kv.namespaced_key(&entry.key(catalog));
        let value = versionstamped_value(
            &entry.encode(),
            InlineFileDeletionEntry::END_ORDER_BYTES_OFFSET,
        )?;
        // The flushes of the other inline schemas of a table list it again.
        if ended.insert(key.clone()) {
            trx.atomic_op(&key, &value, MutationType::SetVersionstampedValue);
        }
    }
    Ok(())
}

fn stage_payload_watermark(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    prepared: &PreparedInlineFlush,
) -> CatalogResult<()> {
    let Some(max_begin_order) = prepared.last_order else {
        return Ok(());
    };
    let InlineTableFlush {
        table_id,
        schema_id,
        ..
    } = prepared.flush;
    trx.atomic_op(
        &kv.versionstamped_key(
            &InlineFlushWatermarkKey {
                table_id,
                end_order: incomplete_order(),
                schema_id,
                max_begin_order,
            }
            .encode(catalog),
            inline_flush_watermark_order_offset(catalog),
        )?,
        &[],
        MutationType::SetVersionstampedKey,
    );
    // Protect only the commits this flush covers. A concurrent insert appends a
    // later begin order and must not conflict with a flush that cannot see it.
    let start = kv.namespaced_key(&inline_table_prefix(catalog, table_id, schema_id));
    let end = prefix_end(&kv.namespaced_key(&inline_table_payload_prefix(
        catalog,
        table_id,
        schema_id,
        max_begin_order,
    )));
    trx.add_conflict_range(&start, &end, ConflictRangeType::Read)
        .map_err(map_fdb_error)
}

/// A flushed row is no longer live: an update may move it inline again.
fn stage_flushed_rows(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    prepared: &PreparedInlineFlush,
) {
    let InlineTableFlush {
        table_id,
        schema_id,
        ..
    } = prepared.flush;
    kv.clear_prefix_in_transaction(trx, &inline_live_rows_prefix(catalog, table_id, schema_id));
    stage_live_rows(
        kv,
        trx,
        catalog,
        (table_id, schema_id),
        prepared.kept_row_ids.iter().copied(),
    );
}

fn protect_file_deletion_range(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    prepared: &PreparedInlineFlush,
) -> CatalogResult<()> {
    // The flush only ends inlined file-deletion rows. Protect the range so
    // a concurrent delete cannot leave an ended row with a stale value.
    let deletion_prefix = kv.namespaced_key(&crate::keys::inline_file_deletion_table_prefix(
        catalog,
        prepared.flush.table_id,
    ));
    trx.add_conflict_range(
        &deletion_prefix,
        &prefix_end(&deletion_prefix),
        ConflictRangeType::Read,
    )
    .map_err(map_fdb_error)?;
    trx.add_conflict_range(
        &deletion_prefix,
        &prefix_end(&deletion_prefix),
        ConflictRangeType::Write,
    )
    .map_err(map_fdb_error)?;
    Ok(())
}
