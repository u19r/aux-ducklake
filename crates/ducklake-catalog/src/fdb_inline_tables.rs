use std::collections::{BTreeMap, BTreeSet};

use foundationdb::options::MutationType;

use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, DuckLakeSnapshotId,
    FdbOrderedCatalogKv, InlineRowChangeKind, InlineTableChunkRow, InlineTableDeleteCommit,
    OrderedCatalogKv, RawSnapshotSequence, SchemaId, SnapshotRow, TableId, TableRow,
    TableVersionReplacement, ValidityWindow,
    conflict_watermarks::stage_fdb_max_file_id_watermark,
    fdb_commit_unit::{FdbCommitOutcome, FdbCommitRequest, FdbCommitUnit, ProposedSequence},
    fdb_data_mutations::FdbInlineMutation,
    fdb_inline_flushes::PreparedInlineFlush,
    fdb_metadata_commit::stage_table_replacement,
    fdb_tables::prepare_replacements,
    fdb_versionstamp::incomplete_order,
    inline_change_feed::{inline_payload_rows, inline_row_deletion_entries},
    inline_data::{
        InlineLiveRows, decode_inline_next_row_id, inline_live_rows_key, inline_table_chunk_key,
        inline_table_chunks, inline_table_payload_prefix, live_blocks_of,
        validate_inline_table_rows_fit_fdb,
    },
    keys::{
        inline_next_row_id_key, inline_row_deletion_key, inline_row_deletion_prefix,
        inline_table_change_key, inline_table_change_prefix,
    },
    runtime_metadata_ops::stored_table_stats::TableStatsChange,
    table_store::load_current_table_row,
};

#[derive(Debug, Clone, Copy, Default)]
pub struct InlineTableCommitContext<'a> {
    pub commit_snapshot: Option<DuckLakeSnapshotId>,
    pub read_snapshot: Option<DuckLakeSnapshotId>,
    pub commit_metadata: Option<&'a crate::SnapshotCommitMetadata>,
}

#[derive(Clone, Debug)]
pub(crate) struct InlineTablePayload {
    pub(crate) table_id: TableId,
    pub(crate) schema_id: SchemaId,
    pub(crate) payload: Vec<u8>,
}

#[derive(Clone, Debug)]
pub(crate) struct InlineTableDeletePayload {
    pub(crate) table_id: TableId,
    pub(crate) schema_id: SchemaId,
    pub(crate) row_ids: Vec<u64>,
}

impl FdbOrderedCatalogKv {
    pub fn register_inline_table_payload_versionstamped(
        &self,
        catalog: CatalogId,
        table_id: TableId,
        schema_id: SchemaId,
        payload: Vec<u8>,
    ) -> CatalogResult<Vec<InlineTableChunkRow>> {
        commit_inline_table_payload(
            self,
            catalog,
            None,
            table_id,
            schema_id,
            payload,
            InlineTableCommitContext::default(),
        )
    }

    pub fn register_inline_table_payload_with_table_versionstamped(
        &self,
        catalog: CatalogId,
        table: TableRow,
        schema_id: SchemaId,
        payload: Vec<u8>,
    ) -> CatalogResult<Vec<InlineTableChunkRow>> {
        self.register_inline_table_payload_with_table_at_snapshot_versionstamped(
            catalog,
            table,
            schema_id,
            payload,
            InlineTableCommitContext::default(),
        )
    }

    pub fn register_inline_table_payload_with_table_at_snapshot_versionstamped(
        &self,
        catalog: CatalogId,
        table: TableRow,
        schema_id: SchemaId,
        payload: Vec<u8>,
        context: InlineTableCommitContext<'_>,
    ) -> CatalogResult<Vec<InlineTableChunkRow>> {
        let table_id = table.table_id;
        commit_inline_table_payloads(
            self,
            catalog,
            vec![table],
            vec![InlineTablePayload {
                table_id,
                schema_id,
                payload,
            }],
            context,
        )
    }

    pub fn commit_delete_inline_table_rows_versionstamped(
        &self,
        catalog: CatalogId,
        table_id: TableId,
        schema_id: SchemaId,
        deleted_row_ids: &[u64],
        commit_snapshot: Option<DuckLakeSnapshotId>,
    ) -> CatalogResult<InlineTableDeleteCommit> {
        commit_delete_inline_table_rows(
            self,
            catalog,
            table_id,
            schema_id,
            deleted_row_ids,
            commit_snapshot,
        )
    }
}

fn commit_inline_table_payload(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    table: Option<TableRow>,
    table_id: TableId,
    schema_id: SchemaId,
    payload: Vec<u8>,
    context: InlineTableCommitContext<'_>,
) -> CatalogResult<Vec<InlineTableChunkRow>> {
    commit_inline_table_payloads(
        kv,
        catalog,
        table.into_iter().collect(),
        vec![InlineTablePayload {
            table_id,
            schema_id,
            payload,
        }],
        context,
    )
}

pub(crate) struct PreparedInlinePayload {
    table_id: TableId,
    schema_id: SchemaId,
    rows: Vec<InlineTableChunkRow>,
    current_rows: BTreeMap<u64, Vec<u8>>,
}

pub(crate) struct PreparedInlineDelete {
    table_id: TableId,
    schema_id: SchemaId,
    row_ids: BTreeSet<u64>,
    /// Whether the same commit flushes the inline table, which already clears
    /// the rows that are live.
    is_flushed: bool,
}

fn prepare_inline_delete(
    live_rows: &BTreeSet<(TableId, SchemaId, u64)>,
    flushes: &[PreparedInlineFlush],
    delete: InlineTableDeletePayload,
) -> CatalogResult<PreparedInlineDelete> {
    let row_ids = delete.row_ids.into_iter().collect::<BTreeSet<_>>();
    for row_id in &row_ids {
        if !live_rows.contains(&(delete.table_id, delete.schema_id, *row_id)) {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict deleting inline row {row_id} of table {}: another transaction already \
                 deleted or flushed it",
                delete.table_id.0
            )));
        }
    }
    Ok(PreparedInlineDelete {
        table_id: delete.table_id,
        schema_id: delete.schema_id,
        row_ids,
        is_flushed: flushes
            .iter()
            .any(|flush| flush.moves_rows_of(delete.table_id, delete.schema_id)),
    })
}

fn commit_inline_table_payloads(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    tables: Vec<TableRow>,
    payloads: Vec<InlineTablePayload>,
    context: InlineTableCommitContext<'_>,
) -> CatalogResult<Vec<InlineTableChunkRow>> {
    let request = FdbCommitRequest {
        catalog,
        sequence: ProposedSequence::exactly(
            context
                .commit_snapshot
                .map(|snapshot| RawSnapshotSequence(snapshot.0)),
        ),
        commit_metadata: context.commit_metadata.cloned().unwrap_or_default(),
        recovery_id: None,
        known_keys: Vec::new(),
        known_ranges: Vec::new(),
    };
    let outcome = kv.commit_unit(&request, |unit| {
        let prepared = prepare_inline_table_mutation(
            unit,
            FdbInlineMutation {
                tables: tables.clone(),
                payloads: payloads.clone(),
                deletes: Vec::new(),
            },
            &[],
        )?;
        stage_only_inline_mutation(unit, &prepared)?;
        Ok(prepared.into_payload_rows())
    })?;
    let FdbCommitOutcome::Committed { mut staged, order } = outcome else {
        return Ok(Vec::new());
    };
    for row in &mut staged {
        row.validity = ValidityWindow::new(order, None);
    }
    Ok(staged)
}

pub(crate) struct PreparedInlineMutation {
    replacements: Vec<TableVersionReplacement>,
    payloads: Vec<PreparedInlinePayload>,
    deletes: Vec<PreparedInlineDelete>,
}

impl PreparedInlineMutation {
    pub(crate) fn record_stats<'a>(&'a self, stats: &mut TableStatsChange<'a>) {
        for delete in &self.deletes {
            stats.remove_inline_rows(delete.table_id, delete.row_ids.len() as u64);
        }
        for payload in &self.payloads {
            stats.add_inline_rows(payload.table_id, &payload.current_rows);
        }
    }

    pub(crate) fn into_payload_rows(self) -> Vec<InlineTableChunkRow> {
        self.payloads
            .into_iter()
            .flat_map(|payload| payload.rows)
            .collect()
    }
}

pub(crate) fn prepare_inline_table_mutation(
    unit: &FdbCommitUnit,
    mutation: FdbInlineMutation,
    flushes: &[PreparedInlineFlush],
) -> CatalogResult<PreparedInlineMutation> {
    let FdbInlineMutation {
        tables,
        payloads,
        deletes,
    } = mutation;
    let catalog = unit.catalog;
    let placeholder = unit.snapshot.order;
    for payload in &payloads {
        validate_inline_table_rows_fit_fdb(&payload.payload)?;
    }
    let replacements = tables
        .into_iter()
        .map(|next| {
            let previous = load_current_table_row(&unit.kv, catalog, next.table_id)?
                .ok_or(CatalogError::NotFound("table"))?;
            Ok(TableVersionReplacement::new(next.table_id, previous, next))
        })
        .collect::<CatalogResult<Vec<_>>>()?;
    let payloads = payloads
        .into_iter()
        .map(|payload| prepare_inline_payload(&unit.snapshot, payload))
        .collect::<CatalogResult<Vec<_>>>()?;
    let live_rows = load_inline_live_rows(&unit.kv, catalog, &payloads, &deletes)?;
    reject_existing_inline_row_ids(&payloads, &deletes, flushes, &live_rows)?;
    let deletes = deletes
        .into_iter()
        .map(|delete| prepare_inline_delete(&live_rows, flushes, delete))
        .collect::<CatalogResult<Vec<_>>>()?;
    Ok(PreparedInlineMutation {
        replacements: prepare_replacements(placeholder, replacements),
        payloads,
        deletes,
    })
}

/// The rows among those inserted and deleted that are inline now.
fn load_inline_live_rows(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    payloads: &[PreparedInlinePayload],
    deletes: &[InlineTableDeletePayload],
) -> CatalogResult<BTreeSet<(TableId, SchemaId, u64)>> {
    let mut wanted = BTreeMap::<(TableId, SchemaId), BTreeSet<u64>>::new();
    for payload in payloads {
        let row_ids = wanted
            .entry((payload.table_id, payload.schema_id))
            .or_default();
        for row_id in payload.current_rows.keys() {
            if !row_ids.insert(*row_id) {
                return Err(repeated_inline_row_id(
                    payload.table_id,
                    payload.schema_id,
                    *row_id,
                ));
            }
        }
    }
    for delete in deletes {
        wanted
            .entry((delete.table_id, delete.schema_id))
            .or_default()
            .extend(delete.row_ids.iter().copied());
    }
    let next_row_id_keys = wanted
        .keys()
        .map(|(table_id, schema_id)| inline_next_row_id_key(catalog, *table_id, *schema_id))
        .collect::<Vec<_>>();
    let next_row_ids = kv.batch_get(&next_row_id_keys)?;
    let mut wanted_blocks = Vec::new();
    for (((table_id, schema_id), row_ids), next_row_id) in wanted.iter_mut().zip(next_row_ids) {
        // No row was ever inserted at or above the next row id.
        row_ids.split_off(&decode_inline_next_row_id(next_row_id.as_deref())?);
        wanted_blocks.extend(
            live_blocks_of(row_ids.iter().copied())
                .into_iter()
                .map(|block| (*table_id, *schema_id, block)),
        );
    }
    let keys = wanted_blocks
        .iter()
        .map(|(table_id, schema_id, block)| {
            inline_live_rows_key(catalog, *table_id, *schema_id, *block)
        })
        .collect::<Vec<_>>();
    let mut live = BTreeMap::<(TableId, SchemaId), InlineLiveRows>::new();
    for ((table_id, schema_id, block), value) in wanted_blocks.into_iter().zip(kv.batch_get(&keys)?)
    {
        if let Some(value) = value {
            live.entry((table_id, schema_id))
                .or_default()
                .insert_block(block, &value)?;
        }
    }
    Ok(live
        .into_iter()
        .flat_map(|((table_id, schema_id), live)| {
            wanted[&(table_id, schema_id)]
                .iter()
                .filter(move |row_id| live.contains(**row_id))
                .map(move |row_id| (table_id, schema_id, *row_id))
                .collect::<Vec<_>>()
        })
        .collect())
}

fn repeated_inline_row_id(table_id: TableId, schema_id: SchemaId, row_id: u64) -> CatalogError {
    CatalogError::InvalidMutation(format!(
        "inline row id {row_id} is inserted more than once for table {} schema {}",
        table_id.0, schema_id.0
    ))
}

fn reject_existing_inline_row_ids(
    payloads: &[PreparedInlinePayload],
    deletes: &[InlineTableDeletePayload],
    flushes: &[PreparedInlineFlush],
    live_rows: &BTreeSet<(TableId, SchemaId, u64)>,
) -> CatalogResult<()> {
    let replacements = deletes
        .iter()
        .flat_map(|delete| {
            delete
                .row_ids
                .iter()
                .map(|row_id| (delete.table_id, delete.schema_id, *row_id))
        })
        // An update after a flush in one transaction moves rows inline again.
        .chain(flushes.iter().flat_map(PreparedInlineFlush::flushed_rows))
        .collect::<BTreeSet<_>>();
    for payload in payloads {
        for row_id in payload.current_rows.keys() {
            let identity = (payload.table_id, payload.schema_id, *row_id);
            if live_rows.contains(&identity) && !replacements.contains(&identity) {
                return Err(CatalogError::InvalidMutation(format!(
                    "inline row id {row_id} is already live for table {} schema {}",
                    payload.table_id.0, payload.schema_id.0
                )));
            }
        }
    }
    Ok(())
}

fn prepare_inline_payload(
    snapshot: &SnapshotRow,
    payload: InlineTablePayload,
) -> CatalogResult<PreparedInlinePayload> {
    let mut current_rows = BTreeMap::new();
    for (row_id, row) in inline_payload_rows(&payload.payload)? {
        if current_rows.insert(row_id, row).is_some() {
            return Err(repeated_inline_row_id(
                payload.table_id,
                payload.schema_id,
                row_id,
            ));
        }
    }
    Ok(PreparedInlinePayload {
        table_id: payload.table_id,
        schema_id: payload.schema_id,
        rows: inline_table_chunks(
            payload.table_id,
            payload.schema_id,
            snapshot,
            payload.payload.clone(),
        )?,
        current_rows,
    })
}

/// Stages an inline mutation that is the only row change of its commit.
pub(crate) fn stage_only_inline_mutation(
    unit: &FdbCommitUnit,
    prepared: &PreparedInlineMutation,
) -> CatalogResult<()> {
    stage_prepared_inline_mutation(unit, prepared)?;
    let mut stats = TableStatsChange::default();
    prepared.record_stats(&mut stats);
    stats.stage(unit)
}

pub(crate) fn stage_prepared_inline_mutation(
    unit: &FdbCommitUnit,
    prepared: &PreparedInlineMutation,
) -> CatalogResult<()> {
    let FdbCommitUnit {
        kv,
        trx,
        catalog,
        snapshot,
        ..
    } = unit;
    for replacement in &prepared.replacements {
        stage_table_replacement(kv, trx, *catalog, replacement)?;
    }
    for delete in &prepared.deletes {
        stage_inline_delete(kv, trx, *catalog, snapshot.order, delete)?;
    }
    for payload in &prepared.payloads {
        stage_inline_payload(kv, trx, *catalog, snapshot.order, payload)?;
    }
    stage_fdb_max_file_id_watermark(kv, trx, *catalog, snapshot.sequence.0);
    unit.mark_changed();
    Ok(())
}

fn stage_inline_payload(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    order: CatalogOrderId,
    payload: &PreparedInlinePayload,
) -> CatalogResult<()> {
    for row in &payload.rows {
        let key = inline_table_chunk_key(
            catalog,
            payload.table_id,
            payload.schema_id,
            order,
            row.chunk_index,
        );
        trx.atomic_op(
            &kv.versionstamped_key(
                &key,
                inline_table_chunk_key_order_offset(catalog, payload.table_id, payload.schema_id),
            )?,
            &row.encode(),
            MutationType::SetVersionstampedKey,
        );
    }
    if !payload.current_rows.is_empty() {
        stage_inline_table_change(
            kv,
            trx,
            catalog,
            order,
            InlineRowChangeKind::Inserted,
            payload.table_id,
        )?;
    }
    stage_live_rows(
        kv,
        trx,
        catalog,
        (payload.table_id, payload.schema_id),
        payload.current_rows.keys().copied(),
    );
    if let Some(last_row_id) = payload.current_rows.keys().next_back() {
        trx.atomic_op(
            &kv.namespaced_key(&inline_next_row_id_key(
                catalog,
                payload.table_id,
                payload.schema_id,
            )),
            &last_row_id.saturating_add(1).to_be_bytes(),
            MutationType::ByteMax,
        );
    }
    Ok(())
}

/// Marks rows of an inline table as live.
pub(crate) fn stage_live_rows(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    (table_id, schema_id): (TableId, SchemaId),
    row_ids: impl IntoIterator<Item = u64>,
) {
    for (block, rows) in InlineLiveRows::from_row_ids(row_ids).blocks() {
        let key = inline_live_rows_key(catalog, table_id, schema_id, block);
        trx.atomic_op(&kv.namespaced_key(&key), rows, MutationType::Or);
    }
}

fn stage_inline_delete(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    order: CatalogOrderId,
    delete: &PreparedInlineDelete,
) -> CatalogResult<()> {
    if delete.row_ids.is_empty() {
        return Ok(());
    }
    stage_inline_table_change(
        kv,
        trx,
        catalog,
        order,
        InlineRowChangeKind::Deleted,
        delete.table_id,
    )?;
    let order_offset = inline_row_deletion_prefix(catalog, delete.table_id, delete.schema_id).len();
    for (first_row_id, value) in inline_row_deletion_entries(&delete.row_ids) {
        let key = inline_row_deletion_key(
            catalog,
            delete.table_id,
            delete.schema_id,
            order,
            first_row_id,
        );
        trx.atomic_op(
            &kv.versionstamped_key(&key, order_offset)?,
            &value,
            MutationType::SetVersionstampedKey,
        );
    }
    if delete.is_flushed {
        return Ok(());
    }
    // An `And` of a missing block would store the mask as the block.
    for (block, rows) in InlineLiveRows::from_row_ids(delete.row_ids.iter().copied()).blocks() {
        let key = inline_live_rows_key(catalog, delete.table_id, delete.schema_id, block);
        trx.atomic_op(
            &kv.namespaced_key(&key),
            &rows.map(|byte| !byte),
            MutationType::And,
        );
    }
    Ok(())
}

fn stage_inline_table_change(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    order: CatalogOrderId,
    kind: InlineRowChangeKind,
    table_id: TableId,
) -> CatalogResult<()> {
    trx.atomic_op(
        &kv.versionstamped_key(
            &inline_table_change_key(catalog, order, kind, table_id),
            inline_table_change_prefix(catalog).len(),
        )?,
        &[],
        MutationType::SetVersionstampedKey,
    );
    Ok(())
}

fn commit_delete_inline_table_rows(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    schema_id: SchemaId,
    deleted_row_ids: &[u64],
    commit_snapshot: Option<DuckLakeSnapshotId>,
) -> CatalogResult<InlineTableDeleteCommit> {
    if deleted_row_ids.is_empty() {
        return Ok(InlineTableDeleteCommit {
            deleted_row_count: 0,
            rewritten_payload_count: 0,
        });
    }
    let request = FdbCommitRequest {
        catalog,
        sequence: ProposedSequence::exactly(
            commit_snapshot.map(|snapshot| RawSnapshotSequence(snapshot.0)),
        ),
        commit_metadata: crate::SnapshotCommitMetadata::default(),
        recovery_id: None,
        known_keys: Vec::new(),
        known_ranges: Vec::new(),
    };
    kv.commit_unit(&request, |unit| {
        let mutation = FdbInlineMutation {
            deletes: vec![InlineTableDeletePayload {
                table_id,
                schema_id,
                row_ids: deleted_row_ids.to_vec(),
            }],
            ..FdbInlineMutation::default()
        };
        stage_only_inline_mutation(unit, &prepare_inline_table_mutation(unit, mutation, &[])?)
    })?;
    Ok(InlineTableDeleteCommit {
        deleted_row_count: deleted_row_ids.iter().collect::<BTreeSet<_>>().len(),
        rewritten_payload_count: 0,
    })
}

fn inline_table_chunk_key_order_offset(
    catalog: CatalogId,
    table_id: TableId,
    schema_id: SchemaId,
) -> usize {
    inline_table_payload_prefix(catalog, table_id, schema_id, incomplete_order())
        .len()
        .saturating_sub(crate::CatalogOrderId::LEN + 1)
}

#[cfg(test)]
#[path = "fdb_inline_tables_tests.rs"]
mod tests;
