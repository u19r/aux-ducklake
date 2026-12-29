#[cfg(feature = "foundationdb")]
use std::collections::{BTreeMap, BTreeSet};

#[cfg(feature = "runtime-metrics")]
use crate::runtime_metrics::{RuntimeMetricStatus, record_runtime_request};
use crate::{
    CatalogId, CatalogResult, runtime_commit_attempt_ops::*,
    runtime_protocol::RuntimeCatalogBackend, runtime_trace::RuntimeSpan,
};
#[cfg(feature = "foundationdb")]
use crate::{
    DataFileId, TableId,
    column_mappings::stage_column_mappings,
    conflict_watermarks::stage_reserved_ids,
    fdb_commit_unit::{FdbCommitOutcome, FdbCommitRequest, FdbCommitUnit, ProposedSequence},
    fdb_metadata_commit::stage_metadata_changes,
    keys::{
        current_delete_file_key, current_table_row_key, data_file_key, delete_file_key,
        inline_file_deletion_table_prefix, inline_row_deletion_prefix, raw_snapshot_row_key,
        table_file_stats_version_key, table_next_row_id_key, table_object_prefix, table_stats_key,
    },
    kv::CatalogReadRange,
    metadata_settings::stage_metadata_setting_changes,
    runtime_compaction_ops::stage_compaction,
    runtime_data_mutation_ops::{RuntimeDataMutation, data_mutation_payload_values},
    runtime_foundationdb::{RuntimeInlineMutations, stage_runtime_data_mutation},
    runtime_inline_ops::{
        inline_delete_payload, inline_rows_payloads, stage_inline_table_registrations,
    },
    runtime_inline_snapshot::history::inline_flush_watermark_table_prefix,
    runtime_metadata_ops::{column_mapping_payload, config_option_changes_payload},
    snapshot_expiry::SnapshotExpiry,
};

/// Publishes everything in the payload as one snapshot, or nothing.
pub(crate) fn commit_attempt(
    backend: RuntimeCatalogBackend,
    catalog: CatalogId,
    payload: &[u8],
    snapshot_fence: Option<crate::SnapshotFence>,
) -> CatalogResult<Vec<u8>> {
    let stage = RuntimeSpan::enter("method.runtime_commit_attempt.ParseIntent");
    let mut intent = commit_attempt_intent(payload)?;
    intent.snapshot_fence = snapshot_fence;
    intent.validate_snapshot_fence()?;
    stage.finish(true);
    let output = publish_commit_attempt(catalog, &intent)?;
    record_commit_attempt_child_metrics(backend, &intent)?;
    Ok(output)
}

#[cfg(feature = "foundationdb")]
fn publish_commit_attempt(
    catalog: CatalogId,
    intent: &RuntimeCommitAttemptIntent,
) -> CatalogResult<Vec<u8>> {
    let kv = crate::runtime_foundationdb::open_foundationdb_catalog()?;
    // Metadata changes can give tables other ids, which the rows then need.
    let rows = intent
        .metadata_intents
        .is_empty()
        .then(|| CommitRows::parse(intent, &BTreeMap::new()))
        .transpose()?;
    let request = FdbCommitRequest {
        known_keys: rows
            .as_ref()
            .map_or_else(Vec::new, |rows| rows.build_read_keys(catalog)),
        known_ranges: rows
            .as_ref()
            .map_or_else(Vec::new, |rows| rows.build_read_ranges(catalog)),
        catalog,
        sequence: ProposedSequence::Exactly(commit_attempt_sequence(
            intent.proposed_commit_snapshot,
        )?),
        commit_metadata: intent.commit_metadata.clone(),
        recovery_id: intent.recovery_attempt_id,
    };
    let expiry = (!intent.expired_snapshots.is_empty())
        .then(|| SnapshotExpiry::plan(&kv, catalog, &intent.expired_snapshots))
        .transpose()?;
    let outcome = kv.commit_unit(&request, |unit| {
        // The caller reports the proposed snapshot, so it has to exist.
        unit.mark_changed();
        if let Some(expiry) = &expiry {
            expiry.stage(unit)?;
        }
        let output = stage_commit_attempt(unit, intent, rows.as_ref())?;
        unit.record_response(output.clone());
        Ok(output)
    })?;
    match outcome {
        FdbCommitOutcome::Committed { staged, .. } | FdbCommitOutcome::Unchanged(staged) => {
            Ok(staged)
        }
        FdbCommitOutcome::AlreadyCommitted(receipt) => Ok(receipt.response),
    }
}

#[cfg(not(feature = "foundationdb"))]
fn publish_commit_attempt(
    _catalog: CatalogId,
    _intent: &RuntimeCommitAttemptIntent,
) -> CatalogResult<Vec<u8>> {
    Err(crate::CatalogError::Backend(
        "foundationdb runtime requires ducklake-catalog --features foundationdb".to_owned(),
    ))
}

/// Stages the whole attempt and returns its response text. Later parts read
/// the table rows that earlier parts staged.
#[cfg(feature = "foundationdb")]
fn stage_commit_attempt(
    unit: &FdbCommitUnit,
    intent: &RuntimeCommitAttemptIntent,
    rows: Option<&CommitRows>,
) -> CatalogResult<Vec<u8>> {
    let stage = RuntimeSpan::enter("method.runtime_commit_attempt.MetadataIntents");
    let current = current_catalog_state(&unit.kv, unit.catalog, unit.require_latest()?.clone())?;
    let (mut changes, metadata) = plan_metadata_intents(&unit.kv, unit.catalog, intent, &current)?;
    changes.public_schema_changed |= intent.schema_changed;
    let schema_version = current.final_schema_version(changes.public_schema_changed);
    stage_metadata_changes(unit, changes)?;
    let table_id_remaps = metadata.table_id_remaps();
    let mapping_payload =
        remap_column_mapping_payload(&intent.column_mapping_payload, &table_id_remaps)?;
    stage_column_mappings(unit, &column_mapping_payload(&mapping_payload)?)?;
    let reserved = ReservedIds::parse(&intent.reserved_id_payload, &table_id_remaps)?;
    stage_reserved_ids(unit, &reserved);
    let option_payload =
        remap_config_option_payload(&intent.config_option_payload, &table_id_remaps)?;
    stage_metadata_setting_changes(unit, &config_option_changes_payload(&option_payload)?);
    stage.finish(true);
    let stage = RuntimeSpan::enter("method.runtime_commit_attempt.InlineIntents");
    let CommitRows {
        mut mutation,
        inline,
        ..
    } = match rows {
        Some(rows) => rows.clone(),
        None => CommitRows::parse(intent, &table_id_remaps)?,
    };
    let inline_output_bytes = stage_inline_registrations(unit, intent, &table_id_remaps, &inline)?;
    stage.finish(true);
    let stage = RuntimeSpan::enter("method.runtime_commit_attempt.CompactionIntents");
    let compaction_output_bytes = stage_compaction_intents(unit, intent, &table_id_remaps)?;
    stage.finish(true);
    let stage = RuntimeSpan::enter("method.runtime_commit_attempt.DataMutationIntent");
    mutation.transaction_partition_specs = reserved.partition_specs;
    stage_runtime_data_mutation(unit, mutation, inline)?;
    stage.finish(true);
    let mut output = format!(
        concat!(
            "commit_attempt_intent=true\n",
            "ducklake_schema_version={}\n",
            "metadata_intent_count={}\n",
            "inline_intent_count={}\n",
            "compaction_intent_count={}\n",
            "data_mutation_payload_bytes={}\n",
            "inline_output_bytes={}\n",
            "compaction_output_bytes={}\n",
            "changed_table_count={}\n",
            "created_table_count={}\n",
        ),
        schema_version,
        intent.metadata_intents.len(),
        intent.inline_payloads.len(),
        intent.compaction_intents.len(),
        intent.data_mutation_payload.len(),
        inline_output_bytes,
        compaction_output_bytes,
        metadata.changed_table_count,
        metadata.created_tables.len(),
    );
    for table in metadata.created_tables {
        output.push_str(&format!(
            "created_table\t{}\t{}\n",
            table.requested_table_id.0, table.table_id.0
        ));
    }
    Ok(output.into_bytes())
}

#[cfg(feature = "runtime-metrics")]
pub(super) fn record_commit_attempt_child_metrics(
    backend: RuntimeCatalogBackend,
    intent: &RuntimeCommitAttemptIntent,
) -> CatalogResult<()> {
    for metadata in &intent.metadata_intents {
        record_runtime_request(backend, metadata.operation.name(), RuntimeMetricStatus::Ok);
    }
    for inline in &intent.inline_payloads {
        record_runtime_request(backend, inline.operation.name(), RuntimeMetricStatus::Ok);
    }
    for compaction in &intent.compaction_intents {
        record_runtime_request(
            backend,
            compaction.operation.name(),
            RuntimeMetricStatus::Ok,
        );
    }
    if !intent.data_mutation_payload.is_empty() {
        record_runtime_request(backend, "CommitDataMutation", RuntimeMetricStatus::Ok);
    }
    Ok(())
}

#[cfg(not(feature = "runtime-metrics"))]
pub(super) fn record_commit_attempt_child_metrics(
    _backend: RuntimeCatalogBackend,
    _intent: &RuntimeCommitAttemptIntent,
) -> CatalogResult<()> {
    Ok(())
}

#[cfg(feature = "foundationdb")]
fn stage_compaction_intents(
    unit: &FdbCommitUnit,
    intent: &RuntimeCommitAttemptIntent,
    table_id_remaps: &BTreeMap<TableId, TableId>,
) -> CatalogResult<usize> {
    let mut output_bytes = 0;
    for compaction in &intent.compaction_intents {
        let payload =
            remap_compaction_payload(compaction.operation, &compaction.payload, table_id_remaps)?;
        output_bytes += stage_compaction(
            unit,
            compaction.operation.name(),
            &payload,
            intent.read_snapshot,
        )?
        .len();
    }
    Ok(output_bytes)
}

/// The row changes of an attempt.
#[cfg(feature = "foundationdb")]
#[derive(Clone)]
struct CommitRows {
    /// Empty when the attempt only changes inline rows, but it still carries
    /// the attempt's read snapshot and fence.
    mutation: RuntimeDataMutation,
    inline: RuntimeInlineMutations,
    compaction_sources: Vec<(TableId, DataFileId)>,
}

#[cfg(feature = "foundationdb")]
impl CommitRows {
    fn parse(
        intent: &RuntimeCommitAttemptIntent,
        table_id_remaps: &BTreeMap<TableId, TableId>,
    ) -> CatalogResult<Self> {
        let payload = remap_data_mutation_payload(&intent.data_mutation_payload, table_id_remaps)?;
        let mutation = data_mutation_payload_values(&payload_with_commit_header(
            intent,
            "CommitDataMutation",
            &payload,
            true,
            true,
        )?)?;
        let mut inline = RuntimeInlineMutations::default();
        for section in &intent.inline_payloads {
            if section.operation == RuntimeInlineOperation::RegisterInlineTables {
                continue;
            }
            let payload = inline_section_payload(intent, section, table_id_remaps)?;
            if section.operation == RuntimeInlineOperation::RegisterInlineRows {
                inline.rows.extend(inline_rows_payloads(&payload)?);
            } else {
                inline.deletes.push(inline_delete_payload(&payload)?);
            }
        }
        let mut compaction_sources = Vec::new();
        for compaction in &intent.compaction_intents {
            compaction_sources.extend(crate::runtime_compaction_ops::compaction_sources(
                compaction.operation.name(),
                &compaction.payload,
            )?);
        }
        Ok(Self {
            mutation,
            inline,
            compaction_sources,
        })
    }

    /// The tables whose rows a flush or a compaction stores in other files.
    fn moved_tables(&self) -> impl Iterator<Item = TableId> {
        self.mutation
            .inline_flushes
            .iter()
            .map(|flush| flush.table_id)
            .chain(self.compaction_sources.iter().map(|(table, _)| *table))
    }

    /// The ranges that staging a flush or a compaction scans.
    fn build_read_ranges(&self, catalog: CatalogId) -> Vec<CatalogReadRange> {
        let mut prefixes = BTreeSet::new();
        for table in self.moved_tables() {
            prefixes.insert(table_object_prefix(catalog, table));
            prefixes.insert(inline_file_deletion_table_prefix(catalog, table));
            prefixes.insert(inline_flush_watermark_table_prefix(catalog, table));
        }
        for flush in &self.mutation.inline_flushes {
            prefixes.insert(inline_row_deletion_prefix(
                catalog,
                flush.table_id,
                flush.schema_id,
            ));
        }
        prefixes
            .iter()
            .map(|prefix| CatalogReadRange::of_prefix(prefix))
            .collect()
    }

    /// The keys that staging these rows reads and that are known before it.
    fn build_read_keys(&self, catalog: CatalogId) -> Vec<Vec<u8>> {
        let mutation = &self.mutation;
        let mut keys = Vec::new();
        keys.extend(
            mutation
                .read_snapshot
                .map(|id| raw_snapshot_row_key(catalog, crate::RawSnapshotSequence(id.0))),
        );
        let targets = mutation
            .delete_files
            .iter()
            .map(|row| row.data_file_id)
            .chain(mutation.dropped_data_file_ids.iter().copied())
            .chain(self.compaction_sources.iter().map(|(_, id)| *id))
            .collect::<BTreeSet<_>>();
        let appended = mutation.data_files.iter().map(|row| row.data_file_id);
        keys.extend(
            appended
                .chain(targets.iter().copied())
                .map(|id| data_file_key(catalog, id)),
        );
        keys.extend(
            targets
                .iter()
                .map(|id| current_delete_file_key(catalog, *id)),
        );
        keys.extend(
            mutation
                .delete_files
                .iter()
                .map(|row| delete_file_key(catalog, row.delete_file_id)),
        );
        let tables = mutation
            .data_files
            .iter()
            .map(|row| row.table_id)
            .chain(self.inline.table_ids())
            .chain(self.moved_tables())
            .collect::<BTreeSet<_>>();
        for table in tables {
            keys.extend([
                current_table_row_key(catalog, table),
                table_next_row_id_key(catalog, table),
                table_file_stats_version_key(catalog, table),
                table_stats_key(catalog, table),
            ]);
        }
        keys.extend(self.inline.build_read_keys(catalog));
        keys.sort_unstable();
        keys.dedup();
        keys
    }
}

#[cfg(feature = "foundationdb")]
fn inline_section_payload(
    intent: &RuntimeCommitAttemptIntent,
    section: &RuntimeInlineIntent,
    table_id_remaps: &BTreeMap<TableId, TableId>,
) -> CatalogResult<Vec<u8>> {
    let payload = remap_inline_payload(section.operation, &section.payload, table_id_remaps)?;
    let has_rows = section.operation == RuntimeInlineOperation::RegisterInlineRows;
    payload_with_commit_header(
        intent,
        section.operation.name(),
        &payload,
        has_rows,
        has_rows,
    )
}

/// Stages the inline tables that the attempt registers, and returns the size of
/// the response to its inline sections.
#[cfg(feature = "foundationdb")]
fn stage_inline_registrations(
    unit: &FdbCommitUnit,
    intent: &RuntimeCommitAttemptIntent,
    table_id_remaps: &BTreeMap<TableId, TableId>,
    inline: &RuntimeInlineMutations,
) -> CatalogResult<usize> {
    let mut output_bytes = 0;
    for section in &intent.inline_payloads {
        if section.operation == RuntimeInlineOperation::RegisterInlineTables {
            let payload = inline_section_payload(intent, section, table_id_remaps)?;
            output_bytes += stage_inline_table_registrations(unit, &payload)?.len();
        }
    }
    if !inline.rows.is_empty() {
        output_bytes += format!("inline_chunk_count={}\n", inline.rows.len()).len();
    }
    if !inline.deletes.is_empty() {
        output_bytes += "deleted_inline_row_count=0\nrewritten_inline_payload_count=0\n".len();
    }
    Ok(output_bytes)
}

#[cfg(test)]
pub(super) fn commit_metadata_intents_with_kv(
    kv: &mut impl CommitAttemptTableReplacements,
    catalog: CatalogId,
    intent: &RuntimeCommitAttemptIntent,
) -> CatalogResult<CommitMetadataResult> {
    let latest = crate::latest_snapshot(kv, catalog)?
        .ok_or(crate::CatalogError::NotFound("catalog snapshot"))?;
    let current = current_catalog_state(kv, catalog, latest)?;
    let (changes, result) = plan_metadata_intents(kv, catalog, intent, &current)?;
    kv.commit_metadata_changes(
        catalog,
        commit_attempt_sequence(intent.proposed_commit_snapshot)?,
        &intent.commit_metadata,
        changes,
    )?;
    Ok(result)
}
