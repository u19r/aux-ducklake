use crate::{
    CatalogError, CatalogResult, CommitAttemptId, DuckLakeSnapshotId, SnapshotCommitMetadata,
    runtime_commit_attempt_ops::*,
    runtime_data_mutation_ops::{
        data_mutation_payload_values, proposed_commit_snapshot_covering_inline_flushes,
    },
    runtime_snapshot_range::ProposedCommitSnapshot,
    runtime_tabular_payload::{TabularPayload, parse_u64_field, parse_uuid_u128_field},
    snapshot_expiry::parse_snapshot_ranges,
};
pub(crate) fn commit_attempt_intent(payload: &[u8]) -> CatalogResult<RuntimeCommitAttemptIntent> {
    let mut read_snapshot = None;
    let mut proposed_commit_snapshot = None;
    let mut recovery_attempt_id = None;
    let mut sections = CommitAttemptSections::default();
    let mut commit_metadata = SnapshotCommitMetadata::default();
    let mut schema_changed = false;
    let mut expired_snapshots = Vec::new();
    let mut current_section: Option<RuntimeCommitAttemptSection> = None;

    for row in TabularPayload::new(COMMIT_ATTEMPT, payload)? {
        let row = row?;
        let fields = row.fields();
        match fields.as_slice() {
            ["read_snapshot", snapshot_id] => {
                read_snapshot = Some(DuckLakeSnapshotId(parse_u64_field(
                    COMMIT_ATTEMPT,
                    snapshot_id,
                    "read snapshot id",
                )?));
            }
            ["commit_snapshot", snapshot_id] => {
                proposed_commit_snapshot = Some(ProposedCommitSnapshot::new(CommitAttemptId(
                    parse_u64_field(COMMIT_ATTEMPT, snapshot_id, "commit snapshot id")?.into(),
                )));
            }
            ["recovery_attempt", attempt_id] => {
                recovery_attempt_id = Some(CommitAttemptId(parse_uuid_u128_field(
                    COMMIT_ATTEMPT,
                    attempt_id,
                    "recovery attempt id",
                )?));
            }
            ["commit_author", author] => {
                commit_metadata.author = Some((*author).to_owned());
            }
            ["commit_message", message] => {
                commit_metadata.commit_message = Some((*message).to_owned());
            }
            ["commit_extra_info", extra_info] => {
                commit_metadata.commit_extra_info = Some((*extra_info).to_owned());
            }
            ["changes_made", changes] => {
                commit_metadata.changes_made = Some((*changes).to_owned());
            }
            ["schema_changed"] => schema_changed = true,
            ["expired_snapshots", ids] => {
                expired_snapshots = parse_snapshot_ranges(ids)?;
            }
            ["metadata", operation] => {
                sections.finish(current_section.take())?;
                current_section = Some(RuntimeCommitAttemptSection::metadata(operation)?);
            }
            ["data_mutation"] => {
                sections.finish(current_section.take())?;
                current_section = Some(RuntimeCommitAttemptSection::data_mutation());
            }
            ["column_mappings"] => {
                sections.finish(current_section.take())?;
                current_section = Some(RuntimeCommitAttemptSection::column_mappings());
            }
            ["reserved_ids"] => {
                sections.finish(current_section.take())?;
                current_section = Some(RuntimeCommitAttemptSection::ReservedIds {
                    payload: Vec::new(),
                });
            }
            ["config_options"] => {
                sections.finish(current_section.take())?;
                current_section = Some(RuntimeCommitAttemptSection::ConfigOptions {
                    payload: Vec::new(),
                });
            }
            ["inline", operation] => {
                sections.finish(current_section.take())?;
                current_section = Some(RuntimeCommitAttemptSection::inline(operation)?);
            }
            ["compaction", operation] => {
                sections.finish(current_section.take())?;
                current_section = Some(RuntimeCommitAttemptSection::compaction(operation)?);
            }
            _ => {
                let Some(section) = current_section.as_mut() else {
                    return Err(CatalogError::Decode(format!(
                        "{COMMIT_ATTEMPT} payload row appears before an intent section"
                    )));
                };
                section.push_tabular_row(row.line());
            }
        }
    }
    sections.finish(current_section)?;
    let CommitAttemptSections {
        metadata_intents,
        compaction_intents,
        data_mutation_payload,
        inline_payloads,
        column_mapping_payload,
        config_option_payload,
        reserved_id_payload,
    } = sections;
    let mut proposed_commit_snapshot = proposed_commit_snapshot.ok_or_else(|| {
        CatalogError::Decode(format!(
            "{COMMIT_ATTEMPT} payload requires commit_snapshot row"
        ))
    })?;
    if !data_mutation_payload.is_empty() {
        let data_mutation = data_mutation_payload_values(&data_mutation_payload)?;
        proposed_commit_snapshot = proposed_commit_snapshot_covering_inline_flushes(
            Some(proposed_commit_snapshot),
            &data_mutation.inline_flushes,
        )
        .ok_or_else(|| {
            CatalogError::Decode(
                "CommitAttempt proposed snapshot resolution unexpectedly returned no snapshot"
                    .to_owned(),
            )
        })?;
    }
    Ok(RuntimeCommitAttemptIntent {
        snapshot_fence: None,
        read_snapshot,
        proposed_commit_snapshot,
        recovery_attempt_id,
        commit_metadata,
        schema_changed,
        metadata_intents,
        compaction_intents,
        data_mutation_payload,
        inline_payloads,
        column_mapping_payload,
        config_option_payload,
        reserved_id_payload,
        expired_snapshots,
    })
}

pub(super) enum RuntimeCommitAttemptSection {
    Metadata {
        operation: RuntimeMetadataOperation,
        payload: Vec<u8>,
    },
    Compaction {
        operation: RuntimeCompactionOperation,
        payload: Vec<u8>,
    },
    DataMutation {
        payload: Vec<u8>,
    },
    Inline {
        operation: RuntimeInlineOperation,
        payload: Vec<u8>,
    },
    ColumnMappings {
        payload: Vec<u8>,
    },
    ConfigOptions {
        payload: Vec<u8>,
    },
    ReservedIds {
        payload: Vec<u8>,
    },
}

impl RuntimeCommitAttemptSection {
    fn metadata(operation: &str) -> CatalogResult<Self> {
        Ok(Self::Metadata {
            operation: RuntimeMetadataOperation::parse(operation)?,
            payload: Vec::new(),
        })
    }

    fn data_mutation() -> Self {
        Self::DataMutation {
            payload: Vec::new(),
        }
    }

    fn column_mappings() -> Self {
        Self::ColumnMappings {
            payload: Vec::new(),
        }
    }

    fn compaction(operation: &str) -> CatalogResult<Self> {
        Ok(Self::Compaction {
            operation: RuntimeCompactionOperation::parse(operation)?,
            payload: Vec::new(),
        })
    }

    fn inline(operation: &str) -> CatalogResult<Self> {
        Ok(Self::Inline {
            operation: RuntimeInlineOperation::parse(operation)?,
            payload: Vec::new(),
        })
    }

    fn push_tabular_row(&mut self, line: &str) {
        let payload = match self {
            Self::Metadata { payload, .. }
            | Self::Compaction { payload, .. }
            | Self::DataMutation { payload }
            | Self::ColumnMappings { payload }
            | Self::ConfigOptions { payload }
            | Self::ReservedIds { payload }
            | Self::Inline { payload, .. } => payload,
        };
        if !payload.is_empty() {
            payload.push(b'\n');
        }
        payload.extend_from_slice(line.as_bytes());
    }
}

/// The finished sections of one payload, in payload order.
#[derive(Default)]
struct CommitAttemptSections {
    metadata_intents: Vec<RuntimeMetadataIntent>,
    compaction_intents: Vec<RuntimeCompactionIntent>,
    data_mutation_payload: Vec<u8>,
    inline_payloads: Vec<RuntimeInlineIntent>,
    column_mapping_payload: Vec<u8>,
    config_option_payload: Vec<u8>,
    reserved_id_payload: Vec<u8>,
}

impl CommitAttemptSections {
    fn finish(&mut self, section: Option<RuntimeCommitAttemptSection>) -> CatalogResult<()> {
        match section {
            None => {}
            Some(RuntimeCommitAttemptSection::Metadata { operation, payload }) => {
                self.metadata_intents
                    .push(RuntimeMetadataIntent { operation, payload });
            }
            Some(RuntimeCommitAttemptSection::Compaction { operation, payload }) => {
                self.compaction_intents
                    .push(RuntimeCompactionIntent { operation, payload });
            }
            Some(RuntimeCommitAttemptSection::Inline { operation, payload }) => {
                self.inline_payloads
                    .push(RuntimeInlineIntent { operation, payload });
            }
            Some(RuntimeCommitAttemptSection::DataMutation { payload }) => {
                set_single_section(&mut self.data_mutation_payload, payload, "data_mutation")?;
            }
            Some(RuntimeCommitAttemptSection::ColumnMappings { payload }) => {
                set_single_section(&mut self.column_mapping_payload, payload, "column_mappings")?;
            }
            Some(RuntimeCommitAttemptSection::ConfigOptions { payload }) => {
                set_single_section(&mut self.config_option_payload, payload, "config_options")?;
            }
            Some(RuntimeCommitAttemptSection::ReservedIds { payload }) => {
                set_single_section(&mut self.reserved_id_payload, payload, "reserved_ids")?;
            }
        }
        Ok(())
    }
}

fn set_single_section(target: &mut Vec<u8>, payload: Vec<u8>, name: &str) -> CatalogResult<()> {
    if !target.is_empty() {
        return Err(CatalogError::Decode(format!(
            "CommitAttempt payload contains multiple {name} sections"
        )));
    }
    *target = payload;
    Ok(())
}
