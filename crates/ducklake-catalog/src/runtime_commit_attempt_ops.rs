use crate::{
    CatalogError, CatalogResult, CommitAttemptId, DuckLakeSnapshotId, SnapshotCommitMetadata,
    runtime_object_ops::{
        CHANGE_VIEW_COMMENT, CREATE_MACROS, CREATE_VIEWS, DROP_MACROS, DROP_TABLES, DROP_VIEWS,
        RENAME_VIEWS,
    },
    runtime_schema_change_payload::{
        CHANGE_COMMENTS, CHANGE_PARTITION_KEYS, CHANGE_SORT_KEYS, DROP_COLUMNS, RENAME_TABLES,
        WRITE_COLUMNS,
    },
    runtime_schema_ops::{CREATE_SCHEMAS, DROP_SCHEMAS},
    runtime_snapshot_range::ProposedCommitSnapshot,
    runtime_table_ops::CREATE_TABLES,
    runtime_trace::RuntimeSpan,
};

const COMMIT_ATTEMPT: &str = "CommitAttempt";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RuntimeCommitAttemptIntent {
    pub(crate) snapshot_fence: Option<crate::snapshot_fence::SnapshotFence>,
    pub(crate) read_snapshot: Option<DuckLakeSnapshotId>,
    pub(crate) proposed_commit_snapshot: ProposedCommitSnapshot,
    pub(crate) recovery_attempt_id: Option<CommitAttemptId>,
    pub(crate) commit_metadata: SnapshotCommitMetadata,
    /// DuckLake also counts changes that cancel out within a transaction.
    pub(crate) schema_changed: bool,
    pub(crate) metadata_intents: Vec<RuntimeMetadataIntent>,
    pub(crate) compaction_intents: Vec<RuntimeCompactionIntent>,
    pub(crate) data_mutation_payload: Vec<u8>,
    pub(crate) inline_payloads: Vec<RuntimeInlineIntent>,
    pub(crate) column_mapping_payload: Vec<u8>,
    pub(crate) config_option_payload: Vec<u8>,
    pub(crate) reserved_id_payload: Vec<u8>,
    /// Snapshots that expire with this commit.
    pub(crate) expired_snapshots: Vec<crate::snapshot_expiry::SnapshotRange>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RuntimeMetadataIntent {
    pub(crate) operation: RuntimeMetadataOperation,
    pub(crate) payload: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RuntimeMetadataOperation {
    CreateSchemas,
    DropSchemas,
    CreateTables,
    DropTables,
    CreateViews,
    DropViews,
    RenameViews,
    CreateMacros,
    DropMacros,
    WriteColumns,
    RenameTables,
    ChangeComments,
    ChangeViewComment,
    DropColumns,
    ChangeSortKeys,
    ChangePartitionKeys,
}

impl RuntimeMetadataOperation {
    fn parse(operation: &str) -> CatalogResult<Self> {
        match operation {
            CREATE_SCHEMAS => Ok(Self::CreateSchemas),
            DROP_SCHEMAS => Ok(Self::DropSchemas),
            CREATE_TABLES => Ok(Self::CreateTables),
            DROP_TABLES => Ok(Self::DropTables),
            CREATE_MACROS => Ok(Self::CreateMacros),
            DROP_MACROS => Ok(Self::DropMacros),
            CREATE_VIEWS => Ok(Self::CreateViews),
            DROP_VIEWS => Ok(Self::DropViews),
            RENAME_VIEWS => Ok(Self::RenameViews),
            WRITE_COLUMNS => Ok(Self::WriteColumns),
            RENAME_TABLES => Ok(Self::RenameTables),
            CHANGE_COMMENTS => Ok(Self::ChangeComments),
            CHANGE_VIEW_COMMENT => Ok(Self::ChangeViewComment),
            DROP_COLUMNS => Ok(Self::DropColumns),
            CHANGE_SORT_KEYS => Ok(Self::ChangeSortKeys),
            CHANGE_PARTITION_KEYS => Ok(Self::ChangePartitionKeys),
            _ => Err(CatalogError::InvalidMutation(format!(
                "CommitAttempt does not support metadata operation {operation}"
            ))),
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::CreateSchemas => CREATE_SCHEMAS,
            Self::DropSchemas => DROP_SCHEMAS,
            Self::CreateTables => CREATE_TABLES,
            Self::DropTables => DROP_TABLES,
            Self::CreateMacros => CREATE_MACROS,
            Self::DropMacros => DROP_MACROS,
            Self::CreateViews => CREATE_VIEWS,
            Self::DropViews => DROP_VIEWS,
            Self::RenameViews => RENAME_VIEWS,
            Self::WriteColumns => WRITE_COLUMNS,
            Self::RenameTables => RENAME_TABLES,
            Self::ChangeComments => CHANGE_COMMENTS,
            Self::ChangeViewComment => CHANGE_VIEW_COMMENT,
            Self::DropColumns => DROP_COLUMNS,
            Self::ChangeSortKeys => CHANGE_SORT_KEYS,
            Self::ChangePartitionKeys => CHANGE_PARTITION_KEYS,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RuntimeInlineIntent {
    pub(crate) operation: RuntimeInlineOperation,
    pub(crate) payload: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RuntimeInlineOperation {
    RegisterInlineTables,
    RegisterInlineRows,
    DeleteInlineRows,
}

impl RuntimeInlineOperation {
    fn parse(operation: &str) -> CatalogResult<Self> {
        match operation {
            "RegisterInlineTables" => Ok(Self::RegisterInlineTables),
            "RegisterInlineRows" => Ok(Self::RegisterInlineRows),
            "DeleteInlineRows" => Ok(Self::DeleteInlineRows),
            _ => Err(CatalogError::InvalidMutation(format!(
                "CommitAttempt does not support inline operation {operation}"
            ))),
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::RegisterInlineTables => "RegisterInlineTables",
            Self::RegisterInlineRows => "RegisterInlineRows",
            Self::DeleteInlineRows => "DeleteInlineRows",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RuntimeCompactionIntent {
    pub(crate) operation: RuntimeCompactionOperation,
    pub(crate) payload: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RuntimeCompactionOperation {
    MergeAdjacentFiles,
    RewriteDeleteFiles,
}

impl RuntimeCompactionOperation {
    fn parse(operation: &str) -> CatalogResult<Self> {
        match operation {
            "MergeAdjacentFiles" => Ok(Self::MergeAdjacentFiles),
            "RewriteDeleteFiles" => Ok(Self::RewriteDeleteFiles),
            _ => Err(CatalogError::InvalidMutation(format!(
                "CommitAttempt does not support compaction operation {operation}"
            ))),
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::MergeAdjacentFiles => "MergeAdjacentFiles",
            Self::RewriteDeleteFiles => "RewriteDeleteFiles",
        }
    }
}

pub(crate) mod metadata_conflicts;
mod orchestration;
mod parsing;
mod payload_remap;
mod table_assembly;
pub(crate) mod table_commit;

#[cfg(any(test, feature = "foundationdb"))]
use metadata_conflicts::*;
pub(crate) use orchestration::*;
pub(crate) use parsing::*;
#[cfg(feature = "foundationdb")]
pub(crate) use payload_remap::ReservedIds;
use payload_remap::*;
use table_assembly::*;
use table_commit::*;
#[cfg(all(test, feature = "foundationdb"))]
mod atomicity_tests;
#[cfg(test)]
#[path = "runtime_commit_attempt_ops_tests.rs"]
mod runtime_commit_attempt_ops_tests;
