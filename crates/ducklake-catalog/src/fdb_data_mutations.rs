use crate::{
    DataFileId, DataFileRow, DeleteFileRow, FdbOrderedCatalogKv, FileColumnStatsRow,
    FilePartitionValueRow, InlineFileDeletionRow, InlineTableFlush,
    conflict_watermarks::stage_fdb_max_file_id_watermark,
    fdb_inline_tables::{InlineTableDeletePayload, InlineTablePayload},
    maintenance::ScheduledDataFileCleanupKind,
    snapshot_operations::SnapshotOperationKind,
};

#[derive(Debug, Default)]
struct FdbFileIdWatermark {
    candidate: Option<u64>,
}

impl FdbFileIdWatermark {
    fn observe(&mut self, value: u64) {
        self.candidate = Some(
            self.candidate
                .map_or(value, |candidate| candidate.max(value)),
        );
    }

    fn stage(
        self,
        kv: &FdbOrderedCatalogKv,
        trx: &foundationdb::Transaction,
        catalog: crate::CatalogId,
    ) {
        if let Some(candidate) = self.candidate {
            stage_fdb_max_file_id_watermark(kv, trx, catalog, candidate);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FdbExpiredDeleteFile {
    pub table_id: crate::TableId,
    pub delete_file: DeleteFileRow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExpiredObjectCleanupPolicy {
    Schedule(ScheduledDataFileCleanupKind),
    Preserve,
}

#[derive(Debug, Clone, Default)]
pub struct FdbDataMutation {
    pub data_files: Vec<DataFileRow>,
    pub delete_files: Vec<DeleteFileRow>,
    pub inline_flushes: Vec<InlineTableFlush>,
    pub partition_values: Vec<FilePartitionValueRow>,
    pub inline_file_deletions: Vec<InlineFileDeletionRow>,
    pub file_column_stats: Vec<FileColumnStatsRow>,
    pub dropped_data_file_ids: Vec<DataFileId>,
}

impl FdbDataMutation {
    #[must_use]
    pub fn new(
        data_files: Vec<DataFileRow>,
        delete_files: Vec<DeleteFileRow>,
        inline_flushes: Vec<InlineTableFlush>,
        partition_values: Vec<FilePartitionValueRow>,
        dropped_data_file_ids: Vec<DataFileId>,
    ) -> Self {
        Self {
            data_files,
            delete_files,
            inline_flushes,
            partition_values,
            dropped_data_file_ids,
            ..Self::default()
        }
    }

    fn is_empty(&self) -> bool {
        self.inline_flushes.is_empty() && self.has_only_inline_flushes()
    }

    fn has_only_inline_flushes(&self) -> bool {
        self.data_files.is_empty()
            && self.delete_files.is_empty()
            && self.partition_values.is_empty()
            && self.inline_file_deletions.is_empty()
            && self.file_column_stats.is_empty()
            && self.dropped_data_file_ids.is_empty()
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct FdbMutationReadContext {
    pub(crate) snapshot_fence: Option<crate::snapshot_fence::SnapshotFence>,
    pub(crate) order: Option<crate::CatalogOrderId>,
    pub(crate) data_files: Vec<DataFileRow>,
    pub(crate) append_partitions: Vec<FdbAppendPartitionExpectation>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FdbAppendPartitionExpectation {
    pub(crate) data_file_id: DataFileId,
    pub(crate) table_id: crate::TableId,
    pub(crate) partition_table_id: Option<crate::TableId>,
    pub(crate) partition_id: Option<u64>,
    pub(crate) value_count: usize,
    /// The transaction gave the table this spec, or flushes inline rows, which
    /// keep the spec that they were written under.
    pub(crate) allows_other_specs: bool,
}

impl FdbAppendPartitionExpectation {
    /// Only a writer that has not seen the current table must match its spec.
    pub(crate) fn is_valid_for(
        self,
        table: &crate::TableRow,
        read_order: Option<crate::CatalogOrderId>,
    ) -> bool {
        if table.table_id != self.table_id {
            return false;
        }
        let writer_saw_table =
            read_order.is_some_and(|read_order| table.validity.begin_order <= read_order);
        if self.allows_other_specs || writer_saw_table {
            return true;
        }
        match &table.partition {
            Some(partition) => {
                self.partition_table_id == Some(self.table_id)
                    && self.partition_id == Some(partition.partition_id)
                    && self.value_count == partition.fields.len()
            }
            None => {
                self.partition_table_id.is_none()
                    && self.partition_id.is_none()
                    && self.value_count == 0
            }
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct FdbMutationPlan {
    mutation: FdbDataMutation,
    expired_delete_files: Vec<FdbExpiredDeleteFile>,
    snapshot_operations: Vec<(SnapshotOperationKind, crate::TableId)>,
    row_id_overlap_policy: RowIdOverlapPolicy,
    expired_object_cleanup_policy: ExpiredObjectCleanupPolicy,
    read_context: FdbMutationReadContext,
    inline_mutation: FdbInlineMutation,
}

impl FdbMutationPlan {
    fn is_empty(&self) -> bool {
        self.mutation.is_empty()
            && self.expired_delete_files.is_empty()
            && self.inline_mutation.is_empty()
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct FdbInlineMutation {
    pub(crate) tables: Vec<crate::TableRow>,
    pub(crate) payloads: Vec<InlineTablePayload>,
    pub(crate) deletes: Vec<InlineTableDeletePayload>,
}

impl FdbInlineMutation {
    fn is_empty(&self) -> bool {
        self.tables.is_empty() && self.payloads.is_empty() && self.deletes.is_empty()
    }
}

#[derive(Default)]
pub(crate) struct FdbCompactionMutation {
    pub data_files: Vec<DataFileRow>,
    pub partition_values: Vec<FilePartitionValueRow>,
    pub file_column_stats: Vec<FileColumnStatsRow>,
    pub dropped_data_files: Vec<DataFileRow>,
}

#[derive(Default)]
pub(crate) struct FdbRewriteDeleteMutation {
    pub data_files: Vec<DataFileRow>,
    pub partition_values: Vec<FilePartitionValueRow>,
    pub inline_file_deletions: Vec<InlineFileDeletionRow>,
    pub file_column_stats: Vec<FileColumnStatsRow>,
    pub dropped_data_files: Vec<DataFileRow>,
    pub expired_delete_files: Vec<FdbExpiredDeleteFile>,
    pub table_ids: Vec<crate::TableId>,
}

mod commit;
mod entrypoints;
mod sizing;
mod validation;

pub(crate) use commit::{StagedDataMutation, stage_data_mutation};
use sizing::*;
use validation::*;
#[cfg(test)]
#[path = "fdb_data_mutations_tests.rs"]
mod tests;
