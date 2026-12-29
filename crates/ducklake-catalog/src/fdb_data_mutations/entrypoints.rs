use std::collections::BTreeSet;

use crate::{
    CatalogId, CatalogResult, CommitAttemptId, DataMutationCommit, FdbOrderedCatalogKv,
    fdb_commit_unit::FdbCommitRequest, fdb_data_mutations::*,
    maintenance::ScheduledDataFileCleanupKind, snapshot_operations::SnapshotOperationKind,
};

impl FdbOrderedCatalogKv {
    /// Publishes `mutation` as a commit of its own. The commit takes the
    /// proposed snapshot id when it is still free, or else the next one. A
    /// repeated `attempt_id` finds the first commit and publishes nothing.
    pub fn commit_data_mutation_versionstamped(
        &self,
        catalog: CatalogId,
        attempt_id: Option<CommitAttemptId>,
        mutation: FdbDataMutation,
    ) -> CatalogResult<DataMutationCommit> {
        let plan = FdbMutationPlan::for_mutation(
            mutation,
            FdbInlineMutation::default(),
            FdbMutationReadContext::default(),
        );
        let request = FdbCommitRequest {
            recovery_id: attempt_id,
            ..FdbCommitRequest::proposed(catalog, attempt_id)?
        };
        self.commit_data_mutation_plan(&request, |_| Ok(plan.clone()))
    }
}

impl FdbMutationPlan {
    pub(crate) fn for_mutation(
        mutation: FdbDataMutation,
        inline_mutation: FdbInlineMutation,
        read_context: FdbMutationReadContext,
    ) -> Self {
        Self {
            mutation,
            expired_delete_files: Vec::new(),
            snapshot_operations: Vec::new(),
            row_id_overlap_policy: RowIdOverlapPolicy::RejectCurrentOverlaps,
            expired_object_cleanup_policy: ExpiredObjectCleanupPolicy::Schedule(
                ScheduledDataFileCleanupKind::UnreachableOnly,
            ),
            read_context,
            inline_mutation,
        }
    }

    pub(crate) fn for_compaction(compaction: FdbCompactionMutation) -> Self {
        let merged_tables = compaction
            .dropped_data_files
            .iter()
            .map(|file| file.table_id)
            .collect::<BTreeSet<_>>();
        Self {
            mutation: FdbDataMutation {
                data_files: compaction.data_files,
                partition_values: compaction.partition_values,
                file_column_stats: compaction.file_column_stats,
                dropped_data_file_ids: data_file_ids(&compaction.dropped_data_files),
                ..FdbDataMutation::default()
            },
            expired_delete_files: Vec::new(),
            snapshot_operations: merged_tables
                .into_iter()
                .map(|table_id| (SnapshotOperationKind::MergeAdjacent, table_id))
                .collect(),
            row_id_overlap_policy: RowIdOverlapPolicy::TrustCompactionReplacementRows,
            expired_object_cleanup_policy: ExpiredObjectCleanupPolicy::Schedule(
                ScheduledDataFileCleanupKind::CompactionReplacement,
            ),
            read_context: FdbMutationReadContext {
                data_files: compaction.dropped_data_files,
                ..FdbMutationReadContext::default()
            },
            inline_mutation: FdbInlineMutation::default(),
        }
    }

    pub(crate) fn for_rewrite_delete(rewrite: FdbRewriteDeleteMutation) -> Self {
        Self {
            mutation: FdbDataMutation {
                data_files: rewrite.data_files,
                partition_values: rewrite.partition_values,
                inline_file_deletions: rewrite.inline_file_deletions,
                file_column_stats: rewrite.file_column_stats,
                dropped_data_file_ids: data_file_ids(&rewrite.dropped_data_files),
                ..FdbDataMutation::default()
            },
            expired_delete_files: rewrite.expired_delete_files,
            snapshot_operations: rewrite
                .table_ids
                .into_iter()
                .map(|table_id| (SnapshotOperationKind::RewriteDelete, table_id))
                .collect(),
            row_id_overlap_policy: RowIdOverlapPolicy::TrustCompactionReplacementRows,
            expired_object_cleanup_policy: ExpiredObjectCleanupPolicy::Preserve,
            read_context: FdbMutationReadContext {
                data_files: rewrite.dropped_data_files,
                ..FdbMutationReadContext::default()
            },
            inline_mutation: FdbInlineMutation::default(),
        }
    }
}

fn data_file_ids(rows: &[DataFileRow]) -> Vec<DataFileId> {
    rows.iter().map(|row| row.data_file_id).collect()
}
