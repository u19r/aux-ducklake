use std::collections::HashSet;

use foundationdb::options::MutationType;

use crate::{
    CatalogError, CatalogId, CatalogResult, CommitAttemptId, DataFileRow, DeleteFileRow,
    DroppedTable, FdbOrderedCatalogKv, OrderedCatalogKv, TableId, TableRow,
    data_file_store::list_current_data_files,
    fdb_commit_unit::{FdbCommitOutcome, FdbCommitRequest},
    fdb_data_mutation_staging::{
        CurrentDeleteFile, stage_expired_data_file, stage_expired_delete_file,
    },
    fdb_tables::{
        recover_committed_tables, stage_remove_current_table_name, stage_remove_current_table_row,
        stage_table_visibility_end,
    },
    fdb_versionstamp::versionstamped_value,
    keys::{current_delete_file_key, table_object_key},
    runtime_commit_attempt_ops::table_commit::MetadataCommitChanges,
    runtime_metadata_ops::stored_table_stats::clear_table_stats,
    schema_version_state::stage_fdb_next_schema_version,
    table_store::load_current_table_row,
};

impl FdbOrderedCatalogKv {
    pub fn drop_tables_versionstamped(
        &self,
        catalog: CatalogId,
        table_ids: &[TableId],
    ) -> CatalogResult<Vec<DroppedTable>> {
        self.drop_tables_versionstamped_at(catalog, table_ids, None)
    }

    pub fn drop_tables_versionstamped_at(
        &self,
        catalog: CatalogId,
        table_ids: &[TableId],
        commit_raw_snapshot: Option<crate::RawSnapshotSequence>,
    ) -> CatalogResult<Vec<DroppedTable>> {
        if table_ids.is_empty() {
            return Ok(Vec::new());
        }
        reject_duplicate_table_ids(table_ids)?;
        let request = FdbCommitRequest::standalone(catalog, commit_raw_snapshot);
        let outcome = self.commit_unit(&request, |unit| {
            let drops = table_ids
                .iter()
                .map(|table_id| {
                    let table = load_current_table_row(&unit.kv, catalog, *table_id)?
                        .ok_or(CatalogError::NotFound("table"))?;
                    prepare_table_drop(&unit.kv, catalog, table, unit.snapshot.order)
                })
                .collect::<CatalogResult<Vec<_>>>()?;
            stage_fdb_next_schema_version(&unit.kv, &unit.trx, catalog, &unit.snapshot)?;
            for drop in &drops {
                stage_drop(&unit.kv, &unit.trx, catalog, drop)?;
            }
            unit.mark_changed();
            Ok(drops)
        })?;
        let FdbCommitOutcome::Committed { staged, order } = outcome else {
            return Ok(Vec::new());
        };
        Ok(staged
            .into_iter()
            .map(|drop| drop.into_dropped_table(order))
            .collect())
    }

    pub fn replace_tables_versionstamped(
        &self,
        catalog: CatalogId,
        table_ids: &[TableId],
        tables: Vec<TableRow>,
        commit_raw_snapshot: Option<crate::RawSnapshotSequence>,
    ) -> CatalogResult<Vec<TableRow>> {
        self.replace_tables_versionstamped_recoverable(
            catalog,
            table_ids,
            tables,
            commit_raw_snapshot,
            None,
            None,
        )
    }

    /// Drops `table_ids` and creates `tables` in one commit. A repeated call
    /// with the same `recovery_id` returns the tables of the first one.
    pub fn replace_tables_versionstamped_recoverable(
        &self,
        catalog: CatalogId,
        table_ids: &[TableId],
        tables: Vec<TableRow>,
        commit_raw_snapshot: Option<crate::RawSnapshotSequence>,
        commit_metadata: Option<&crate::SnapshotCommitMetadata>,
        recovery_id: Option<CommitAttemptId>,
    ) -> CatalogResult<Vec<TableRow>> {
        if table_ids.is_empty() && tables.is_empty() {
            return Ok(Vec::new());
        }
        reject_duplicate_table_ids(table_ids)?;
        let request = FdbCommitRequest {
            commit_metadata: commit_metadata.cloned().unwrap_or_default(),
            recovery_id,
            ..FdbCommitRequest::standalone(catalog, commit_raw_snapshot)
        };
        let outcome = self.commit_metadata_plan(&request, |_| {
            Ok(MetadataCommitChanges {
                public_schema_changed: true,
                dropped_table_ids: table_ids.to_vec(),
                created_tables: tables.clone(),
                ..MetadataCommitChanges::default()
            })
        })?;
        match outcome {
            FdbCommitOutcome::Committed { order, .. } => Ok(tables
                .into_iter()
                .map(|mut table| {
                    table.validity = crate::ValidityWindow::new(order, None);
                    table
                })
                .collect()),
            FdbCommitOutcome::AlreadyCommitted(receipt) => {
                recover_committed_tables(self, catalog, receipt.order, &tables)
            }
            FdbCommitOutcome::Unchanged(()) => Ok(Vec::new()),
        }
    }
}

pub(crate) struct PreparedTableDrop {
    pub(crate) table: TableRow,
    data_files: Vec<DataFileRow>,
    delete_files: Vec<DeleteFileRow>,
}

impl PreparedTableDrop {
    fn new(
        mut table: TableRow,
        files: Vec<DataFileRow>,
        delete_files: Vec<DeleteFileRow>,
        placeholder: crate::CatalogOrderId,
    ) -> Self {
        table.validity.end_order = Some(placeholder);
        let mut data_files = Vec::with_capacity(files.len());
        for file in files {
            let mut data_file = file;
            data_file.validity.end_order = Some(placeholder);
            data_files.push(data_file);
        }
        let delete_files = delete_files
            .into_iter()
            .map(|mut delete_file| {
                delete_file.validity.end_order = Some(placeholder);
                delete_file
            })
            .collect();
        Self {
            table,
            data_files,
            delete_files,
        }
    }

    fn into_dropped_table(mut self, order: crate::CatalogOrderId) -> DroppedTable {
        self.table.validity.end_order = Some(order);
        DroppedTable {
            table: self.table,
            expired_data_file_count: self.data_files.len(),
            expired_delete_file_count: self.delete_files.len(),
        }
    }
}

pub(crate) fn prepare_table_drop(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    table: TableRow,
    placeholder: crate::CatalogOrderId,
) -> CatalogResult<PreparedTableDrop> {
    let data_files = list_current_data_files(kv, catalog, table.table_id)?;
    let delete_files = current_delete_files_for_data_files(kv, catalog, &data_files)?;
    Ok(PreparedTableDrop::new(
        table,
        data_files,
        delete_files,
        placeholder,
    ))
}

fn current_delete_files_for_data_files(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    data_files: &[DataFileRow],
) -> CatalogResult<Vec<DeleteFileRow>> {
    if data_files.is_empty() {
        return Ok(Vec::new());
    }
    let keys = data_files
        .iter()
        .map(|file| current_delete_file_key(catalog, file.data_file_id))
        .collect::<Vec<_>>();
    kv.batch_get(&keys)?
        .into_iter()
        .flatten()
        .map(|value| DeleteFileRow::decode(&value))
        .collect()
}

pub(crate) fn stage_drop(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    drop: &PreparedTableDrop,
) -> CatalogResult<()> {
    for row in &drop.data_files {
        stage_expired_data_file(kv, trx, catalog, row)?;
    }
    let delete_files =
        CurrentDeleteFile::with_timeline_keys(kv, catalog, drop.delete_files.clone())?;
    for delete_file in &delete_files {
        stage_expired_delete_file(kv, trx, catalog, drop.table.table_id, delete_file)?;
    }
    trx.atomic_op(
        &kv.namespaced_key(&table_object_key(
            catalog,
            drop.table.table_id,
            drop.table.validity.begin_order,
        )),
        &versionstamped_value(&drop.table.encode(), TableRow::END_ORDER_BYTES_OFFSET)?,
        MutationType::SetVersionstampedValue,
    );
    stage_table_visibility_end(kv, trx, catalog, &drop.table)?;
    stage_remove_current_table_name(kv, trx, catalog, &drop.table);
    stage_remove_current_table_row(kv, trx, catalog, drop.table.table_id);
    clear_table_stats(kv, trx, catalog, drop.table.table_id)?;
    Ok(())
}

fn reject_duplicate_table_ids(table_ids: &[TableId]) -> CatalogResult<()> {
    let mut seen = HashSet::with_capacity(table_ids.len());
    for table_id in table_ids {
        if !seen.insert(*table_id) {
            return Err(CatalogError::InvalidMutation(format!(
                "table {} is listed more than once for drop",
                table_id.0
            )));
        }
    }
    Ok(())
}
