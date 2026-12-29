use foundationdb::options::MutationType;

use crate::{
    CatalogError, CatalogId, CatalogResult, CommitAttemptId, FdbOrderedCatalogKv,
    RawSnapshotSequence, SnapshotCommitMetadata, TableId, TableRow, TableVersionReplacement,
    ValidityWindow,
    fdb_commit_unit::{FdbCommitRequest, ProposedSequence},
    fdb_data_mutation_staging::stage_table_version,
    fdb_versionstamp::{table_visibility_key_order_offset, versionstamped_value},
    keys::{current_table_name_key, current_table_row_key, table_visibility_key},
    relation_names::encode_current_table_name_value,
    runtime_commit_attempt_ops::table_commit::MetadataCommitChanges,
    table_store::load_current_table_row,
};

impl FdbOrderedCatalogKv {
    pub fn create_table_versionstamped(
        &self,
        catalog: crate::CatalogId,
        table: TableRow,
        commit_raw_snapshot: Option<RawSnapshotSequence>,
    ) -> CatalogResult<TableRow> {
        let mut tables = self.create_tables_versionstamped(
            catalog,
            vec![table],
            commit_raw_snapshot,
            None,
            None,
        )?;
        tables.pop().ok_or_else(|| {
            CatalogError::InvalidMutation("foundationdb table create returned no table".to_owned())
        })
    }

    pub fn create_tables_versionstamped(
        &self,
        catalog: CatalogId,
        tables: Vec<TableRow>,
        commit_raw_snapshot: Option<RawSnapshotSequence>,
        commit_metadata: Option<&SnapshotCommitMetadata>,
        recovery_id: Option<CommitAttemptId>,
    ) -> CatalogResult<Vec<TableRow>> {
        if tables.is_empty() {
            return Ok(Vec::new());
        }
        self.replace_tables_versionstamped_recoverable(
            catalog,
            &[],
            tables,
            commit_raw_snapshot,
            commit_metadata,
            recovery_id,
        )
    }

    /// Replaces table versions. Each `previous` row must still be current.
    pub(crate) fn commit_table_replacements_versionstamped(
        &self,
        catalog: CatalogId,
        previous_sequence: RawSnapshotSequence,
        replacements: Vec<TableVersionReplacement>,
    ) -> CatalogResult<()> {
        if replacements.is_empty() {
            return Ok(());
        }
        let request = FdbCommitRequest {
            sequence: ProposedSequence::Exactly(previous_sequence.next()),
            ..FdbCommitRequest::standalone(catalog, None)
        };
        let public_schema_changed = replacements.iter().any(|replacement| {
            !replacement
                .previous
                .same_user_visible_schema_as(&replacement.next)
        });
        self.commit_metadata_plan(&request, |unit| {
            reject_stale_replacements(&unit.kv, catalog, &replacements)?;
            Ok(MetadataCommitChanges {
                public_schema_changed,
                table_replacements: replacements.clone(),
                ..MetadataCommitChanges::default()
            })
        })
        .map(drop)
    }
}

fn reject_stale_replacements(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    replacements: &[TableVersionReplacement],
) -> CatalogResult<()> {
    for replacement in replacements {
        let current = load_current_table_row(kv, catalog, replacement.table_id)?;
        if current.as_ref() != Some(&replacement.previous) {
            return Err(CatalogError::InvalidMutation(format!(
                "conflict changing table {}: another transaction already changed it",
                replacement.table_id.0
            )));
        }
    }
    Ok(())
}

pub(crate) fn stage_current_table_name(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    table: &TableRow,
) {
    trx.set(
        &kv.namespaced_key(&current_table_name_key(
            catalog,
            table.schema_id,
            &table.name,
        )),
        &encode_current_table_name_value(table.table_id),
    );
}

pub(crate) fn stage_current_table_row(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    table: &TableRow,
) -> CatalogResult<()> {
    stage_table_version(kv, trx, catalog, table.table_id)?;
    trx.atomic_op(
        &kv.namespaced_key(&current_table_row_key(catalog, table.table_id)),
        &versionstamped_value(&table.encode(), TableRow::BEGIN_ORDER_BYTES_OFFSET)?,
        MutationType::SetVersionstampedValue,
    );
    kv.remember_staged_row(
        current_table_row_key(catalog, table.table_id),
        Some(table.encode()),
    );
    Ok(())
}

pub(crate) fn stage_table_visibility_begin(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    table: &TableRow,
) -> CatalogResult<()> {
    trx.atomic_op(
        &kv.versionstamped_key(
            &table_visibility_key(catalog, table.validity.begin_order, table.table_id),
            table_visibility_key_order_offset(catalog),
        )?,
        &versionstamped_value(&table.encode(), TableRow::BEGIN_ORDER_BYTES_OFFSET)?,
        MutationType::SetVersionstampedKey,
    );
    Ok(())
}

pub(crate) fn stage_table_visibility_end(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    table: &TableRow,
) -> CatalogResult<()> {
    trx.atomic_op(
        &kv.namespaced_key(&table_visibility_key(
            catalog,
            table.validity.begin_order,
            table.table_id,
        )),
        &versionstamped_value(&table.encode(), TableRow::END_ORDER_BYTES_OFFSET)?,
        MutationType::SetVersionstampedValue,
    );
    Ok(())
}

pub(crate) fn stage_remove_current_table_name(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    table: &TableRow,
) {
    trx.clear(&kv.namespaced_key(&current_table_name_key(
        catalog,
        table.schema_id,
        &table.name,
    )));
}

pub(crate) fn stage_remove_current_table_row(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    table_id: TableId,
) {
    trx.clear(&kv.namespaced_key(&current_table_row_key(catalog, table_id)));
    kv.remember_staged_row(current_table_row_key(catalog, table_id), None);
}

/// Tables can pass a name on within one commit, so every old name is removed
/// before a new one is stored.
pub(crate) fn stage_table_renames(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    replacements: &[TableVersionReplacement],
) {
    let renamed = replacements
        .iter()
        .filter(|replacement| {
            replacement.previous.schema_id != replacement.next.schema_id
                || !replacement
                    .previous
                    .name
                    .eq_ignore_ascii_case(&replacement.next.name)
        })
        .collect::<Vec<_>>();
    for replacement in &renamed {
        stage_remove_current_table_name(kv, trx, catalog, &replacement.previous);
    }
    for replacement in renamed {
        stage_current_table_name(kv, trx, catalog, &replacement.next);
    }
}

pub(crate) fn table_metadata_recovery_attempt_id(
    operation_tag: u8,
    dropped_table_ids: &[TableId],
    tables: &[TableRow],
) -> Option<CommitAttemptId> {
    if dropped_table_ids.is_empty() && tables.is_empty() {
        return None;
    }
    let mut hash = Fnv1a64::new();
    hash.write_tag(operation_tag);
    for table_id in dropped_table_ids {
        hash.write_tag(1);
        hash.write_u64(table_id.0);
    }
    for table in tables {
        hash.write_tag(2);
        let mut table = table.clone();
        table.table_id = TableId(0);
        table.validity = ValidityWindow::new(crate::CatalogOrderId::uuid_v7(0), None);
        hash.write_bytes(&table.encode());
    }
    Some(CommitAttemptId(
        (u128::from(0x6d65746164617461_u64) << 64) ^ u128::from(hash.finish()),
    ))
}

pub(crate) fn prepare_replacements(
    placeholder: crate::CatalogOrderId,
    replacements: Vec<TableVersionReplacement>,
) -> Vec<TableVersionReplacement> {
    replacements
        .into_iter()
        .map(|replacement| {
            let mut previous = replacement.previous;
            let mut next = replacement.next;
            previous.validity.end_order = Some(placeholder);
            next.validity = ValidityWindow::new(placeholder, None);
            TableVersionReplacement::new(replacement.table_id, previous, next)
        })
        .collect()
}

pub(crate) fn prepare_created_tables(
    placeholder: crate::CatalogOrderId,
    tables: Vec<TableRow>,
) -> Vec<TableRow> {
    tables
        .into_iter()
        .map(|mut table| {
            table.validity = ValidityWindow::new(placeholder, None);
            table
        })
        .collect()
}

/// Finds the tables that an earlier call of the same request committed.
pub(crate) fn recover_committed_tables(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    commit_order: crate::CatalogOrderId,
    tables: &[TableRow],
) -> CatalogResult<Vec<TableRow>> {
    let committed = crate::list_tables_at(kv, catalog, commit_order)?;
    tables
        .iter()
        .map(|table| {
            committed
                .iter()
                .find(|committed| same_logical_table(committed, table))
                .cloned()
                .ok_or(CatalogError::NotFound("committed table"))
        })
        .collect()
}

fn same_logical_table(committed: &TableRow, expected: &TableRow) -> bool {
    let mut committed = committed.clone();
    let mut expected = expected.clone();
    committed.table_id = TableId(0);
    expected.table_id = TableId(0);
    committed.validity = ValidityWindow::new(crate::CatalogOrderId::uuid_v7(0), None);
    expected.validity = ValidityWindow::new(crate::CatalogOrderId::uuid_v7(0), None);
    committed.encode() == expected.encode()
}

struct Fnv1a64(u64);

impl Fnv1a64 {
    const OFFSET: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x100000001b3;

    fn new() -> Self {
        Self(Self::OFFSET)
    }

    fn finish(self) -> u64 {
        self.0
    }

    fn write_tag(&mut self, tag: u8) {
        self.write_bytes(&[tag]);
    }

    fn write_u64(&mut self, value: u64) {
        self.write_bytes(&value.to_be_bytes());
    }

    fn write_bytes(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 ^= u64::from(*byte);
            self.0 = self.0.wrapping_mul(Self::PRIME);
        }
    }
}

#[cfg(test)]
#[path = "fdb_tables_tests.rs"]
mod fdb_tables_tests;
