use std::{
    cell::Cell,
    collections::BTreeSet,
    time::{SystemTime, UNIX_EPOCH},
};

use super::*;
use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, CommitAttemptId, DataMutationCommit,
    DeleteFileId, FakeOrderedCatalogKv, InlineFileDeletionRow, InlineTableFlush, RangeDirection,
    RangeItem, RawSnapshotSequence, SchemaId, SnapshotRow, TableId, TableRow,
    commit_append_data_files, commit_inline_file_deletions,
    fdb_commit_unit::FdbCommitRequest,
    keys::{KeyFamily, data_file_key, family_prefix},
    kv::OrderedCatalogKv,
    latest_snapshot, list_current_data_files,
};

#[test]
fn given_retry_allocates_new_ids_when_recovery_identity_matches_then_first_mutation_is_reused() {
    if std::env::var("AUX_DUCKLAKE_FDB_LIVE").as_deref() != Ok("1") {
        eprintln!("skipping live FoundationDB test; set AUX_DUCKLAKE_FDB_LIVE=1 to enable");
        return;
    }
    let catalog = CatalogId(8_801);
    let table = TableId(1);
    let recovery_attempt_id = CommitAttemptId(0x00112233445566778899aabbccddeeff);
    let prefix = format!(
        "aux-ducklake-test/reallocated-retry/{}/{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let kv = FdbOrderedCatalogKv::open_default_with_prefix(prefix.into_bytes()).unwrap();
    kv.initialize_catalog_if_absent_versionstamped(catalog)
        .unwrap();
    kv.create_table_versionstamped(
        catalog,
        TableRow::with_catalog_metadata(
            table,
            SchemaId(0),
            "events-uuid",
            "events",
            "main/events/",
            Vec::new(),
            CatalogOrderId::uuid_v7(0),
        ),
        None,
    )
    .unwrap();
    let table_order = latest_snapshot(&kv, catalog).unwrap().unwrap().order;
    let mutation = |file_id, attempt_id| {
        let request = FdbCommitRequest {
            recovery_id: Some(recovery_attempt_id),
            ..FdbCommitRequest::proposed(catalog, Some(CommitAttemptId(attempt_id))).unwrap()
        };
        let plan = FdbMutationPlan::for_mutation(
            FdbDataMutation {
                data_files: vec![
                    DataFileRow::new(
                        DataFileId(file_id),
                        table,
                        "main/events/retry.parquet",
                        4,
                        512,
                        table_order,
                    )
                    .with_row_id_start(0),
                ],
                ..FdbDataMutation::default()
            },
            FdbInlineMutation::default(),
            FdbMutationReadContext::default(),
        );
        kv.commit_data_mutation_plan(&request, |_| Ok(plan.clone()))
    };

    let first = mutation(10, 2).unwrap();
    let recovered = mutation(11, 3).unwrap();
    let committed_file_id = first.data_files[0].data_file_id;

    assert_eq!(recovered, DataMutationCommit::default());
    assert_eq!(
        list_current_data_files(&kv, catalog, table)
            .unwrap()
            .iter()
            .map(|file| file.data_file_id)
            .collect::<Vec<_>>(),
        vec![committed_file_id]
    );
}

#[test]
fn given_delete_file_with_explicit_begin_when_preparing_versionstamped_commit_then_begin_survives()
{
    let historical_begin = CatalogOrderId::uuid_v7(3);
    let placeholder = CatalogOrderId::fdb_versionstamp([9, 8, 7, 6, 5, 4, 3, 2, 1, 0], 0);
    let mut row = DeleteFileRow::new(
        DeleteFileId(3),
        DataFileId(0),
        "main/test/replacement-delete.parquet",
        80,
        1609,
        historical_begin,
    );
    row.validity.end_order = Some(CatalogOrderId::uuid_v7(99));

    prepare_delete_file_for_versionstamped_commit(&mut row, placeholder);

    assert_eq!(row.validity.begin_order, historical_begin);
    assert_eq!(row.validity.end_order, None);
}

#[test]
fn given_delete_file_without_explicit_begin_when_preparing_versionstamped_commit_then_begin_is_commit_order()
 {
    let placeholder = CatalogOrderId::fdb_versionstamp([9, 8, 7, 6, 5, 4, 3, 2, 1, 0], 0);
    let mut row = DeleteFileRow::new(
        DeleteFileId(4),
        DataFileId(0),
        "main/test/new-delete.parquet",
        50,
        1202,
        CatalogOrderId::uuid_v7(0),
    );

    prepare_delete_file_for_versionstamped_commit(&mut row, placeholder);

    assert_eq!(row.validity.begin_order, placeholder);
    assert_eq!(row.validity.end_order, None);
}

#[test]
fn given_inline_file_deletions_when_fdb_delete_file_materializes_them_then_replaced_rows_are_discovered()
 {
    let catalog = CatalogId(88);
    let table = TableId(1);
    let data_file = DataFileId(3);
    let mut kv = FakeOrderedCatalogKv::new();
    let initial = crate::initialize_catalog_if_absent(&mut kv, catalog).unwrap();
    commit_append_data_files(
        &mut kv,
        catalog,
        vec![
            DataFileRow::new(
                data_file,
                table,
                "main/t/ducklake-file.parquet",
                3,
                552,
                initial.order,
            )
            .with_row_id_start(0),
        ],
    )
    .unwrap();
    commit_inline_file_deletions(
        &mut kv,
        catalog,
        vec![
            InlineFileDeletionRow::new(table, data_file, 0, initial.order),
            InlineFileDeletionRow::new(table, data_file, 1, initial.order),
        ],
    )
    .unwrap();
    let delete_order = crate::latest_snapshot(&kv, catalog).unwrap().unwrap().order;

    let replaced = inline_file_deletions_replaced_by_delete_files(
        &kv,
        catalog,
        &[],
        &[DeleteFileRow::new(
            DeleteFileId(6),
            data_file,
            "main/t/ducklake-delete.parquet",
            2,
            1073,
            CatalogOrderId::uuid_v7(0),
        )],
        crate::latest_snapshot(&kv, catalog).unwrap().as_ref(),
    )
    .unwrap();

    assert_eq!(replaced.len(), 2);
    assert_eq!(
        replaced
            .iter()
            .map(|row| (
                row.table_id,
                row.data_file_id,
                row.row_id,
                row.validity.begin_order
            ))
            .collect::<Vec<_>>(),
        vec![
            (table, data_file, 0, delete_order),
            (table, data_file, 1, delete_order),
        ]
    );
}

#[test]
fn given_preloaded_data_file_when_mutation_context_loads_then_data_file_is_not_fetched_again() {
    let catalog = CatalogId(88);
    let table = TableId(7);
    let data_file = DataFileRow::new(
        DataFileId(3),
        table,
        "main/t/source.parquet",
        3,
        552,
        CatalogOrderId::uuid_v7(1),
    )
    .with_row_id_start(0);
    let kv =
        DataFileReadCountingKv::new(FakeOrderedCatalogKv::new(), catalog, data_file.data_file_id);

    let mut context = MutationDataFileContext::new(&[], std::slice::from_ref(&data_file));

    assert_eq!(context.get(data_file.data_file_id).unwrap(), &data_file);
    assert_eq!(kv.data_file_gets(), 0);
    assert_eq!(kv.data_file_batch_gets(), 0);

    context
        .load_missing(&kv, catalog, BTreeSet::from([data_file.data_file_id]))
        .unwrap();

    assert_eq!(kv.data_file_gets(), 0);
    assert_eq!(kv.data_file_batch_gets(), 0);
}

fn inline_file_deletions_replaced_by_delete_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    _data_files: &[DataFileRow],
    delete_files: &[DeleteFileRow],
    snapshot: Option<&SnapshotRow>,
) -> CatalogResult<Vec<InlineFileDeletionRow>> {
    let Some(snapshot) = snapshot else {
        return Ok(Vec::new());
    };
    let data_file_ids = delete_files
        .iter()
        .map(|row| row.data_file_id)
        .collect::<BTreeSet<_>>();
    let mut rows = crate::inline_data::scan_inline_file_deletions(
        kv,
        catalog,
        &family_prefix(catalog, KeyFamily::InlineFileDeletion),
    )?;
    rows.retain(|row| {
        data_file_ids.contains(&row.data_file_id) && row.validity.is_visible_at(snapshot.order)
    });
    Ok(rows)
}

#[test]
fn given_inline_flush_materialization_when_row_ids_overlap_then_overlap_guard_is_not_used() {
    let flushes = [InlineTableFlush::new(
        TableId(1),
        SchemaId(1),
        RawSnapshotSequence(16),
    )];

    assert!(!should_reject_current_row_id_overlaps(
        RowIdOverlapPolicy::RejectCurrentOverlaps,
        &flushes
    ));
    assert!(should_reject_current_row_id_overlaps(
        RowIdOverlapPolicy::RejectCurrentOverlaps,
        &[]
    ));
    assert!(!should_reject_current_row_id_overlaps(
        RowIdOverlapPolicy::TrustCompactionReplacementRows,
        &[]
    ));
}

#[test]
fn duplicate_proposed_data_file_ids_are_rejected_before_commit() {
    let table = TableId(1);
    let rows = vec![
        DataFileRow::new(
            DataFileId(10),
            table,
            "main/table-a.parquet",
            1,
            128,
            CatalogOrderId::uuid_v7(0),
        ),
        DataFileRow::new(
            DataFileId(10),
            table,
            "main/table-b.parquet",
            1,
            128,
            CatalogOrderId::uuid_v7(0),
        ),
    ];

    assert_eq!(
        reject_duplicate_proposed_file_ids(&rows, std::iter::empty::<DeleteFileId>()).unwrap_err(),
        CatalogError::InvalidMutation(
            "conflict committing data mutation: data file id 10 is duplicated in the mutation"
                .to_owned()
        )
    );
}

#[test]
fn duplicate_proposed_delete_file_ids_are_rejected_before_commit() {
    let rows = [
        DeleteFileRow::new(
            DeleteFileId(20),
            DataFileId(10),
            "main/delete-a.parquet",
            1,
            128,
            CatalogOrderId::uuid_v7(0),
        ),
        DeleteFileRow::new(
            DeleteFileId(20),
            DataFileId(11),
            "main/delete-b.parquet",
            1,
            128,
            CatalogOrderId::uuid_v7(0),
        ),
    ];

    assert_eq!(
        reject_duplicate_proposed_file_ids(&[], rows.iter().map(|row| row.delete_file_id))
            .unwrap_err(),
        CatalogError::InvalidMutation(
            "conflict committing data mutation: delete file id 20 is duplicated in the mutation"
                .to_owned()
        )
    );
}

#[test]
fn given_multiple_file_ids_when_observing_watermark_then_highest_candidate_is_retained() {
    let mut watermark = FdbFileIdWatermark::default();

    watermark.observe(42);
    watermark.observe(7);
    watermark.observe(123);

    assert_eq!(watermark.candidate, Some(123));
}

struct DataFileReadCountingKv {
    inner: FakeOrderedCatalogKv,
    data_file_key: Vec<u8>,
    data_file_gets: Cell<usize>,
    data_file_batch_gets: Cell<usize>,
}

impl DataFileReadCountingKv {
    fn new(inner: FakeOrderedCatalogKv, catalog: CatalogId, data_file_id: DataFileId) -> Self {
        Self {
            inner,
            data_file_key: data_file_key(catalog, data_file_id),
            data_file_gets: Cell::new(0),
            data_file_batch_gets: Cell::new(0),
        }
    }

    fn data_file_gets(&self) -> usize {
        self.data_file_gets.get()
    }

    fn data_file_batch_gets(&self) -> usize {
        self.data_file_batch_gets.get()
    }
}

impl OrderedCatalogKv for DataFileReadCountingKv {
    fn get(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
        if key == self.data_file_key {
            self.data_file_gets
                .set(self.data_file_gets.get().saturating_add(1));
        }
        OrderedCatalogKv::get(&self.inner, key)
    }

    fn batch_get(&self, keys: &[Vec<u8>]) -> crate::CatalogResult<Vec<Option<Vec<u8>>>> {
        if keys.iter().any(|key| key == &self.data_file_key) {
            self.data_file_batch_gets
                .set(self.data_file_batch_gets.get().saturating_add(1));
        }
        OrderedCatalogKv::batch_get(&self.inner, keys)
    }

    fn scan_prefix(
        &self,
        prefix: &[u8],
        direction: RangeDirection,
        limit: usize,
    ) -> crate::CatalogResult<Vec<RangeItem>> {
        OrderedCatalogKv::scan_prefix(&self.inner, prefix, direction, limit)
    }

    fn scan_range(
        &self,
        start: &[u8],
        end: &[u8],
        direction: RangeDirection,
        limit: usize,
    ) -> crate::CatalogResult<Vec<RangeItem>> {
        OrderedCatalogKv::scan_range(&self.inner, start, end, direction, limit)
    }

    fn read_conflict_fence(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
        OrderedCatalogKv::read_conflict_fence(&self.inner, key)
    }
}
