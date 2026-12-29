//! Races one live CommitAttempt against another at the last moment before it
//! commits, and checks that an attempt publishes everything or nothing.

use crate::{
    CatalogError, CatalogId, CatalogResult, FdbOrderedCatalogKv, OrderedCatalogKv,
    RawSnapshotSequence, TableId, latest_snapshot, list_all_snapshots, list_current_data_files,
    runtime_commit_attempt_ops::commit_attempt,
    runtime_inline_rows::{
        ReadInlineRowsPayload, read_foundationdb_inline_rows_payload, read_inline_rows_payload,
    },
    runtime_protocol::RuntimeCatalogBackend,
    runtime_snapshot_range::ReadSnapshot,
    snapshot_fence::snapshot_fence_tests::set_before_commit,
    table_store::list_tables_at,
};

const CREATE_TWO_TABLES: &str = "commit_snapshot\t1\nread_snapshot\t0\nmetadata\tCreateTables\ntable\t1\t0\titems-uuid\titems\tmain/items/\t\ncolumn\t1\t1\tvalue\tVARCHAR\ttrue\t\t\t\tNULL\tliteral\ntable\t2\t0\tother-uuid\tother\tmain/other/\t\ncolumn\t2\t1\tvalue\tVARCHAR\ttrue\t\t\t\tNULL\tliteral\n";

struct LiveCatalog {
    kv: FdbOrderedCatalogKv,
    catalog: CatalogId,
    _environment: std::sync::MutexGuard<'static, ()>,
}

impl LiveCatalog {
    fn open(test_name: &str, catalog: u64) -> Option<Self> {
        let environment = crate::FDB_ENV_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if std::env::var("AUX_DUCKLAKE_FDB_LIVE").as_deref() != Ok("1") {
            eprintln!("skipping live FoundationDB test; set AUX_DUCKLAKE_FDB_LIVE=1 to enable");
            return None;
        }
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let prefix = format!(
            "aux-ducklake-test/{test_name}/{}/{nanos}",
            std::process::id()
        );
        // SAFETY: FDB_ENV_LOCK serializes every test that reads or writes this
        // variable.
        unsafe { std::env::set_var("AUX_DUCKLAKE_FDB_PREFIX", &prefix) };
        let kv = FdbOrderedCatalogKv::open_default_with_prefix(prefix.as_bytes()).unwrap();
        let live = Self {
            kv,
            catalog: CatalogId(catalog),
            _environment: environment,
        };
        live.kv
            .initialize_catalog_if_absent_versionstamped(live.catalog)
            .unwrap();
        live.commit(CREATE_TWO_TABLES).unwrap();
        Some(live)
    }

    fn commit(&self, payload: &str) -> CatalogResult<Vec<u8>> {
        commit_attempt_text(self.catalog, payload)
    }

    fn race(&self, competitor: &str) -> std::rc::Rc<std::cell::RefCell<Option<CatalogResult<()>>>> {
        let outcome = std::rc::Rc::new(std::cell::RefCell::new(None));
        let (catalog, competitor, recorded) =
            (self.catalog, competitor.to_owned(), outcome.clone());
        set_before_commit(Box::new(move || {
            *recorded.borrow_mut() = Some(commit_attempt_text(catalog, &competitor).map(|_| ()));
        }));
        outcome
    }

    fn latest_sequence(&self) -> RawSnapshotSequence {
        latest_snapshot(&self.kv, self.catalog)
            .unwrap()
            .unwrap()
            .sequence
    }

    fn inline_rows(&self, table_name: &str) -> String {
        let sequence = self.latest_sequence();
        let rows = read_inline_rows_payload(
            &self.kv,
            self.catalog,
            ReadInlineRowsPayload {
                table_name: table_name.to_owned(),
                snapshot: Some(ReadSnapshot::new(crate::DuckLakeSnapshotId(sequence.0))),
                include_deleted: false,
            },
        )
        .unwrap();
        String::from_utf8_lossy(&rows).into_owned()
    }

    fn table_names(&self) -> Vec<String> {
        let latest = latest_snapshot(&self.kv, self.catalog).unwrap().unwrap();
        list_tables_at(&self.kv, self.catalog, latest.order)
            .unwrap()
            .into_iter()
            .map(|table| table.name)
            .collect()
    }

    fn data_file_paths(&self, table: u64) -> Vec<String> {
        list_current_data_files(&self.kv, self.catalog, TableId(table))
            .unwrap()
            .into_iter()
            .map(|file| file.path)
            .collect()
    }
}

impl Drop for LiveCatalog {
    fn drop(&mut self) {
        // SAFETY: the guard this value still holds serializes the variable.
        unsafe { std::env::remove_var("AUX_DUCKLAKE_FDB_PREFIX") };
    }
}

fn commit_attempt_text(catalog: CatalogId, payload: &str) -> CatalogResult<Vec<u8>> {
    commit_attempt(
        RuntimeCatalogBackend::FoundationDb,
        catalog,
        payload.as_bytes(),
        None,
    )
}

fn insert_inline(commit: u64, read: u64, table: u64, row_id: u64, text: &str) -> String {
    let hex = text
        .bytes()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    format!(
        "commit_snapshot\t{commit}\nread_snapshot\t{read}\ninline\tRegisterInlineRows\ntable\t{table}\t0\tducklake_inlined_data_{table}_0\nrow\t{row_id}\ts:{hex}\n"
    )
}

fn append_file(commit: u64, read: u64, table: u64, file: u64, row_id_start: u64) -> String {
    format!(
        "commit_snapshot\t{commit}\nread_snapshot\t{read}\ndata_mutation\nfile\t{file}\t{table}\tmain/f{file}.parquet\t10\t100\t{row_id_start}\n"
    )
}

fn assert_retryable_conflict(result: CatalogResult<impl std::fmt::Debug>) {
    let error = result.unwrap_err();
    assert!(
        error.to_string().to_lowercase().contains("conflict"),
        "DuckLake retries only errors that name a conflict: {error}"
    );
}

#[test]
fn given_two_inline_inserts_that_allocated_one_row_id_when_they_race_then_neither_row_is_lost() {
    let Some(live) = LiveCatalog::open("atomic-inline-row-id", 931) else {
        return;
    };
    live.commit(&insert_inline(2, 1, 1, 0, "seed")).unwrap();
    let competitor = live.race(&insert_inline(3, 2, 1, 1, "winner"));

    assert_retryable_conflict(live.commit(&insert_inline(3, 2, 1, 1, "loser")));

    assert!(matches!(*competitor.borrow(), Some(Ok(()))));
    let rows = live.inline_rows("ducklake_inlined_data_1_0");
    assert!(rows.contains("77696e6e6572"), "{rows}");
    assert!(!rows.contains("6c6f736572"), "{rows}");
}

#[test]
fn given_two_commits_that_propose_one_snapshot_id_when_they_race_then_only_one_takes_it() {
    let Some(live) = LiveCatalog::open("atomic-snapshot-id", 932) else {
        return;
    };
    let _competitor = live.race(&append_file(2, 1, 2, 20, 0));

    assert_retryable_conflict(live.commit(&append_file(2, 1, 1, 10, 0)));

    let at_two = list_all_snapshots(&live.kv, live.catalog)
        .unwrap()
        .into_iter()
        .filter(|snapshot| snapshot.sequence == RawSnapshotSequence(2))
        .count();
    assert_eq!(at_two, 1);
    assert_eq!(live.data_file_paths(2).len(), 1);
    assert!(live.data_file_paths(1).is_empty());
}

#[test]
fn given_a_taken_snapshot_id_when_a_later_commit_proposes_it_then_it_conflicts() {
    let Some(live) = LiveCatalog::open("atomic-stale-snapshot-id", 933) else {
        return;
    };
    live.commit(&append_file(2, 1, 2, 20, 0)).unwrap();

    assert_retryable_conflict(live.commit(&append_file(2, 1, 1, 10, 0)));

    assert!(live.data_file_paths(1).is_empty());
}

#[test]
fn given_a_schema_change_with_a_failing_data_mutation_when_committed_then_nothing_is_published() {
    let Some(live) = LiveCatalog::open("atomic-mixed-failure", 934) else {
        return;
    };
    let payload = "commit_snapshot\t2\nread_snapshot\t1\nmetadata\tCreateTables\ntable\t3\t0\tthird-uuid\tthird\tmain/third/\t\ncolumn\t3\t1\tvalue\tVARCHAR\ttrue\t\t\t\tNULL\tliteral\ndata_mutation\ndropped_data_file\t999\n";

    live.commit(payload).unwrap_err();

    assert_eq!(live.latest_sequence(), RawSnapshotSequence(1));
    assert_eq!(live.table_names(), ["items", "other"]);
}

#[test]
fn given_a_new_table_with_inline_rows_and_files_when_committed_then_one_snapshot_holds_all() {
    let Some(live) = LiveCatalog::open("atomic-mixed-success", 935) else {
        return;
    };
    let before = list_all_snapshots(&live.kv, live.catalog).unwrap().len();
    let payload = "commit_snapshot\t2\nread_snapshot\t1\nmetadata\tCreateTables\ntable\t3\t0\tthird-uuid\tthird\tmain/third/\t\ncolumn\t3\t1\tvalue\tVARCHAR\ttrue\t\t\t\tNULL\tliteral\ninline\tRegisterInlineTables\ntable\t3\t1\tducklake_inlined_data_3_1\ninline\tRegisterInlineRows\ntable\t3\t1\tducklake_inlined_data_3_1\nrow\t10\ts:6e6577\ndata_mutation\nfile\t30\t3\tmain/third/f.parquet\t10\t100\t0\n";

    live.commit(payload).unwrap();

    let after = list_all_snapshots(&live.kv, live.catalog).unwrap();
    assert_eq!(after.len() - before, 1);
    assert_eq!(live.table_names(), ["items", "other", "third"]);
    assert_eq!(live.data_file_paths(3), ["main/third/f.parquet"]);
    let rows = live.inline_rows("ducklake_inlined_data_3_1");
    assert!(rows.contains("6e6577"), "{rows}");
}

#[test]
fn given_an_append_when_a_racing_commit_drops_its_table_then_the_append_conflicts() {
    let Some(live) = LiveCatalog::open("atomic-drop-race", 936) else {
        return;
    };
    let _competitor = live.race(
        "commit_snapshot\t2\nread_snapshot\t1\nmetadata\tDropTables\ntable\t1\nmetadata\tCreateTables\ntable\t4\t0\tfourth-uuid\tfourth\tmain/fourth/\t\ncolumn\t4\t1\tvalue\tVARCHAR\ttrue\t\t\t\tNULL\tliteral\n",
    );

    assert_retryable_conflict(live.commit(&append_file(2, 1, 1, 10, 0)));

    assert!(live.data_file_paths(1).is_empty());
}

#[test]
fn given_a_flush_with_no_live_rows_and_a_file_when_committed_then_the_file_is_not_silently_lost() {
    let Some(live) = LiveCatalog::open("atomic-empty-flush", 937) else {
        return;
    };
    let payload = "commit_snapshot\t2\nread_snapshot\t1\ndata_mutation\nfile\t10\t1\tmain/f10.parquet\t10\t100\t0\ninline\t1\t0\t1\n";

    match live.commit(payload) {
        Ok(_) => assert_eq!(live.data_file_paths(1), ["main/f10.parquet"]),
        Err(error) => {
            assert!(!matches!(error, CatalogError::Decode(_)), "{error}");
            assert!(live.data_file_paths(1).is_empty());
        }
    }
}

#[test]
fn given_two_flushes_that_cover_one_row_when_both_commit_then_the_row_is_not_duplicated() {
    let Some(live) = LiveCatalog::open("atomic-overlapping-flush", 938) else {
        return;
    };
    live.commit(&insert_inline(2, 1, 1, 0, "first")).unwrap();
    live.commit(&insert_inline(3, 2, 1, 1, "second")).unwrap();
    let flush = |commit: u64, read: u64, file: u64, rows: u64| {
        format!(
            "commit_snapshot\t{commit}\nread_snapshot\t{read}\ndata_mutation\nfile\t{file}\t1\tmain/f{file}.parquet\t{rows}\t100\t0\ninline\t1\t0\t{read}\n"
        )
    };
    live.commit(&flush(4, 2, 10, 1)).unwrap();

    let overlapping = live.commit(&flush(5, 3, 11, 2));

    assert_retryable_conflict(overlapping);
    assert_eq!(live.data_file_paths(1), ["main/f10.parquet"]);
    let rows = live.inline_rows("ducklake_inlined_data_1_0");
    assert!(rows.contains("s:7365636f6e64"), "{rows}");
}

fn append_mapped_file(commit: u64, read: u64, mapping: u64, source_name: &str) -> String {
    let file = mapping + 1;
    let row_id_start = (commit - 2) * 10;
    format!(
        "commit_snapshot\t{commit}\nread_snapshot\t{read}\ncolumn_mappings\nmapping\t{mapping}\t1\tmap_by_name\nmapping_column\t{mapping}\t0\t{source_name}\t1\t\tfalse\ndata_mutation\nfile\t{file}\t1\tmain/f{file}.parquet\t10\t100\t{row_id_start}\t{mapping}\n"
    )
}

#[test]
fn given_two_commits_that_chose_one_mapping_id_when_they_race_then_no_mapping_is_overwritten() {
    let Some(live) = LiveCatalog::open("atomic-column-mapping", 939) else {
        return;
    };
    live.commit(&append_mapped_file(2, 1, 0, "first")).unwrap();

    let same_snapshot = live.commit(&append_mapped_file(2, 1, 0, "second"));
    let same_mapping = live.commit(&append_mapped_file(3, 2, 0, "third"));

    assert_retryable_conflict(same_snapshot);
    assert_retryable_conflict(same_mapping);
    let mappings = crate::list_column_mappings(&live.kv, live.catalog, None).unwrap();
    assert_eq!(mappings.len(), 1);
    assert_eq!(mappings[0].columns[0].source_name, "first");
}

#[test]
fn given_an_option_change_when_its_commit_conflicts_then_the_option_is_not_stored() {
    let Some(live) = LiveCatalog::open("atomic-config-option", 940) else {
        return;
    };
    let options = |value: &str| {
        format!("config_options\nconfig_option\ttarget_file_size\t{value}\ttable\t1\n")
    };
    live.commit(&(append_mapped_file(2, 1, 0, "first") + &options("10")))
        .unwrap();

    let conflicting = live.commit(&(append_mapped_file(2, 1, 5, "second") + &options("20")));

    assert_retryable_conflict(conflicting);
    let stored = crate::list_metadata_settings(&live.kv, live.catalog).unwrap();
    assert_eq!(
        stored,
        [crate::MetadataSettingRow::table(
            "target_file_size",
            "10",
            1
        )]
    );
}

fn partitioned_file(commit: u64, file: u64, partition: u64) -> String {
    format!(
        "data_mutation\nfile\t{file}\t1\tmain/f{file}.parquet\t10\t100\t{}\nfile_partition_set\t{file}\t1\t{partition}\nfile_partition\t{file}\t1\t0\t5\n",
        commit * 10
    )
}

fn set_partition(partition: u64) -> String {
    format!(
        "metadata\tChangePartitionKeys\npartition\t1\t{partition}\npartition_field\t1\t{partition}\t0\t1\tidentity\nreserved_ids\npartition_spec\t1\t{partition}\n"
    )
}

fn next_catalog_id(live: &LiveCatalog) -> u64 {
    crate::conflict_watermarks::load_conflict_watermarks(&live.kv, live.catalog)
        .unwrap()
        .max_catalog_id
        .unwrap()
        + 1
}

#[test]
fn given_a_partition_spec_when_committed_then_its_id_is_not_given_out_again() {
    let Some(live) = LiveCatalog::open("reserved-partition-id", 940) else {
        return;
    };

    live.commit(&format!(
        "commit_snapshot\t2\nread_snapshot\t1\n{}",
        set_partition(7)
    ))
    .unwrap();

    assert_eq!(next_catalog_id(&live), 8);
}

#[test]
fn given_a_file_of_a_spec_replaced_in_its_transaction_when_committed_then_it_keeps_its_spec() {
    let Some(live) = LiveCatalog::open("transaction-partition-spec", 941) else {
        return;
    };

    live.commit(&format!(
        "commit_snapshot\t2\nread_snapshot\t1\n{}partition_spec\t1\t6\n{}",
        set_partition(7),
        partitioned_file(2, 3, 6)
    ))
    .unwrap();

    let files = list_current_data_files(&live.kv, live.catalog, TableId(1)).unwrap();
    assert_eq!(files[0].partition_id, Some(6));
}

#[test]
fn given_a_racing_partition_change_when_a_file_of_the_old_spec_commits_then_it_conflicts() {
    let Some(live) = LiveCatalog::open("racing-partition-spec", 942) else {
        return;
    };
    live.commit(&format!(
        "commit_snapshot\t2\nread_snapshot\t1\n{}",
        set_partition(7)
    ))
    .unwrap();
    let competitor = live.race(&format!(
        "commit_snapshot\t3\nread_snapshot\t2\n{}",
        set_partition(8)
    ));

    assert_retryable_conflict(live.commit(&format!(
        "commit_snapshot\t3\nread_snapshot\t2\n{}",
        partitioned_file(3, 3, 7)
    )));

    assert!(matches!(*competitor.borrow(), Some(Ok(()))));
}

#[test]
fn given_a_column_dropped_in_its_transaction_when_committed_then_its_id_is_not_given_out_again() {
    let Some(live) = LiveCatalog::open("reserved-column-id", 943) else {
        return;
    };

    live.commit("commit_snapshot\t2\nread_snapshot\t1\nreserved_ids\nreserved_column\t1\t9\n")
        .unwrap();

    let reserved =
        crate::conflict_watermarks::last_reserved_column_id(&live.kv, live.catalog, TableId(1));
    assert_eq!(reserved.unwrap(), Some(9));
}

fn flush_inline_rows(commit: u64, read: u64, file: u64, rows: u64, first: u64) -> String {
    format!(
        "commit_snapshot\t{commit}\nread_snapshot\t{read}\ndata_mutation\nfile\t{file}\t1\tmain/f{file}.parquet\t{rows}\t100\t0\t\t\t{first}\t{read}\ninline\t1\t0\t{read}\n"
    )
}

fn delete_from_file(commit: u64, read: u64, delete_file: u64, begin: u64) -> String {
    let max_partial = if begin == commit {
        String::new()
    } else {
        commit.to_string()
    };
    format!(
        "commit_snapshot\t{commit}\nread_snapshot\t{read}\ndata_mutation\ndelete_file\t{delete_file}\t1\t10\tmain/d{delete_file}.parquet\t{delete_file}\t50\t{begin}\t{max_partial}\n"
    )
}

#[test]
fn given_inline_rows_when_a_flush_writes_them_to_a_file_then_the_next_row_id_is_unchanged() {
    let Some(live) = LiveCatalog::open("flush-next-row-id", 944) else {
        return;
    };
    let next_row_id = || {
        crate::conflict_watermarks::load_table_next_row_id(&live.kv, live.catalog, TableId(1))
            .unwrap()
    };
    live.commit(&insert_inline(2, 1, 1, 0, "first")).unwrap();
    live.commit(&append_file(3, 2, 1, 10, 1)).unwrap();
    assert_eq!(next_row_id(), 11);

    live.commit(&flush_inline_rows(4, 3, 11, 20, 2)).unwrap();

    assert_eq!(next_row_id(), 11);
}

#[test]
fn given_flushed_rows_when_snapshots_expire_then_only_unreadable_inline_rows_are_removed() {
    let Some(live) = LiveCatalog::open("unreachable-inline-rows", 945) else {
        return;
    };
    let mut kv = live.kv.clone();
    let stored_rows = || {
        let prefix =
            crate::inline_data::inline_table_prefix(live.catalog, TableId(1), crate::SchemaId(0));
        crate::OrderedCatalogKv::scan_prefix(
            &live.kv,
            &prefix,
            crate::RangeDirection::Forward,
            usize::MAX,
        )
        .unwrap()
        .len()
    };
    live.commit(&insert_inline(2, 1, 1, 0, "first")).unwrap();
    let rows_before = stored_rows();
    assert!(rows_before > 0);
    let pinned_reader = 945_001;
    {
        let _request = crate::store::begin_runtime_read_request(Some(pinned_reader));
        assert_eq!(live.latest_sequence(), RawSnapshotSequence(2));
    }
    live.commit(&flush_inline_rows(3, 2, 10, 1, 2)).unwrap();

    let removed_while_read = live.kv.remove_unreachable_inline_rows(live.catalog);

    assert_eq!(removed_while_read.unwrap(), 0);
    assert_eq!(stored_rows(), rows_before);

    crate::expire_snapshots(&mut kv, live.catalog, &[RawSnapshotSequence(2)]).unwrap();
    let removed_after_expiry = live.kv.remove_unreachable_inline_rows(live.catalog);

    assert_eq!(removed_after_expiry.unwrap(), 1);
    assert_eq!(stored_rows(), 0);
    // The reader keeps its snapshot after its FoundationDB read version
    // expires.
    crate::runtime_read_versions::invalidate_context(pinned_reader);
    let _request = crate::store::begin_runtime_read_request(Some(pinned_reader));
    let error = read_foundationdb_inline_rows_payload(
        &live.kv,
        live.catalog,
        ReadInlineRowsPayload {
            table_name: "ducklake_inlined_data_1_0".to_owned(),
            snapshot: Some(ReadSnapshot::new(crate::DuckLakeSnapshotId(2))),
            include_deleted: false,
        },
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("were moved and cleaned up"),
        "{error}"
    );
}

#[test]
fn given_folded_rows_when_their_flush_record_is_cleaned_up_then_a_later_read_does_not_show_them() {
    let Some(live) = LiveCatalog::open("fold-before-flush-cleanup", 951) else {
        return;
    };
    let mut kv = live.kv.clone();
    let count_rows = |sequence: u64| {
        let rows = read_foundationdb_inline_rows_payload(
            &live.kv,
            live.catalog,
            ReadInlineRowsPayload {
                table_name: "ducklake_inlined_data_1_0".to_owned(),
                snapshot: Some(ReadSnapshot::new(crate::DuckLakeSnapshotId(sequence))),
                include_deleted: false,
            },
        )
        .unwrap();
        String::from_utf8(rows)
            .unwrap()
            .matches("row_change\t")
            .count()
    };
    live.commit(&insert_inline(2, 1, 1, 0, "first")).unwrap();
    assert_eq!(count_rows(2), 1);
    live.commit(&insert_inline(3, 2, 1, 1, "second")).unwrap();
    assert_eq!(count_rows(3), 2);

    live.commit(&flush_inline_rows(4, 3, 10, 2, 3)).unwrap();
    crate::expire_snapshots(
        &mut kv,
        live.catalog,
        &[RawSnapshotSequence(2), RawSnapshotSequence(3)],
    )
    .unwrap();
    assert_eq!(
        live.kv
            .remove_unreachable_inline_rows(live.catalog)
            .unwrap(),
        1
    );
    live.commit(&insert_inline(5, 4, 1, 2, "third")).unwrap();

    assert_eq!(count_rows(5), 1);
}

#[test]
fn given_a_racing_partition_change_when_older_inline_rows_are_flushed_then_the_flush_commits() {
    let Some(live) = LiveCatalog::open("flush-earlier-partition-spec", 946) else {
        return;
    };
    let repartition = |commit: u64, partition: u64| {
        format!(
            "commit_snapshot\t{commit}\nread_snapshot\t{}\n{}",
            commit - 1,
            set_partition(partition)
        )
    };
    live.commit(&repartition(2, 7)).unwrap();
    live.commit(&insert_inline(3, 2, 1, 0, "first")).unwrap();
    live.commit(&repartition(4, 8)).unwrap();
    let flush = flush_inline_rows(5, 3, 10, 1, 3)
        + "file_partition_set\t10\t1\t7\nfile_partition\t10\t1\t0\t5\n";

    live.commit(&flush).unwrap();

    let files = list_current_data_files(&live.kv, live.catalog, TableId(1)).unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].partition_id, Some(7));
}

#[test]
fn given_a_replaced_delete_file_that_keeps_its_begin_when_an_older_reader_deletes_then_it_conflicts()
 {
    let Some(live) = LiveCatalog::open("replaced-delete-file", 947) else {
        return;
    };
    live.commit(&append_file(2, 1, 1, 10, 0)).unwrap();
    live.commit(&delete_from_file(3, 2, 1, 3)).unwrap();
    live.commit(&delete_from_file(4, 3, 2, 3)).unwrap();

    let stale = live.commit(&delete_from_file(5, 3, 3, 3)).unwrap_err();

    assert!(
        stale
            .to_string()
            .contains("data file 10 was deleted from after read snapshot"),
        "{stale}"
    );
    live.commit(&delete_from_file(5, 4, 3, 3)).unwrap();
}

#[test]
fn given_schema_changes_that_cancel_out_when_committed_then_the_schema_version_still_rises() {
    let Some(live) = LiveCatalog::open("cancelled-schema-change", 948) else {
        return;
    };
    let schema_version = || {
        let latest = latest_snapshot(&live.kv, live.catalog).unwrap().unwrap();
        crate::snapshot_schema_version(&live.kv, live.catalog, latest.order).unwrap()
    };
    let before = schema_version();
    live.commit(&append_file(2, 1, 1, 10, 0)).unwrap();
    assert_eq!(schema_version(), before);

    live.commit("commit_snapshot\t3\nread_snapshot\t2\nschema_changed\n")
        .unwrap();

    assert_eq!(live.latest_sequence(), RawSnapshotSequence(3));
    assert_eq!(schema_version(), before + 1);
}

#[test]
fn given_a_flush_whose_rows_were_cleaned_up_when_an_older_reader_flushes_them_then_it_conflicts() {
    let Some(live) = LiveCatalog::open("flush-after-inline-cleanup", 949) else {
        return;
    };
    let mut kv = live.kv.clone();
    live.commit(&insert_inline(2, 1, 1, 0, "first")).unwrap();
    live.commit(&flush_inline_rows(3, 2, 10, 1, 2)).unwrap();
    crate::expire_snapshots(&mut kv, live.catalog, &[RawSnapshotSequence(2)]).unwrap();
    assert_eq!(
        live.kv
            .remove_unreachable_inline_rows(live.catalog)
            .unwrap(),
        1
    );

    assert_retryable_conflict(live.commit(&flush_inline_rows(4, 2, 11, 1, 2)));

    assert_eq!(live.data_file_paths(1), ["main/f10.parquet"]);
}

#[test]
fn given_deleted_inline_rows_were_cleaned_up_when_a_pinned_reader_lists_deletions_then_it_fails() {
    let Some(live) = LiveCatalog::open("inline-deletions-after-cleanup", 950) else {
        return;
    };
    let mut kv = live.kv.clone();
    live.commit(&insert_inline(2, 1, 1, 0, "first")).unwrap();
    live.commit(
        "commit_snapshot\t3\nread_snapshot\t2\ninline\tDeleteInlineRows\ndelete\t1\tducklake_inlined_data_1_0\t0\n",
    )
    .unwrap();
    let pinned_reader = 950_001;
    let read = latest_snapshot(&live.kv, live.catalog).unwrap().unwrap();
    let list_deletions = || {
        let _request = crate::store::begin_runtime_read_request(Some(pinned_reader));
        assert_eq!(live.latest_sequence(), RawSnapshotSequence(3));
        crate::list_inline_row_payload_changes(
            &live.kv,
            live.catalog,
            TableId(1),
            crate::SchemaId(0),
            read.order,
            read.order,
            crate::InlineRowChangeKind::Deleted,
        )
    };
    assert_eq!(list_deletions().unwrap().len(), 1);
    live.commit("commit_snapshot\t4\nread_snapshot\t3\ndata_mutation\ninline\t1\t0\t3\n")
        .unwrap();
    crate::expire_snapshots(
        &mut kv,
        live.catalog,
        &[RawSnapshotSequence(2), RawSnapshotSequence(3)],
    )
    .unwrap();
    assert_eq!(
        live.kv
            .remove_unreachable_inline_rows(live.catalog)
            .unwrap(),
        1
    );

    // The reader keeps its snapshot after its FoundationDB read version
    // expires.
    crate::runtime_read_versions::invalidate_context(pinned_reader);
    let error = list_deletions().unwrap_err();

    assert!(
        error.to_string().contains("were moved and cleaned up"),
        "{error}"
    );
}

#[test]
fn given_changes_were_cleaned_up_after_a_reader_pinned_when_it_reads_a_feed_then_it_fails() {
    let Some(live) = LiveCatalog::open("feed-after-cleanup", 981) else {
        return;
    };
    let mut kv = live.kv.clone();
    live.commit(&insert_inline(2, 1, 1, 0, "first")).unwrap();
    live.commit(
        "commit_snapshot\t3\nread_snapshot\t2\ninline\tDeleteInlineRows\ndelete\t1\tducklake_inlined_data_1_0\t0\n",
    )
    .unwrap();
    live.commit("commit_snapshot\t4\nread_snapshot\t3\ndata_mutation\ninline\t1\t0\t3\n")
        .unwrap();
    let start = crate::snapshot_by_raw_sequence(&live.kv, live.catalog, RawSnapshotSequence(2))
        .unwrap()
        .unwrap();
    let end = latest_snapshot(&live.kv, live.catalog).unwrap().unwrap();
    let list_deletions = |reader| {
        let _request = crate::store::begin_runtime_read_request(Some(reader));
        assert_eq!(live.latest_sequence(), RawSnapshotSequence(4));
        crate::list_inline_row_payload_changes(
            &live.kv,
            live.catalog,
            TableId(1),
            crate::SchemaId(0),
            start.order,
            end.order,
            crate::InlineRowChangeKind::Deleted,
        )
    };
    let pinned_reader = 981_001;
    list_deletions(pinned_reader).unwrap();

    crate::expire_snapshots(
        &mut kv,
        live.catalog,
        &[RawSnapshotSequence(2), RawSnapshotSequence(3)],
    )
    .unwrap();
    live.kv
        .remove_unreachable_inline_rows(live.catalog)
        .unwrap();
    crate::runtime_read_versions::invalidate_context(pinned_reader);

    let error = list_deletions(pinned_reader).unwrap_err();
    assert!(error.to_string().contains("were cleaned up"), "{error}");
    // A new transaction reads what is left, as with any other catalog.
    assert!(list_deletions(981_002).unwrap().is_empty());
}

#[test]
fn given_the_latest_snapshot_is_dated_in_the_future_when_a_client_commits_then_it_uses_its_own_time()
 {
    let Some(live) = LiveCatalog::open("fast-clock-before", 983) else {
        return;
    };
    let mut kv = live.kv.clone();
    let mut fast = latest_snapshot(&live.kv, live.catalog).unwrap().unwrap();
    let right_time = fast.created_at_micros;
    fast.created_at_micros += 3_600_000_000;
    let mut batch = crate::KvBatch::new();
    crate::store::stage_snapshot(&mut batch, live.catalog, &fast);
    crate::MutableCatalogKv::commit(&mut kv, batch).unwrap();

    live.commit(&append_file(2, 1, 1, 10, 0)).unwrap();

    let latest = latest_snapshot(&live.kv, live.catalog).unwrap().unwrap();
    assert_eq!(latest.sequence, RawSnapshotSequence(2));
    assert!((right_time..fast.created_at_micros).contains(&latest.created_at_micros));
}

#[test]
fn given_a_transaction_with_a_very_long_change_list_when_committed_then_all_of_it_is_listed() {
    let Some(live) = LiveCatalog::open("long-change-list", 982) else {
        return;
    };
    let changes = (0..5_000)
        .map(|table| format!("created_table:\"main\".\"a table with a long name {table}\""))
        .collect::<Vec<_>>()
        .join(",");
    let append = append_file(2, 1, 1, 10, 0);
    let (header, sections) = append.split_once("data_mutation").unwrap();

    live.commit(&format!(
        "{header}changes_made\t{}\ndata_mutation{sections}",
        crate::runtime_tabular_payload::encode_text(&changes)
    ))
    .unwrap();

    let read = crate::latest_snapshot(&live.kv, live.catalog)
        .unwrap()
        .unwrap();
    assert!(read.changes_stored_apart);
    assert_eq!(
        crate::snapshot_changes::load_long_changes(&live.kv, live.catalog, read.order).unwrap(),
        changes
    );
}

fn read_inline_at(live: &LiveCatalog, reader: u64, snapshot: u64) -> CatalogResult<String> {
    let _request = crate::store::begin_runtime_read_request(Some(reader));
    read_foundationdb_inline_rows_payload(
        &live.kv,
        live.catalog,
        ReadInlineRowsPayload {
            table_name: "ducklake_inlined_data_1_0".to_owned(),
            snapshot: Some(ReadSnapshot::new(crate::DuckLakeSnapshotId(snapshot))),
            include_deleted: false,
        },
    )
    .map(|rows| String::from_utf8(rows).unwrap())
}

#[test]
fn given_flushed_rows_were_cleaned_up_when_a_pinned_reader_reads_them_again_then_it_fails() {
    let Some(live) = LiveCatalog::open("inline-rows-after-cleanup", 971) else {
        return;
    };
    let mut kv = live.kv.clone();
    live.commit(&insert_inline(2, 1, 1, 0, "first")).unwrap();
    live.commit(&append_file(3, 2, 2, 20, 0)).unwrap();
    let reader = 971_001;
    assert!(read_inline_at(&live, reader, 2).unwrap().contains("s:"));
    live.commit(&flush_inline_rows(4, 3, 21, 1, 2)).unwrap();
    crate::expire_snapshots(
        &mut kv,
        live.catalog,
        &[RawSnapshotSequence(2), RawSnapshotSequence(3)],
    )
    .unwrap();
    let removed = live.kv.remove_unreachable_inline_rows(live.catalog);
    assert_eq!(removed.unwrap(), 1);

    crate::runtime_read_versions::invalidate_context(reader);
    let error = read_inline_at(&live, reader, 2).unwrap_err();

    assert!(error.to_string().contains("cleaned up"), "{error}");
}

#[test]
fn given_a_row_deleted_beside_a_flush_was_cleaned_up_when_a_pinned_reader_reads_again_then_it_fails()
 {
    let Some(live) = LiveCatalog::open("inline-delete-beside-flush", 977) else {
        return;
    };
    let mut kv = live.kv.clone();
    live.commit("commit_snapshot\t2\nread_snapshot\t1\ninline\tRegisterInlineRows\ntable\t1\t0\tducklake_inlined_data_1_0\nrow\t0\ts:61\nrow\t1\ts:62\n").unwrap();
    live.commit("commit_snapshot\t3\nread_snapshot\t2\ninline\tDeleteInlineRows\ndelete\t1\tducklake_inlined_data_1_0\t0\ndata_mutation\nfile\t10\t1\tmain/f10.parquet\t1\t100\t1\t\t\t2\t2\ninline\t1\t0\t2\n").unwrap();
    let reader = 977_001;
    assert!(read_inline_at(&live, reader, 2).unwrap().contains("s:61"));
    crate::expire_snapshots(&mut kv, live.catalog, &[RawSnapshotSequence(2)]).unwrap();
    live.kv
        .remove_unreachable_inline_rows(live.catalog)
        .unwrap();

    crate::runtime_read_versions::invalidate_context(reader);
    let error = read_inline_at(&live, reader, 2).unwrap_err();

    assert!(error.to_string().contains("cleaned up"), "{error}");
}

const NEW_TABLE: &str = "metadata\tCreateTables\ntable\t6\t0\tnew-uuid\tnew_table\tmain/new_table/\t\ncolumn\t6\t1\ti\tINT\ttrue\t\t\t\tNULL\tliteral\n";

#[test]
fn given_a_dropped_table_when_its_transaction_partitions_a_new_one_then_both_changes_commit() {
    let Some(live) = LiveCatalog::open("atomic-drop-create-partition", 973) else {
        return;
    };

    live.commit(&format!(
        "commit_snapshot\t2\nread_snapshot\t1\nmetadata\tDropTables\ntable\t2\n{NEW_TABLE}metadata\tChangePartitionKeys\npartition\t6\t7\npartition_field\t6\t7\t0\t1\tidentity\nreserved_ids\npartition_spec\t6\t7\n"
    ))
    .unwrap();

    let latest = latest_snapshot(&live.kv, live.catalog).unwrap().unwrap();
    let load = |id| {
        crate::table_store::load_table_at(&live.kv, live.catalog, TableId(id), latest.order)
            .unwrap()
    };
    assert!(load(2).is_none());
    assert!(load(6).unwrap().partition.is_some());
}

fn is_table_name_taken(live: &LiveCatalog, name: &str) -> bool {
    let key = crate::keys::current_table_name_key(live.catalog, crate::SchemaId(0), name);
    live.kv.get(&key).unwrap().is_some()
}

#[test]
fn given_a_name_that_tables_pass_on_in_one_commit_when_committed_then_each_name_finds_its_table() {
    let Some(live) = LiveCatalog::open("atomic-passed-on-names", 975) else {
        return;
    };
    let first = live.table_names();
    let [items, other] = first.as_slice() else {
        panic!("{first:?}");
    };

    live.commit(&format!(
        "commit_snapshot\t2\nread_snapshot\t1\nmetadata\tRenameTables\ntable\t1\tthird\ntable\t2\t{items}\n"
    ))
    .unwrap();

    assert!(is_table_name_taken(&live, "third"));
    assert!(is_table_name_taken(&live, items));
    assert!(!is_table_name_taken(&live, other));

    live.commit("commit_snapshot\t3\nread_snapshot\t2\nmetadata\tDropTables\ntable\t1\nmetadata\tRenameTables\ntable\t2\tthird\n")
    .unwrap();

    assert!(is_table_name_taken(&live, "third"));
    assert!(!is_table_name_taken(&live, items));
}

#[test]
fn given_a_delete_file_written_for_older_deletes_when_an_older_reader_deletes_then_it_conflicts() {
    let Some(live) = LiveCatalog::open("delete-file-for-older-deletes", 953) else {
        return;
    };
    live.commit(&append_file(2, 1, 1, 10, 0)).unwrap();
    live.commit(&append_file(3, 2, 1, 11, 10)).unwrap();
    let read_order = latest_snapshot(&live.kv, live.catalog)
        .unwrap()
        .unwrap()
        .order;
    live.commit(&delete_from_file(4, 3, 1, 3)).unwrap();
    // A flush of inlined deletions writes a file whose deletes are older.
    let mut kv = live.kv.clone();
    let key = crate::keys::current_delete_file_key(live.catalog, crate::DataFileId(10));
    let mut row = crate::DeleteFileRow::decode(&kv.get(&key).unwrap().unwrap()).unwrap();
    row.validity.begin_order = read_order;
    row.max_partial_order = Some(read_order);
    let mut batch = crate::KvBatch::new();
    batch.put(key, row.encode());
    crate::MutableCatalogKv::commit(&mut kv, batch).unwrap();

    let stale = live.commit(&delete_from_file(5, 3, 2, 3));

    assert_retryable_conflict(stale);
}

#[test]
fn given_an_expiry_in_a_commit_when_another_expiry_lands_first_then_the_commit_conflicts() {
    let Some(live) = LiveCatalog::open("racing-expiry", 954) else {
        return;
    };
    live.commit(&append_file(2, 1, 1, 10, 0)).unwrap();
    live.commit(&append_file(3, 2, 1, 11, 10)).unwrap();
    let mut kv = live.kv.clone();
    let catalog = live.catalog;
    set_before_commit(Box::new(move || {
        crate::expire_snapshots(&mut kv, catalog, &[RawSnapshotSequence(1)]).unwrap();
    }));

    let raced =
        live.commit(&("expired_snapshots\t1-2\n".to_owned() + &append_file(4, 3, 1, 12, 20)));

    assert_retryable_conflict(raced);
    let snapshots = crate::list_snapshots(&live.kv, live.catalog).unwrap();
    assert!(snapshots.iter().any(|row| row.sequence.0 == 2));
}

#[test]
fn given_an_attempt_without_changes_when_committed_then_its_snapshot_exists() {
    let Some(live) = LiveCatalog::open("attempt-without-changes", 955) else {
        return;
    };

    live.commit("commit_snapshot\t2\nread_snapshot\t1\n")
        .unwrap();

    assert_eq!(live.latest_sequence(), RawSnapshotSequence(2));
}
