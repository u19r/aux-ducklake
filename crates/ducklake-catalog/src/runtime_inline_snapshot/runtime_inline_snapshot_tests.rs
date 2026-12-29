use std::{
    collections::BTreeMap,
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use super::{
    accumulator::{InlineCurrentAccumulator, InlineCurrentRow, insert_payload_chunks},
    capture::{
        CaptureKey, CapturedInlineRows, CapturedInlineRowsBySchema, MAX_CAPTURE_CACHE_BYTES,
        capture_bounds_for_bytes, capture_weight, captured_inline_current_rows_or_latest,
    },
    capture_cache::{ByteBoundedCache, CaptureFlightRegistry},
    history::{InlineHistoryRequest, load_flush_frontiers},
};
use crate::{
    CatalogCacheNamespace, CatalogError, CatalogId, CatalogOrderId, FakeOrderedCatalogKv, KvBatch,
    RawSnapshotSequence, SchemaId, TableId, ValidityWindow,
    inline_data::{INLINE_PAYLOAD_LIMIT_BYTES, InlineTableChunkRow, inline_table_chunk_key},
};

#[test]
fn concurrent_capture_misses_build_once_and_share_arc() {
    const WORKERS: usize = 8;
    let registry = Arc::new(CaptureFlightRegistry::<u64, usize>::new());
    let entered = Arc::new(Barrier::new(WORKERS + 1));
    let started = Arc::new(Barrier::new(WORKERS + 1));
    let builders = Arc::new(AtomicUsize::new(0));
    let build_gate = Arc::new(Barrier::new(2));
    let pointers = Arc::new(Mutex::new(Vec::with_capacity(WORKERS)));
    let mut workers = Vec::with_capacity(WORKERS);

    for _ in 0..WORKERS {
        let registry = Arc::clone(&registry);
        let entered = Arc::clone(&entered);
        let started = Arc::clone(&started);
        let builders = Arc::clone(&builders);
        let build_gate = Arc::clone(&build_gate);
        let pointers = Arc::clone(&pointers);
        workers.push(thread::spawn(move || {
            entered.wait();
            let (flight, is_builder) = registry.start(7).unwrap();
            started.wait();
            let capture = if is_builder {
                builders.fetch_add(1, Ordering::SeqCst);
                build_gate.wait();
                let capture = Arc::new(42usize);
                registry.complete(&7, &flight, Ok(Arc::clone(&capture)))?
            } else {
                flight.wait()?
            };
            pointers
                .lock()
                .unwrap()
                .push(Arc::as_ptr(&capture) as usize);
            assert_eq!(*capture, 42);
            Ok::<(), CatalogError>(())
        }));
    }

    entered.wait();
    started.wait();
    build_gate.wait();
    for worker in workers {
        worker.join().unwrap().unwrap();
    }

    assert_eq!(builders.load(Ordering::SeqCst), 1);
    let pointers = pointers.lock().unwrap();
    assert_eq!(pointers.len(), WORKERS);
    assert!(pointers.windows(2).all(|pair| pair[0] == pair[1]));
}

#[test]
fn delayed_capture_miss_rechecks_cache_after_flight_completion() {
    let registry = Arc::new(CaptureFlightRegistry::<u64, usize>::new());
    let cache = Arc::new(ByteBoundedCache::new(10));
    let observed_miss = Arc::new(Barrier::new(2));
    let release_delayed_worker = Arc::new(Barrier::new(2));
    let builders = Arc::new(AtomicUsize::new(0));
    let key = 13_u64;

    let delayed_registry = Arc::clone(&registry);
    let delayed_cache = Arc::clone(&cache);
    let delayed_observed_miss = Arc::clone(&observed_miss);
    let delayed_release = Arc::clone(&release_delayed_worker);
    let delayed_builders = Arc::clone(&builders);
    let delayed_worker = thread::spawn(move || {
        assert!(delayed_cache.get(&key).is_none());
        delayed_observed_miss.wait();
        delayed_release.wait();
        delayed_registry
            .get_or_build(key, || {
                if let Some(capture) = delayed_cache.get(&key) {
                    return Ok(capture);
                }
                delayed_builders.fetch_add(1, Ordering::SeqCst);
                let capture = Arc::new(42usize);
                assert!(delayed_cache.insert_shared(key, Arc::clone(&capture), 1, true));
                Ok(capture)
            })
            .unwrap()
    });

    observed_miss.wait();
    let first = registry
        .get_or_build(key, || {
            builders.fetch_add(1, Ordering::SeqCst);
            let capture = Arc::new(42usize);
            assert!(cache.insert_shared(key, Arc::clone(&capture), 1, true));
            Ok(capture)
        })
        .unwrap();
    release_delayed_worker.wait();

    let delayed = delayed_worker.join().unwrap();
    assert_eq!(builders.load(Ordering::SeqCst), 1);
    assert!(Arc::ptr_eq(&first, &delayed));
}

#[test]
fn failed_capture_wakes_waiters_and_allows_retry() {
    const WORKERS: usize = 8;
    let registry = Arc::new(CaptureFlightRegistry::<u64, usize>::new());
    let entered = Arc::new(Barrier::new(WORKERS + 1));
    let started = Arc::new(Barrier::new(WORKERS + 1));
    let builders = Arc::new(AtomicUsize::new(0));
    let build_gate = Arc::new(Barrier::new(2));
    let errors = Arc::new(Mutex::new(Vec::with_capacity(WORKERS)));
    let mut workers = Vec::with_capacity(WORKERS);

    for _ in 0..WORKERS {
        let registry = Arc::clone(&registry);
        let entered = Arc::clone(&entered);
        let started = Arc::clone(&started);
        let builders = Arc::clone(&builders);
        let build_gate = Arc::clone(&build_gate);
        let errors = Arc::clone(&errors);
        workers.push(thread::spawn(move || {
            entered.wait();
            let (flight, is_builder) = registry.start(9).unwrap();
            started.wait();
            let result = if is_builder {
                builders.fetch_add(1, Ordering::SeqCst);
                build_gate.wait();
                registry.complete(
                    &9,
                    &flight,
                    Err(CatalogError::Backend("capture failed".to_owned())),
                )
            } else {
                flight.wait()
            };
            errors.lock().unwrap().push(
                result
                    .map(|capture| *capture)
                    .map_err(|error| error.to_string()),
            );
        }));
    }

    entered.wait();
    started.wait();
    build_gate.wait();
    for worker in workers {
        worker.join().unwrap();
    }

    assert_eq!(builders.load(Ordering::SeqCst), 1);
    let errors = errors.lock().unwrap();
    assert_eq!(errors.len(), WORKERS);
    assert!(errors.iter().all(|result| {
        matches!(result, Err(message) if message == "backend failed: capture failed")
    }));
    drop(errors);

    let retry = registry.get_or_build(9, || Ok(Arc::new(73usize))).unwrap();
    assert_eq!(*retry, 73);
}

#[test]
fn different_capture_keys_build_concurrently() {
    let registry = Arc::new(CaptureFlightRegistry::<u64, usize>::new());
    let (started_tx, started_rx) = mpsc::channel();
    let release = Arc::new(AtomicBool::new(false));
    let mut workers = Vec::new();
    for key in [11_u64, 12_u64] {
        let registry = Arc::clone(&registry);
        let started_tx = started_tx.clone();
        let release = Arc::clone(&release);
        workers.push(thread::spawn(move || {
            registry.get_or_build(key, || {
                started_tx.send(key).unwrap();
                while !release.load(Ordering::Acquire) {
                    thread::yield_now();
                }
                Ok(Arc::new(key as usize))
            })
        }));
    }
    drop(started_tx);

    let first = started_rx.recv_timeout(Duration::from_secs(1));
    let second = started_rx.recv_timeout(Duration::from_secs(1));
    release.store(true, Ordering::Release);
    for worker in workers {
        worker.join().unwrap().unwrap();
    }
    assert!(first.is_ok(), "first capture builder did not start");
    assert!(
        second.is_ok(),
        "second capture builder waited on another key"
    );
}

#[test]
fn byte_bound_evicts_least_recently_used_entries() {
    let cache = ByteBoundedCache::new(10);
    assert!(cache.insert(1, "first", 4, false));
    assert!(cache.insert(2, "second", 4, false));
    assert_eq!(cache.get(&1).as_deref(), Some(&"first"));

    assert!(cache.insert(3, "third", 4, false));

    assert_eq!(cache.get(&1).as_deref(), Some(&"first"));
    assert_eq!(cache.get(&2), None);
    assert_eq!(cache.get(&3).as_deref(), Some(&"third"));
    assert!(cache.total_bytes() <= 10);
}

#[test]
fn byte_bound_does_not_cache_an_entry_larger_than_the_total_bound() {
    let cache = ByteBoundedCache::new(10);

    assert!(!cache.insert(1, "too-large", 11, false));

    assert_eq!(cache.get(&1), None);
    assert_eq!(cache.len(), 0);
    assert_eq!(cache.total_bytes(), 0);
}

#[test]
fn retaining_context_entries_releases_their_weight() {
    let cache = ByteBoundedCache::new(10);
    assert!(cache.insert(1, "first", 6, false));
    assert!(cache.insert(2, "second", 4, false));

    cache.retain(|key| *key != 1);

    assert_eq!(cache.get(&1), None);
    assert_eq!(cache.get(&2).as_deref(), Some(&"second"));
    assert_eq!(cache.total_bytes(), 4);
}

#[test]
fn canonical_payload_bound_supports_one_hundred_inline_rows() {
    let mut rows = Vec::with_capacity(100);
    for row_id in 0_u64..100 {
        rows.push((
            row_id,
            InlineCurrentRow {
                begin_order: CatalogOrderId::uuid_v7(row_id as u128),
                begin_sequence: RawSnapshotSequence(row_id),
                payload: "x".repeat(INLINE_PAYLOAD_LIMIT_BYTES).into(),
            },
        ));
    }
    let mut by_schema = BTreeMap::new();
    by_schema.insert(
        SchemaId(0),
        CapturedInlineRows {
            rows,
            next_row_id: 100,
            ..CapturedInlineRows::default()
        }
        .into(),
    );
    let weight = capture_weight(&CapturedInlineRowsBySchema { rows: by_schema }).unwrap();

    assert!(weight >= 100 * INLINE_PAYLOAD_LIMIT_BYTES);
    assert!(weight < MAX_CAPTURE_CACHE_BYTES);
}

#[test]
fn canonical_payload_bound_supports_one_hundred_rows_per_schema_version() {
    let mut by_schema = BTreeMap::new();
    for schema_id in [SchemaId(0), SchemaId(1)] {
        let mut rows = Vec::with_capacity(100);
        for row_id in 0_u64..100 {
            rows.push((
                row_id,
                InlineCurrentRow {
                    begin_order: CatalogOrderId::uuid_v7(
                        (schema_id.0 as u128) << 64 | row_id as u128,
                    ),
                    begin_sequence: RawSnapshotSequence(row_id),
                    payload: "x".repeat(INLINE_PAYLOAD_LIMIT_BYTES).into(),
                },
            ));
        }
        by_schema.insert(
            schema_id,
            CapturedInlineRows {
                rows,
                next_row_id: 100,
                ..CapturedInlineRows::default()
            }
            .into(),
        );
    }
    let weight = capture_weight(&CapturedInlineRowsBySchema { rows: by_schema }).unwrap();

    assert!(weight >= 2 * 100 * INLINE_PAYLOAD_LIMIT_BYTES);
    assert!(weight < MAX_CAPTURE_CACHE_BYTES);
}

const CATALOG: CatalogId = CatalogId(90);
const TABLE: TableId = TableId(91);
const SCHEMA: SchemaId = SchemaId(92);

fn order(value: u64) -> CatalogOrderId {
    CatalogOrderId::uuid_v7(u128::from(value))
}

/// The payload chunk of a commit that has the same sequence as order.
fn put_chunk(batch: &mut KvBatch, begin: u64, index: u32, count: u32, payload: &str) {
    let chunk = InlineTableChunkRow::new(
        TABLE,
        SCHEMA,
        ValidityWindow::new(order(begin), None),
        RawSnapshotSequence(begin),
        index,
        count,
        payload.as_bytes().to_vec(),
    );
    batch.put(
        inline_table_chunk_key(CATALOG, TABLE, SCHEMA, order(begin), index),
        chunk.encode(),
    );
}

fn put_deletion(batch: &mut KvBatch, delete: u64, row_id: u64) {
    batch.put(
        crate::keys::inline_row_deletion_key(CATALOG, TABLE, SCHEMA, order(delete), row_id),
        vec![1],
    );
}

/// Folds what `(start, snapshot]` changed on top of `base`.
fn fold(
    kv: &FakeOrderedCatalogKv,
    base: Option<&CapturedInlineRows>,
    start: Option<u64>,
    snapshot: u64,
    max_rows: usize,
) -> crate::CatalogResult<CapturedInlineRows> {
    let request = InlineHistoryRequest {
        catalog: CATALOG,
        table: TABLE,
        schema: SCHEMA,
        snapshot: order(snapshot),
    };
    let [payloads, deletions] = request.ranges_after(start.map(order)).map(|range| {
        crate::OrderedCatalogKv::scan_range(
            kv,
            &range.start,
            &range.end,
            range.direction,
            range.limit,
        )
        .unwrap()
    });
    let mut rows = InlineCurrentAccumulator::from_rows(base, max_rows, MAX_CAPTURE_CACHE_BYTES);
    request.fold(&payloads, &deletions, &mut rows)?;
    Ok(rows.finish())
}

fn describe(rows: &CapturedInlineRows) -> Vec<(u64, u64, &str)> {
    rows.rows
        .iter()
        .map(|(row_id, row)| (*row_id, row.begin_sequence.0, row.payload.as_ref()))
        .collect()
}

#[test]
fn given_a_batch_over_the_routing_limit_when_folded_then_every_row_is_kept() {
    let mut kv = FakeOrderedCatalogKv::new();
    let mut batch = KvBatch::new();
    let payload = (0..11)
        .map(|row_id| format!("row\t{row_id}\tvalue\n"))
        .collect::<String>();
    put_chunk(&mut batch, 10, 0, 1, &payload);
    kv.commit(batch).unwrap();

    let max_rows = capture_bounds_for_bytes(MAX_CAPTURE_CACHE_BYTES).0;
    assert_eq!(fold(&kv, None, None, 10, max_rows).unwrap().rows.len(), 11);
}

#[test]
fn given_many_deleted_rows_when_folded_then_only_live_rows_count_against_the_bound() {
    const CHURN: u64 = 10_000;
    let mut kv = FakeOrderedCatalogKv::new();
    let mut batch = KvBatch::new();
    for index in 0..CHURN {
        put_chunk(
            &mut batch,
            index * 2 + 1,
            0,
            1,
            &format!("row\t{index}\ti:1\n"),
        );
        put_deletion(&mut batch, index * 2 + 2, index);
    }
    let last = CHURN * 2 + 1;
    put_chunk(&mut batch, last, 0, 1, "row\t77777\tfinal\n");
    kv.commit(batch).unwrap();

    let rows = fold(&kv, None, None, last, 1).unwrap();
    assert_eq!(rows.next_row_id, 77_778);
    assert_eq!(describe(&rows), [(77_777, last, "row\t77777\tfinal")]);
}

#[test]
fn given_an_update_when_folded_then_the_row_of_the_same_commit_survives_its_deletion() {
    let mut kv = FakeOrderedCatalogKv::new();
    let mut batch = KvBatch::new();
    put_chunk(&mut batch, 1, 0, 1, "row\t4\told\n");
    put_deletion(&mut batch, 2, 4);
    put_chunk(&mut batch, 2, 0, 1, "row\t4\tnew\n");
    kv.commit(batch).unwrap();

    let rows = fold(&kv, None, None, 2, 10).unwrap();
    assert_eq!(describe(&rows), [(4, 2, "row\t4\tnew")]);
}

#[test]
fn given_later_commits_when_an_old_snapshot_is_folded_then_they_are_not_visible() {
    let mut kv = FakeOrderedCatalogKv::new();
    let mut batch = KvBatch::new();
    put_chunk(&mut batch, 1, 0, 1, "row\t42\tvalue\n");
    put_chunk(&mut batch, 2, 0, 1, "row\t43\tlater\n");
    put_deletion(&mut batch, 2, 42);
    kv.commit(batch).unwrap();

    let rows = fold(&kv, None, None, 1, 100).unwrap();
    assert_eq!(rows.next_row_id, 43);
    assert_eq!(describe(&rows), [(42, 1, "row\t42\tvalue")]);
}

#[test]
fn given_every_possible_base_when_folding_the_rest_then_the_rows_equal_a_full_fold() {
    const COMMITS: u64 = 40;
    let mut kv = FakeOrderedCatalogKv::new();
    let mut batch = KvBatch::new();
    for commit in 1..=COMMITS {
        // Each commit inserts two rows in two chunks. Later commits delete one
        // of them, and some insert the deleted row again.
        put_chunk(&mut batch, commit, 0, 2, &format!("row\t{}\ta", commit * 2));
        let again = if commit % 3 == 0 {
            format!("row\t{}\tagain\n", commit * 2 - 4)
        } else {
            String::new()
        };
        put_chunk(
            &mut batch,
            commit,
            1,
            2,
            &format!("b\nrow\t{}\tc\n{again}", commit * 2 + 1),
        );
        if commit > 2 {
            put_deletion(&mut batch, commit, commit * 2 - 4);
        }
    }
    kv.commit(batch).unwrap();

    let full = fold(&kv, None, None, COMMITS, 1_000).unwrap();
    for start in 1..=COMMITS {
        let base = fold(&kv, None, None, start, 1_000).unwrap();
        let rest = fold(&kv, Some(&base), Some(start), COMMITS, 1_000).unwrap();
        assert_eq!(describe(&rest), describe(&full), "base {start}");
        assert_eq!(rest.next_row_id, full.next_row_id);
    }
}

#[test]
fn given_a_flush_when_its_rows_are_removed_then_later_rows_stay() {
    let mut kv = FakeOrderedCatalogKv::new();
    let mut batch = KvBatch::new();
    for commit in 1..=3 {
        put_chunk(&mut batch, commit, 0, 1, &format!("row\t{commit}\tv\n"));
    }
    kv.commit(batch).unwrap();
    let base = fold(&kv, None, None, 3, 10).unwrap();
    let mut rows = InlineCurrentAccumulator::from_rows(Some(&base), 10, 1_000);
    rows.remove_flushed(order(2));

    let rows = rows.finish();
    assert_eq!(describe(&rows), [(3, 3, "row\t3\tv")]);
    assert_eq!(rows.next_row_id, 4);
    assert_eq!(
        describe(&fold(&kv, None, Some(2), 3, 10).unwrap()),
        describe(&rows)
    );
}

#[test]
fn given_a_missing_chunk_when_folded_then_the_payload_is_rejected() {
    let chunk = InlineTableChunkRow::new(
        TABLE,
        SCHEMA,
        ValidityWindow::new(order(1), None),
        RawSnapshotSequence(1),
        0,
        2,
        b"row\t1\tv\n".to_vec(),
    );
    let mut rows = InlineCurrentAccumulator::from_rows(None, 10, 1_000);
    assert!(matches!(
        insert_payload_chunks(&[chunk], &mut rows),
        Err(CatalogError::Decode(message)) if message.contains("not contiguous")
    ));
}

#[test]
fn pinned_context_capture_survives_pressure_and_fails_closed() {
    let cache = ByteBoundedCache::new(10);
    assert!(cache.insert(1, (), 6, true));
    assert!(cache.insert(2, (), 4, false));

    // An active capture is pinned until EndRuntimeReadContext. The unpinned
    // entry may be evicted, but a new active capture is rejected rather than
    // evicting the pinned value.
    assert!(!cache.insert(3, (), 5, true));
    assert!(cache.get(&1).is_some());
    assert_eq!(cache.get(&2), None);
    assert_eq!(cache.get(&3), None);
    assert_eq!(cache.total_bytes(), 6);
}

#[test]
fn active_context_cache_eviction_fails_closed_without_latest_fallback() {
    let cache = ByteBoundedCache::new(1);
    assert!(cache.insert(1, (), 1, false));
    assert!(cache.insert(2, (), 1, false));
    assert_eq!(cache.get(&1), None);

    let mut fallback_called = false;
    let mut request = crate::store::begin_runtime_read_request(Some(91));
    let result = captured_inline_current_rows_or_latest(None, true, || {
        fallback_called = true;
        Ok(Some((Vec::<(u64, InlineCurrentRow)>::new(), 0)))
    });
    assert!(matches!(
        result,
        Err(CatalogError::Backend(message))
            if message == "inline read snapshot capture is unavailable for the active runtime read context"
    ));
    assert!(!fallback_called);
    request.end_context();
}

#[test]
fn no_context_cache_miss_keeps_latest_fallback() {
    let mut fallback_called = false;
    let result = captured_inline_current_rows_or_latest(None, false, || {
        fallback_called = true;
        Ok(Some((Vec::<(u64, InlineCurrentRow)>::new(), 17)))
    })
    .unwrap();

    assert!(fallback_called);
    assert_eq!(result.map(|(_, next_row_id)| next_row_id), Some(17));
}

#[test]
fn context_cleanup_requires_namespace_catalog_and_context_identity() {
    let namespace = CatalogCacheNamespace::foundationdb(1, 2).with_read_context(Some(9));
    let other_namespace = CatalogCacheNamespace::foundationdb(3, 4).with_read_context(Some(9));
    let other_catalog = CatalogId(8);
    let key = CaptureKey {
        namespace,
        catalog: CatalogId(7),
        read_context_id: 9,
        table_id: TableId(1),
        snapshot_order: CatalogOrderId::uuid_v7(1),
    };

    assert!(key.belongs_to(namespace, CatalogId(7), 9));
    assert!(!key.belongs_to(other_namespace, CatalogId(7), 9));
    assert!(!key.belongs_to(namespace, other_catalog, 9));
    assert!(!key.belongs_to(namespace, CatalogId(7), 10));
}

#[derive(Clone)]
struct HistoryCapturePause {
    entered: mpsc::SyncSender<()>,
    resume: Arc<Mutex<mpsc::Receiver<()>>>,
}

static HISTORY_CAPTURE_PAUSES: Mutex<BTreeMap<CatalogCacheNamespace, HistoryCapturePause>> =
    Mutex::new(BTreeMap::new());

pub(super) fn pause_history_capture(namespace: CatalogCacheNamespace) {
    let pause = HISTORY_CAPTURE_PAUSES
        .lock()
        .unwrap()
        .get(&namespace)
        .cloned();
    if let Some(pause) = pause {
        pause.entered.send(()).unwrap();
        pause
            .resume
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
    }
}

#[test]
fn given_live_cleanup_during_historical_capture_when_first_read_runs_then_rows_remain_pinned() {
    if std::env::var("AUX_DUCKLAKE_FDB_LIVE").as_deref() != Ok("1") {
        return;
    }
    use crate::{
        ColumnId, FdbOrderedCatalogKv, InlinedTableRow, MutableCatalogKv, OrderedCatalogKv,
        TableColumnRow, TableRow,
    };
    let catalog = CatalogId(987_063);
    let table_id = TableId(1);
    let schema = SchemaId(1);
    let context = 70_103;
    let prefix = format!(
        "aux-ducklake-test/capture-cleanup/{}/{}/",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let mut kv = FdbOrderedCatalogKv::open_default_with_prefix(prefix.as_bytes()).unwrap();
    kv.initialize_catalog_if_absent_versionstamped(catalog)
        .unwrap();
    let mut table = TableRow::with_catalog_metadata(
        table_id,
        SchemaId(0),
        "capture-race",
        "capture_race",
        "main/capture_race",
        vec![TableColumnRow::new(
            ColumnId(1),
            "value",
            "INTEGER",
            false,
            None,
        )],
        CatalogOrderId::uuid_v7(0),
    );
    table = kv
        .create_table_versionstamped(catalog, table, None)
        .unwrap();
    table
        .inlined_data_tables
        .push(InlinedTableRow::new("ducklake_inlined_data_1_1", 1));
    kv.register_inline_table_payload_with_table_versionstamped(
        catalog,
        table.clone(),
        schema,
        b"row\t0\ti:1\n".to_vec(),
    )
    .unwrap();
    let snapshot = {
        let _request = crate::store::begin_runtime_read_request(Some(context));
        crate::latest_snapshot(&kv, catalog).unwrap().unwrap()
    };
    kv.commit_delete_inline_table_rows_versionstamped(catalog, table_id, schema, &[0], None)
        .unwrap();
    kv.register_inline_table_payload_with_table_versionstamped(
        catalog,
        table,
        schema,
        b"row\t0\ti:2\n".to_vec(),
    )
    .unwrap();
    let namespace = kv
        .catalog_cache_namespace()
        .with_read_context(Some(context));
    // Exercise historical reconstruction after a physical lease renewal.
    crate::runtime_read_versions::end_context(namespace, context);
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (resume_tx, resume_rx) = mpsc::sync_channel(1);
    HISTORY_CAPTURE_PAUSES.lock().unwrap().insert(
        namespace,
        HistoryCapturePause {
            entered: entered_tx,
            resume: Arc::new(Mutex::new(resume_rx)),
        },
    );
    let reader = kv.clone();
    let worker = thread::spawn(move || {
        let _request = crate::store::begin_runtime_read_request(Some(context));
        let payload = crate::runtime_inline_rows::read_foundationdb_inline_rows_payload(
            &reader,
            catalog,
            crate::runtime_inline_rows::ReadInlineRowsPayload {
                table_name: "ducklake_inlined_data_1_1".to_owned(),
                snapshot: Some(crate::runtime_snapshot_range::ReadSnapshot::new(
                    crate::DuckLakeSnapshotId(snapshot.sequence.0),
                )),
                include_deleted: false,
            },
        );
        super::capture::end_runtime_read_context(&reader, catalog, context);
        payload
    });
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let mut cleanup = KvBatch::new();
    let prefix = crate::inline_data::inline_table_prefix(catalog, table_id, schema);
    for item in kv
        .scan_prefix(&prefix, crate::RangeDirection::Forward, usize::MAX)
        .unwrap()
    {
        cleanup.delete(item.key);
    }
    kv.commit(cleanup).unwrap();
    resume_tx.send(()).unwrap();
    let payload = String::from_utf8(worker.join().unwrap().unwrap()).unwrap();
    HISTORY_CAPTURE_PAUSES.lock().unwrap().remove(&namespace);
    assert_eq!(payload.matches("row_change\t").count(), 1, "{payload}");
    assert!(payload.contains("\ti:1\n"), "{payload}");
    assert!(!payload.contains("\ti:2\n"), "{payload}");
    let database = crate::fdb_runtime::shared_foundationdb_database(None).unwrap();
    crate::clear_foundationdb_prefix(&database, kv.key_prefix()).unwrap();
}

#[test]
fn given_many_flushes_when_frontiers_load_then_each_schema_has_its_newest_visible_one() {
    let mut kv = FakeOrderedCatalogKv::new();
    let mut batch = KvBatch::new();
    let mut put_flush = |end: u64, schema: u64, max_begin: u64| {
        batch.put(
            crate::keys::InlineFlushWatermarkKey {
                table_id: TABLE,
                end_order: order(end),
                schema_id: SchemaId(schema),
                max_begin_order: order(max_begin),
            }
            .encode(CATALOG),
            Vec::new(),
        );
    };
    for index in 1..=2_000 {
        put_flush(2_000 + index, 1, index);
    }
    put_flush(5_000, 2, 5_000);
    put_flush(6_000, 1, 5_000);
    kv.commit(batch).unwrap();

    let frontiers = load_flush_frontiers(&kv, CATALOG, TABLE, order(5_000)).unwrap();
    assert_eq!(
        frontiers,
        BTreeMap::from([(SchemaId(1), order(2_000)), (SchemaId(2), order(5_000))])
    );
}
