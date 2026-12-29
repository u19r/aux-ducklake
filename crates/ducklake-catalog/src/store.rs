#[cfg(feature = "runtime-metrics")]
use std::panic::Location;
use std::{
    cell::RefCell,
    collections::BTreeMap,
    sync::{Mutex, OnceLock},
};

use crate::{
    CatalogError, CatalogId, CatalogResult, KvBatch, MutableCatalogKv, OrderedCatalogKv,
    RangeDirection, RawSnapshotSequence, SnapshotRow,
    conflict_watermarks::stage_conflict_watermarks_initialized,
    ids::{CatalogOrderId, CatalogOrderKind},
    keys::{
        decode_snapshot_timestamp_key, latest_snapshot_row_key, prefix_end, raw_snapshot_row_key,
        snapshot_key, snapshot_prefix, snapshot_timestamp_key, snapshot_timestamp_prefix,
    },
    runtime_metrics::RuntimeMetricStage,
    snapshot_expiry::SnapshotExpiry,
    snapshot_keys::snapshot_timestamp_scan_start,
};
#[cfg(feature = "runtime-metrics")]
use crate::{
    runtime_metrics::{RuntimeMetricStatus, record_runtime_request_elapsed},
    runtime_protocol::RuntimeCatalogBackend,
};

pub const SUPPORTED_DUCKLAKE_COMMIT: &str = env!("AUX_DUCKLAKE_SUPPORTED_COMMIT");

#[cfg(feature = "runtime-metrics")]
macro_rules! record_latest_snapshot_callsite {
    ($started:expr) => {
        record_latest_snapshot_metric(Location::caller(), $started)
    };
}

#[cfg(not(feature = "runtime-metrics"))]
macro_rules! record_latest_snapshot_callsite {
    ($started:expr) => {{
        let _ = $started;
    }};
}

#[cfg(feature = "runtime-metrics")]
macro_rules! record_snapshot_list_callsite {
    ($operation:expr, $started:expr) => {
        record_snapshot_list_metric($operation, Location::caller(), $started)
    };
}

#[cfg(not(feature = "runtime-metrics"))]
macro_rules! record_snapshot_list_callsite {
    ($operation:expr, $started:expr) => {{
        let _ = ($operation, $started);
    }};
}

pub(crate) fn invalidate_runtime_read_context(catalog: CatalogId) {
    crate::catalog_request_read_set::invalidate_after_mutation(catalog);
    #[cfg(not(test))]
    {
        crate::table_store::invalidate_runtime_table_read_context(catalog);
        crate::runtime_inline_rows::invalidate_inline_read_context(catalog);
    }
}

/// Drop the latest-snapshot identity for one failed runtime request without
/// dropping the immutable file/inline captures owned by its read context.
///
/// Catalog mutation failures must make a retry observe the latest catalog
/// state.  The context snapshot cache is keyed by namespace, catalog, and
/// context id, so matching the catalog and context id here cannot make a
/// continuation use another catalog's snapshot.  The immutable inline capture
/// cache deliberately is not touched: an active query may still be consuming
/// the file/inline payload captured before a concurrent mutation.
pub(crate) fn invalidate_runtime_read_context_snapshot(catalog: CatalogId, read_context_id: u64) {
    #[cfg(feature = "foundationdb")]
    {
        crate::runtime_read_versions::invalidate_context(read_context_id);
        crate::read_result_cache::unpin_state(catalog, read_context_id);
    }
    if let Ok(mut caches) = runtime_read_context_snapshot_caches().lock() {
        caches.retain(|key, _| key.catalog != catalog || key.read_context_id != read_context_id);
    }
    crate::catalog_request_read_set::invalidate_snapshot(catalog);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct RuntimeReadContextKey {
    namespace: crate::CatalogCacheNamespace,
    catalog: CatalogId,
    read_context_id: u64,
}

#[derive(Clone)]
struct PinnedSnapshot {
    row: Option<SnapshotRow>,
    /// The FoundationDB version that `row` was read at.
    read_version: Option<i64>,
}

static RUNTIME_READ_CONTEXT_SNAPSHOT_CACHES: OnceLock<
    Mutex<BTreeMap<RuntimeReadContextKey, PinnedSnapshot>>,
> = OnceLock::new();

fn runtime_read_context_snapshot_caches()
-> &'static Mutex<BTreeMap<RuntimeReadContextKey, PinnedSnapshot>> {
    RUNTIME_READ_CONTEXT_SNAPSHOT_CACHES.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn runtime_read_context_key(
    namespace: crate::CatalogCacheNamespace,
    catalog: CatalogId,
    read_context_id: u64,
) -> RuntimeReadContextKey {
    RuntimeReadContextKey {
        namespace: namespace.without_read_context(),
        catalog,
        read_context_id,
    }
}

pub(crate) fn end_runtime_read_context(
    namespace: crate::CatalogCacheNamespace,
    catalog: CatalogId,
    read_context_id: u64,
) {
    #[cfg(feature = "foundationdb")]
    crate::runtime_read_versions::end_context(namespace, read_context_id);
    let key = runtime_read_context_key(namespace, catalog, read_context_id);
    if let Ok(mut caches) = runtime_read_context_snapshot_caches().lock() {
        caches.remove(&key);
    }
    #[cfg(feature = "foundationdb")]
    crate::read_result_cache::unpin_state(catalog, read_context_id);
    crate::catalog_request_read_set::end_context(namespace, catalog, read_context_id);
}

thread_local! {
    static ACTIVE_RUNTIME_READ_CONTEXT: RefCell<Option<u64>> = const { RefCell::new(None) };
}

pub(crate) struct RuntimeReadRequestGuard {
    _reads: crate::catalog_request_read_set::RequestReadSetGuard,
    #[cfg(feature = "foundationdb")]
    _versions: crate::runtime_read_versions::ReadVersionRequestGuard,
    previous_context: Option<u64>,
    context_id: Option<u64>,
    invalidate_catalog: Option<(CatalogId, Option<u64>)>,
}

pub(crate) fn begin_runtime_read_request(context_id: Option<u64>) -> RuntimeReadRequestGuard {
    let reads = crate::catalog_request_read_set::begin();
    let previous_context = ACTIVE_RUNTIME_READ_CONTEXT.with(|active| active.replace(context_id));
    RuntimeReadRequestGuard {
        _reads: reads,
        #[cfg(feature = "foundationdb")]
        _versions: crate::runtime_read_versions::begin_request(),
        previous_context,
        context_id,
        invalidate_catalog: None,
    }
}

pub(crate) fn active_runtime_read_context_id() -> Option<u64> {
    ACTIVE_RUNTIME_READ_CONTEXT.with(|active| *active.borrow())
}

impl RuntimeReadRequestGuard {
    pub(crate) fn end_context(&mut self) {
        let Some(context_id) = self.context_id.take() else {
            return;
        };
        let _ = context_id;
        crate::catalog_request_read_set::clear();
    }

    pub(crate) fn invalidate_catalog_on_drop(
        &mut self,
        catalog: CatalogId,
        caller_context_id: Option<u64>,
    ) {
        self.invalidate_catalog = Some((catalog, caller_context_id));
    }
}

impl Drop for RuntimeReadRequestGuard {
    fn drop(&mut self) {
        if let Some((catalog, caller_context_id)) = self.invalidate_catalog {
            invalidate_runtime_read_context(catalog);
            if let Some(read_context_id) = caller_context_id {
                invalidate_runtime_read_context_snapshot(catalog, read_context_id);
            }
        }
        ACTIVE_RUNTIME_READ_CONTEXT.with(|active| {
            active.replace(self.previous_context.take());
        });
    }
}

pub fn initialize_empty_catalog(
    kv: &mut impl MutableCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<SnapshotRow> {
    invalidate_runtime_read_context(catalog);
    let order = kv.generated_order_id()?;
    let row = SnapshotRow::initial(order);
    let mut batch = KvBatch::new();
    stage_snapshot(&mut batch, catalog, &row);
    stage_conflict_watermarks_initialized(&mut batch, catalog);
    kv.commit(batch)?;
    invalidate_runtime_read_context(catalog);
    Ok(row)
}

pub fn initialize_catalog_if_absent(
    kv: &mut impl MutableCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<SnapshotRow> {
    invalidate_runtime_read_context(catalog);
    match latest_snapshot(kv, catalog)? {
        Some(row) => Ok(row),
        None => initialize_empty_catalog(kv, catalog),
    }
}

#[track_caller]
pub fn latest_snapshot(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Option<SnapshotRow>> {
    resolve_latest_snapshot(kv, catalog, latest_snapshot_uncached)
}

#[track_caller]
pub(crate) fn prepared_latest_snapshot(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    projection: crate::catalog_request_read_set::CatalogHeaderProjection,
) -> CatalogResult<Option<SnapshotRow>> {
    resolve_latest_snapshot(kv, catalog, |kv, catalog| {
        prepared_snapshot_read(kv, catalog, projection)
    })
}

#[track_caller]
fn resolve_latest_snapshot<K: OrderedCatalogKv>(
    kv: &K,
    catalog: CatalogId,
    fetch: impl FnOnce(&K, CatalogId) -> LatestSnapshotRead,
) -> CatalogResult<Option<SnapshotRow>> {
    if let Some(snapshot) = find_cached_snapshot(kv, catalog)? {
        return Ok(snapshot);
    }
    let result = fetch(kv, catalog);
    record_latest_snapshot_callsite!(result.started);
    pin_latest_snapshot(kv, catalog, result.row?)
}

fn find_cached_snapshot(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Option<Option<SnapshotRow>>> {
    let cache_key = (kv.catalog_cache_namespace(), catalog);
    if let Some(snapshot) = crate::catalog_request_read_set::find_snapshot(kv, catalog) {
        return Ok(Some(snapshot));
    }
    if let Some(read_context_id) = active_runtime_read_context_id()
        && let Some(snapshot) = runtime_read_context_snapshot_caches()
            .lock()
            .map_err(|_| {
                CatalogError::Backend(
                    "runtime read-context snapshot registry is unavailable".to_owned(),
                )
            })?
            .get(&runtime_read_context_key(
                cache_key.0,
                catalog,
                read_context_id,
            ))
            .map(|pinned| pinned.row.clone())
    {
        crate::catalog_request_read_set::remember_snapshot(kv, catalog, snapshot.clone());
        return Ok(Some(snapshot));
    }
    Ok(None)
}

/// The version that the active read context read its latest snapshot at. It is
/// 0 when that is not known, so that anything counts as newer.
pub(crate) fn pinned_read_version(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Option<i64>> {
    let Some(read_context_id) = active_runtime_read_context_id() else {
        return Ok(None);
    };
    latest_snapshot(kv, catalog)?;
    let key = runtime_read_context_key(kv.catalog_cache_namespace(), catalog, read_context_id);
    let caches = runtime_read_context_snapshot_caches().lock().map_err(|_| {
        CatalogError::Backend("runtime read-context snapshot registry is unavailable".to_owned())
    })?;
    let version = caches.get(&key).and_then(|pinned| pinned.read_version);
    Ok(Some(version.unwrap_or(0)))
}

fn pin_latest_snapshot(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    snapshot: Option<SnapshotRow>,
) -> CatalogResult<Option<SnapshotRow>> {
    let cache_key = (kv.catalog_cache_namespace(), catalog);
    let result = if let Some(read_context_id) = active_runtime_read_context_id() {
        let key = runtime_read_context_key(cache_key.0, catalog, read_context_id);
        let mut caches = runtime_read_context_snapshot_caches().lock().map_err(|_| {
            CatalogError::Backend(
                "runtime read-context snapshot registry is unavailable".to_owned(),
            )
        })?;
        match caches.entry(key) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                #[cfg(feature = "foundationdb")]
                let read_version = crate::runtime_read_versions::request_version(cache_key.0);
                #[cfg(not(feature = "foundationdb"))]
                let read_version = None;
                entry.insert(PinnedSnapshot {
                    row: snapshot.clone(),
                    read_version,
                });
                snapshot
            }
            std::collections::btree_map::Entry::Occupied(entry) => entry.get().row.clone(),
        }
    } else {
        snapshot
    };
    crate::catalog_request_read_set::remember_snapshot(kv, catalog, result.clone());
    Ok(result)
}

pub(crate) fn prepared_snapshot_read(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    projection: crate::catalog_request_read_set::CatalogHeaderProjection,
) -> LatestSnapshotRead {
    let started = RuntimeMetricStage::start();
    let row = crate::catalog_request_read_set::fetch_preparation_snapshot(kv, catalog, projection);
    LatestSnapshotRead { row, started }
}

pub(crate) struct LatestSnapshotRead {
    pub(crate) row: CatalogResult<Option<SnapshotRow>>,
    started: RuntimeMetricStage,
}

pub(crate) fn latest_snapshot_uncached(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> LatestSnapshotRead {
    let started = RuntimeMetricStage::start();
    let row = crate::catalog_request_read_set::fetch_latest_snapshot(kv, catalog);
    LatestSnapshotRead { row, started }
}

#[cfg(feature = "runtime-metrics")]
fn record_latest_snapshot_metric(caller: &'static Location<'static>, started: RuntimeMetricStage) {
    record_runtime_request_elapsed(
        RuntimeCatalogBackend::FoundationDb,
        &format!(
            "latest_snapshot:{}:{}",
            caller.file().rsplit('/').next().unwrap_or(caller.file()),
            caller.line()
        ),
        RuntimeMetricStatus::Ok,
        started.elapsed_micros(),
    );
}

#[track_caller]
pub fn list_snapshots(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<SnapshotRow>> {
    load_snapshots(kv, catalog)
}

/// The retained snapshots, read again. A decision to remove something reads
/// them after what it removes: a cached list can lack a snapshot that uses it.
#[track_caller]
pub(crate) fn load_snapshots(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<SnapshotRow>> {
    let started = RuntimeMetricStage::start();
    let mut rows = kv
        .scan_prefix(
            &snapshot_timestamp_prefix(catalog),
            RangeDirection::Forward,
            usize::MAX,
        )?
        .into_iter()
        .map(|item| decode_timestamp_snapshot(catalog, &item))
        .collect::<CatalogResult<Vec<_>>>()?;
    rows.sort_by_key(|snapshot| snapshot.order);
    record_snapshot_list_callsite!("list_snapshots", started);
    Ok(rows)
}

#[track_caller]
pub fn list_all_snapshots(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<SnapshotRow>> {
    let started = RuntimeMetricStage::start();
    let rows = kv
        .scan_prefix(
            &snapshot_prefix(catalog),
            RangeDirection::Forward,
            usize::MAX,
        )?
        .into_iter()
        .map(|item| decode_snapshot_item(catalog, &item.key, &item.value))
        .collect::<CatalogResult<Vec<_>>>();
    record_snapshot_list_callsite!("list_all_snapshots", started);
    rows
}

pub(crate) fn runtime_read_context_enabled() -> bool {
    active_runtime_read_context_id().is_some()
}

#[cfg(feature = "runtime-metrics")]
fn record_snapshot_list_metric(
    operation: &str,
    caller: &'static Location<'static>,
    started: RuntimeMetricStage,
) {
    record_runtime_request_elapsed(
        RuntimeCatalogBackend::FoundationDb,
        &format!(
            "{}:{}:{}",
            operation,
            caller.file().rsplit('/').next().unwrap_or(caller.file()),
            caller.line()
        ),
        RuntimeMetricStatus::Ok,
        started.elapsed_micros(),
    );
}

pub fn list_snapshots_older_than(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    older_than_micros: i64,
) -> CatalogResult<Vec<SnapshotRow>> {
    kv.scan_range(
        &snapshot_timestamp_prefix(catalog),
        &snapshot_timestamp_scan_start(catalog, older_than_micros),
        RangeDirection::Forward,
        usize::MAX,
    )?
    .iter()
    .map(|item| decode_timestamp_snapshot(catalog, item))
    .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotTimestampBound {
    Lower,
    Upper,
}

pub fn snapshot_by_timestamp(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    timestamp_micros: i64,
    bound: SnapshotTimestampBound,
) -> CatalogResult<Option<SnapshotRow>> {
    let prefix = snapshot_timestamp_prefix(catalog);
    let (start, end, direction) = match bound {
        SnapshotTimestampBound::Lower => (
            snapshot_timestamp_scan_start(catalog, timestamp_micros),
            prefix_end(&prefix),
            RangeDirection::Forward,
        ),
        SnapshotTimestampBound::Upper => (
            prefix.clone(),
            timestamp_micros.checked_add(1).map_or_else(
                || prefix_end(&prefix),
                |next| snapshot_timestamp_scan_start(catalog, next),
            ),
            RangeDirection::Reverse,
        ),
    };
    kv.scan_range(&start, &end, direction, 1)?
        .first()
        .map(|item| decode_timestamp_snapshot(catalog, item))
        .transpose()
}

/// The commit with this snapshot id, also after the snapshot expired.
pub fn snapshot_by_raw_sequence(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    raw_sequence: RawSnapshotSequence,
) -> CatalogResult<Option<SnapshotRow>> {
    // Most reads name the snapshot that their transaction already pinned.
    if let Some(Some(latest)) = find_cached_snapshot(kv, catalog)?
        && latest.sequence == raw_sequence
    {
        return Ok(Some(latest));
    }
    kv.get(&raw_snapshot_row_key(catalog, raw_sequence))?
        .map(|value| decode_latest_snapshot_value(&value))
        .transpose()
}

pub fn expire_snapshots(
    kv: &mut impl MutableCatalogKv,
    catalog: CatalogId,
    raw_sequences: &[RawSnapshotSequence],
) -> CatalogResult<Vec<SnapshotRow>> {
    if raw_sequences.is_empty() {
        return Ok(Vec::new());
    }
    let ranges = raw_sequences
        .iter()
        .map(|sequence| *sequence..=*sequence)
        .collect::<Vec<_>>();
    let expiry = SnapshotExpiry::plan(kv, catalog, &ranges)?;
    let expired = expiry.snapshots.clone();
    if !expired.is_empty() {
        kv.commit(expiry.into_batch(catalog))?;
        invalidate_runtime_read_context(catalog);
    }
    Ok(expired)
}

pub(crate) fn snapshot_row_for_next_sequence(
    latest: Option<SnapshotRow>,
    order: CatalogOrderId,
) -> SnapshotRow {
    SnapshotRow::new(
        order,
        latest.map_or(RawSnapshotSequence::initial(), |snapshot| {
            snapshot.sequence.next()
        }),
    )
}

pub(crate) fn stage_snapshot(batch: &mut KvBatch, catalog: CatalogId, snapshot: &SnapshotRow) {
    batch.put(snapshot_key(catalog, snapshot.order), snapshot.encode());
    batch.put(
        snapshot_timestamp_key(catalog, snapshot.created_at_micros, snapshot.order),
        snapshot.encode(),
    );
    batch.put(
        latest_snapshot_row_key(catalog),
        latest_snapshot_value(snapshot),
    );
    batch.put(
        raw_snapshot_row_key(catalog, snapshot.sequence),
        latest_snapshot_value(snapshot),
    );
}

pub(crate) fn latest_snapshot_value(snapshot: &SnapshotRow) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + snapshot.encode().len());
    out.push(1);
    out.push(match snapshot.order.kind() {
        CatalogOrderKind::UuidV7 => b'u',
        CatalogOrderKind::FdbVersionstamp => b'f',
    });
    out.extend_from_slice(&snapshot.encode());
    out
}

#[cfg(feature = "foundationdb")]
pub(crate) const fn latest_snapshot_value_order_offset() -> usize {
    2 + 1
}

#[cfg(feature = "foundationdb")]
pub(crate) fn stage_fdb_snapshot_indexes(
    kv: &crate::FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    snapshot: &SnapshotRow,
) -> CatalogResult<()> {
    let value = crate::fdb_versionstamp::versionstamped_value(
        &latest_snapshot_value(snapshot),
        latest_snapshot_value_order_offset(),
    )?;
    for key in [
        latest_snapshot_row_key(catalog),
        raw_snapshot_row_key(catalog, snapshot.sequence),
    ] {
        trx.atomic_op(
            &kv.namespaced_key(&key),
            &value,
            foundationdb::options::MutationType::SetVersionstampedValue,
        );
    }
    Ok(())
}

pub(crate) fn decode_latest_snapshot_value(value: &[u8]) -> CatalogResult<SnapshotRow> {
    if value.len() < 2 || value[0] != 1 {
        return Err(crate::CatalogError::Decode(
            "latest snapshot row has invalid version".to_owned(),
        ));
    }
    let order_kind = match value[1] {
        b'u' => CatalogOrderKind::UuidV7,
        b'f' => CatalogOrderKind::FdbVersionstamp,
        other => {
            return Err(crate::CatalogError::Decode(format!(
                "latest snapshot row has unknown order kind 0x{other:02x}"
            )));
        }
    };
    let mut row = SnapshotRow::decode(&value[2..])?;
    row.order = CatalogOrderId::from_bytes(order_kind, row.order.as_bytes());
    Ok(row)
}

pub(crate) fn decode_timestamp_snapshot(
    catalog: CatalogId,
    item: &crate::RangeItem,
) -> CatalogResult<SnapshotRow> {
    let (created_at_micros, order) = decode_snapshot_timestamp_key(catalog, &item.key)?;
    let row = decode_snapshot_item(catalog, &snapshot_key(catalog, order), &item.value)?;
    if row.created_at_micros != created_at_micros {
        return Err(CatalogError::Decode(
            "snapshot timestamp index does not match its row".to_owned(),
        ));
    }
    Ok(row)
}

pub(crate) fn decode_snapshot_item(
    catalog: CatalogId,
    key: &[u8],
    value: &[u8],
) -> CatalogResult<SnapshotRow> {
    let mut row = SnapshotRow::decode(value)?;
    row.order = snapshot_order_from_key(catalog, key, row.order)?;
    Ok(row)
}

fn snapshot_order_from_key(
    catalog: CatalogId,
    key: &[u8],
    value_order: CatalogOrderId,
) -> CatalogResult<CatalogOrderId> {
    let prefix = snapshot_prefix(catalog);
    let Some(tail) = key.strip_prefix(prefix.as_slice()) else {
        return Err(crate::CatalogError::InvalidKey(
            "snapshot key has wrong prefix".to_owned(),
        ));
    };
    let bytes: [u8; CatalogOrderId::LEN] = tail.try_into().map_err(|_| {
        crate::CatalogError::InvalidKey(format!(
            "snapshot key order must be {} bytes, got {}",
            CatalogOrderId::LEN,
            tail.len()
        ))
    })?;
    let kind = if value_order.as_bytes() == bytes {
        value_order.kind()
    } else {
        CatalogOrderKind::FdbVersionstamp
    };
    Ok(CatalogOrderId::from_bytes(kind, bytes))
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod store_tests;
