//! Results of catalog reads, shared by all transactions of this process.
//!
//! A read depends only on its payload and on the part of the catalog state that
//! it can see. Each part has a version: every commit gives the catalog a new
//! latest snapshot, a schema change gives it a new schema version, a commit
//! gives each table that it changes a new table version, and a change without
//! a snapshot gives it a new maintenance version. A result stays correct for
//! every transaction that pins the same version.

use std::{
    collections::BTreeMap,
    sync::{Arc, LazyLock, Mutex, PoisonError},
};

use crate::{
    CatalogCacheNamespace, CatalogId, OrderedCatalogKv, SnapshotRow, TableId,
    catalog_request_read_set::find_values,
    keys::{catalog_snapshot_version_key, maintenance_version_key, table_version_key},
    lru_cache::LruCache,
    runtime_inline_ops::generated_inline_table_ids,
    runtime_protocol::RuntimeRequestRef,
};

const MAX_CACHED_BYTES: usize = 64 * 1024 * 1024;
const MAX_CACHED_RESULT_BYTES: usize = 8 * 1024 * 1024;
/// What an entry takes besides its payloads.
const ENTRY_OVERHEAD_BYTES: usize = 256;
/// The tables of a catalog whose versions each transaction reads at its start.
const MAX_WATCHED_TABLES: usize = 32;

/// The part of the catalog that a result depends on, and its version.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Scope {
    Catalog(crate::CatalogOrderId),
    Schema(Option<Vec<u8>>),
    Table(TableId, Vec<u8>),
}

struct CatalogState {
    namespace: CatalogCacheNamespace,
    catalog: CatalogId,
    latest: SnapshotRow,
    maintenance: Option<Vec<u8>>,
    schema: Option<Vec<u8>>,
    tables: BTreeMap<TableId, Vec<u8>>,
}

#[derive(Clone)]
struct PinnedState {
    state: Arc<CatalogState>,
    /// A read at a later version can see changes that this state lacks.
    read_version: i64,
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ResultKey {
    namespace: CatalogCacheNamespace,
    catalog: CatalogId,
    maintenance: Option<Vec<u8>>,
    scope: Scope,
    operation: String,
    payload: Vec<u8>,
}

type CatalogKey = (CatalogCacheNamespace, CatalogId);
type ResultCache = LruCache<Arc<ResultKey>, Arc<Vec<u8>>>;

static PINNED: Mutex<BTreeMap<(CatalogId, u64), PinnedState>> = Mutex::new(BTreeMap::new());
static RESULTS: LazyLock<Mutex<ResultCache>> =
    LazyLock::new(|| Mutex::new(LruCache::new(MAX_CACHED_BYTES)));
static WATCHED_TABLES: LazyLock<Mutex<BTreeMap<CatalogKey, LruCache<TableId, ()>>>> =
    LazyLock::new(Mutex::default);

/// What a read can see, besides its payload.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Visibility {
    /// Tables, columns, schemas, views and macros, and facts about files that
    /// do not change while the files exist.
    Schema,
    /// The table or inline table that the payload names.
    Table,
    Catalog,
}

/// What a result depends on, if on nothing but the payload and the catalog.
fn visibility_of(operation: &str) -> Option<Visibility> {
    match operation {
        "GetBeginSnapshotForSchemaVersion"
        | "GetCatalogForSnapshot"
        | "GetTableSchemaVersions"
        | "ListCurrentMetadataFileColumnStatsForDataFileIds"
        | "ListFilePartitionValuesForDataFileIds"
        | "ListPartitionSchemaVersions" => Some(Visibility::Schema),
        "GetInlineNextRowIds"
        | "InlineFileDeletionsExist"
        | "ListDataFilesAt"
        | "ListGlobalStatsForSnapshot"
        | "ListInlineFileDeletions"
        | "ListInlinedTables"
        | "ListNullOnlyColumns"
        | "ReadInlineRows"
        | "ReadInlineRowsForAggregateStats"
        | "ReadInlineRowsForFlush"
        | "ReadInlineRowsForGlobalStatsBatch" => Some(Visibility::Table),
        "GetNextColumnId"
        | "GetSnapshotAt"
        | "GetSnapshotAtTimestamp"
        | "ListColumnMappings"
        | "ListConfigOptions"
        | "ListDataFileChanges"
        | "ListInlineRowDeletions"
        | "ListInlineRowInsertions"
        | "ListOldFilesForCleanup"
        | "ListSnapshots"
        | "ListTableDeletions"
        | "ListTableSizes"
        | "ListTablesWithDataFiles"
        | "ListUnmergedDataFiles" => Some(Visibility::Catalog),
        _ => None,
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The tables that recent requests read, whose versions a new transaction
/// reads together with the latest snapshot.
pub(crate) fn watched_tables(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> Vec<TableId> {
    let namespace = kv.catalog_cache_namespace().without_read_context();
    lock(&WATCHED_TABLES)
        .get(&(namespace, catalog))
        .map(|tables| tables.keys().copied().collect())
        .unwrap_or_default()
}

fn watch_table(namespace: CatalogCacheNamespace, catalog: CatalogId, table: TableId) {
    lock(&WATCHED_TABLES)
        .entry((namespace, catalog))
        .or_insert_with(|| LruCache::new(MAX_WATCHED_TABLES))
        .insert(table, ());
}

/// Records the state that the active read context just pinned. The versions
/// must come from the same batch as the latest snapshot.
pub(crate) fn pin_state(kv: &impl OrderedCatalogKv, catalog: CatalogId, latest: &SnapshotRow) {
    let namespace = kv.catalog_cache_namespace();
    let Some(context) = crate::store::active_runtime_read_context_id() else {
        return;
    };
    let Some(read_version) = crate::runtime_read_versions::request_version(namespace) else {
        return;
    };
    let Some(versions) = find_values(
        kv,
        catalog,
        &[
            maintenance_version_key(),
            catalog_snapshot_version_key(catalog),
        ],
    ) else {
        return;
    };
    let [maintenance, schema] = versions.try_into().unwrap_or_default();
    let tables = watched_tables(kv, catalog)
        .into_iter()
        .filter_map(|table| {
            let version = find_values(kv, catalog, &[table_version_key(catalog, table)])?;
            Some((table, version.into_iter().next()??))
        })
        .collect();
    lock(&PINNED)
        .entry((catalog, context))
        .or_insert_with(|| PinnedState {
            state: Arc::new(CatalogState {
                namespace: namespace.without_read_context(),
                catalog,
                latest: latest.clone(),
                maintenance,
                schema,
                tables,
            }),
            read_version,
        });
}

pub(crate) fn unpin_state(catalog: CatalogId, context: u64) {
    lock(&PINNED).remove(&(catalog, context));
}

/// The place of one shareable result.
pub(crate) struct ResultSlot {
    key: Arc<ResultKey>,
    context: u64,
    read_version: i64,
}

/// A payload whose result does not depend on which snapshot is the latest.
struct CurrentPayload {
    payload: Vec<u8>,
    table: Option<TableId>,
}

impl CurrentPayload {
    /// Takes the latest snapshot's id out of `payload`. A payload that names
    /// another snapshot, or something else than one table, has none.
    fn parse(payload: &[u8], latest: &SnapshotRow) -> Option<Self> {
        let text = std::str::from_utf8(payload).ok()?;
        let mut tables = std::collections::BTreeSet::new();
        let mut current = Vec::with_capacity(payload.len());
        for line in text.lines() {
            if let Some(id) = line.strip_prefix("snapshot_id=") {
                if id.parse() != Ok(latest.sequence.0) {
                    return None;
                }
                continue;
            }
            if line.contains("snapshot_id") {
                return None;
            }
            if let Some(id) = line.strip_prefix("table_id=") {
                tables.insert(TableId(id.parse().ok()?));
            } else if let Some(name) = line.strip_prefix("inlined_table_name=") {
                tables.insert(generated_inline_table_ids(name).ok()??.0);
            }
            current.extend_from_slice(line.as_bytes());
            current.push(b'\n');
        }
        Some(Self {
            payload: current,
            table: tables.pop_first().filter(|_| tables.is_empty()),
        })
    }
}

impl CatalogState {
    /// What a request can see, and its payload without the latest snapshot.
    fn resolve_scope(&self, visibility: Visibility, payload: &[u8]) -> (Scope, Vec<u8>) {
        let current = (visibility != Visibility::Catalog)
            .then(|| CurrentPayload::parse(payload, &self.latest))
            .flatten();
        match (visibility, current) {
            (Visibility::Schema, Some(current)) => {
                (Scope::Schema(self.schema.clone()), current.payload)
            }
            (
                Visibility::Table,
                Some(CurrentPayload {
                    payload: current,
                    table: Some(table),
                }),
            ) => {
                watch_table(self.namespace, self.catalog, table);
                match self.tables.get(&table) {
                    Some(version) => (Scope::Table(table, version.clone()), current),
                    None => (Scope::Catalog(self.latest.order), payload.to_vec()),
                }
            }
            _ => (Scope::Catalog(self.latest.order), payload.to_vec()),
        }
    }
}

impl ResultSlot {
    pub(crate) fn find(request: &RuntimeRequestRef<'_>) -> Option<Self> {
        let visibility = visibility_of(request.operation)?;
        if !crate::store::runtime_read_context_enabled() {
            return None;
        }
        let context = request.read_context_id?;
        let PinnedState {
            state,
            read_version,
        } = lock(&PINNED).get(&(request.catalog_id, context))?.clone();
        let (scope, payload) = state.resolve_scope(visibility, request.payload);
        Some(Self {
            key: Arc::new(ResultKey {
                namespace: state.namespace,
                catalog: state.catalog,
                maintenance: state.maintenance.clone(),
                scope,
                operation: request.operation.to_owned(),
                payload,
            }),
            context,
            read_version,
        })
    }

    pub(crate) fn load(&self) -> Option<Arc<Vec<u8>>> {
        let result = lock(&RESULTS).get(&self.key)?;
        crate::runtime_metrics::record_runtime_measurement(
            "cache.read_result.hit",
            1,
            result.len() as u64,
        );
        Some(result)
    }

    /// Keeps `result`, unless the request read the catalog at a later version.
    pub(crate) fn store(self, result: &Arc<Vec<u8>>) {
        let namespace = self.key.namespace.with_read_context(Some(self.context));
        let is_pinned_version = crate::runtime_read_versions::request_version(namespace)
            .is_none_or(|version| version == self.read_version);
        if !is_pinned_version || result.len() > MAX_CACHED_RESULT_BYTES {
            return;
        }
        let bytes = ENTRY_OVERHEAD_BYTES + self.key.payload.len() + result.len();
        lock(&RESULTS).insert_weighted(self.key, Arc::clone(result), bytes);
    }
}

#[cfg(test)]
#[path = "read_result_cache_tests.rs"]
mod read_result_cache_tests;
