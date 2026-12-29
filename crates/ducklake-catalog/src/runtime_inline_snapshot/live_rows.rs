//! The live rows of inline tables. A process keeps the rows that it folded
//! last, so that the next read fetches only what later commits changed.

use std::{
    collections::BTreeMap,
    sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError},
};

use super::{
    accumulator::InlineCurrentAccumulator,
    capture::{CapturedInlineRows, capture_bounds_for_bytes, rows_weight},
    history::{InlineHistoryRequest, load_flush_frontiers},
};
use crate::{
    CatalogCacheNamespace, CatalogId, CatalogOrderId, CatalogOrderKind, CatalogResult,
    FdbOrderedCatalogKv, OrderedCatalogKv, RangeItem, SchemaId, TableId,
    file_history::{FileHistory, decode_reclaimed, reclaimed_history_key},
    inline_data::decode_inline_next_row_id,
    keys::inline_next_row_id_key,
    kv::CatalogReadRange,
    lru_cache::LruCache,
};

const MAX_FOLDED_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct FoldKey {
    namespace: CatalogCacheNamespace,
    catalog: CatalogId,
    table: TableId,
    schema: SchemaId,
}

#[derive(Clone)]
struct Fold {
    /// Tells apart tables of catalogs that were created one after another in
    /// the same place.
    table_uuid: Arc<str>,
    snapshot: CatalogOrderId,
    rows: Arc<CapturedInlineRows>,
}

static FOLDS: LazyLock<Mutex<LruCache<FoldKey, Fold>>> =
    LazyLock::new(|| Mutex::new(LruCache::new(MAX_FOLDED_BYTES)));

fn lock_folds() -> MutexGuard<'static, LruCache<FoldKey, Fold>> {
    FOLDS.lock().unwrap_or_else(PoisonError::into_inner)
}

struct SchemaHistory {
    key: FoldKey,
    base: Option<Fold>,
    payloads: Vec<RangeItem>,
    deletions: Vec<RangeItem>,
    next_row_id: u64,
}

struct HistoryReads {
    /// The newest commit whose moved rows a cleanup removed.
    reclaimed: Option<CatalogOrderId>,
    schemas: Vec<SchemaHistory>,
}

impl HistoryReads {
    /// Whether rows were folded before a flush whose record is gone, so that
    /// nothing tells which of them it moved.
    fn has_reclaimed_base(&self) -> bool {
        self.schemas
            .iter()
            .filter_map(|schema| schema.base.as_ref())
            .any(|base| self.reclaimed.is_some_and(|order| order > base.snapshot))
    }
}

/// The inline tables of one table whose live rows a read needs.
pub(crate) struct InlineRowsRequest<'a> {
    pub(crate) catalog: CatalogId,
    pub(crate) table: TableId,
    pub(crate) table_uuid: &'a str,
    pub(crate) schemas: Vec<SchemaId>,
    pub(crate) snapshot: CatalogOrderId,
}

impl InlineRowsRequest<'_> {
    /// The rows that are live at the snapshot, by schema version.
    pub(crate) fn fetch(
        &self,
        kv: &FdbOrderedCatalogKv,
        max_bytes: usize,
    ) -> CatalogResult<BTreeMap<SchemaId, Arc<CapturedInlineRows>>> {
        let kv = kv.with_read_version()?;
        let frontiers = load_flush_frontiers(&kv, self.catalog, self.table, self.snapshot)?;
        let reads = self.read_history(&kv, &frontiers, true)?;
        let reads = if reads.has_reclaimed_base() {
            self.read_history(&kv, &frontiers, false)?
        } else {
            reads
        };
        FileHistory::load(&kv, self.catalog, self.snapshot)?
            .reject_reclaimed_order(self.table, reads.reclaimed)?;

        let mut remaining = max_bytes;
        let mut rows_by_schema = BTreeMap::new();
        for read in reads.schemas {
            let (max_rows, max_payload_bytes) = capture_bounds_for_bytes(remaining);
            let mut rows = InlineCurrentAccumulator::from_rows(
                read.base.as_ref().map(|base| base.rows.as_ref()),
                max_rows,
                max_payload_bytes,
            );
            if let Some(frontier) = frontiers.get(&read.key.schema) {
                rows.remove_flushed(*frontier);
            }
            self.history_of(read.key.schema)
                .fold(&read.payloads, &read.deletions, &mut rows)?;
            let mut rows = rows.finish();
            rows.next_row_id = rows.next_row_id.max(read.next_row_id);
            let rows = Arc::new(rows);
            let weight = rows_weight(&rows);
            remaining = remaining.saturating_sub(weight);
            self.remember(read.key, Arc::clone(&rows), weight);
            rows_by_schema.insert(read.key.schema, rows);
        }
        Ok(rows_by_schema)
    }

    /// What changed since the rows that this process already folded, or with
    /// `use_folds` unset everything since the last flush.
    fn read_history(
        &self,
        kv: &FdbOrderedCatalogKv,
        frontiers: &BTreeMap<SchemaId, CatalogOrderId>,
        use_folds: bool,
    ) -> CatalogResult<HistoryReads> {
        let namespace = kv.catalog_cache_namespace().without_read_context();
        let parts = self
            .schemas
            .iter()
            .map(|schema| {
                let key = FoldKey {
                    namespace,
                    catalog: self.catalog,
                    table: self.table,
                    schema: *schema,
                };
                (key, use_folds.then(|| self.find_base(&key)).flatten())
            })
            .collect::<Vec<_>>();
        let mut keys = vec![reclaimed_history_key(self.catalog, self.table)];
        let mut ranges = Vec::new();
        for (key, base) in &parts {
            keys.push(inline_next_row_id_key(self.catalog, self.table, key.schema));
            let start = base
                .as_ref()
                .map(|base| base.snapshot)
                .max(frontiers.get(&key.schema).copied());
            ranges.extend(self.history_of(key.schema).ranges_after(start));
        }
        let reads = kv.read_set(&keys, &ranges)?;
        let mut values = reads.values.into_iter();
        let reclaimed = decode_reclaimed(values.next().flatten().as_deref())?;
        let mut ranges = reads.ranges.into_iter();
        let range_pairs = std::iter::from_fn(|| ranges.next().zip(ranges.next()));
        let schemas = parts
            .into_iter()
            .zip(range_pairs)
            .zip(values)
            .map(|(((key, base), (payloads, deletions)), next_row_id)| {
                Ok(SchemaHistory {
                    key,
                    base,
                    payloads,
                    deletions,
                    next_row_id: decode_inline_next_row_id(next_row_id.as_deref())?,
                })
            })
            .collect::<CatalogResult<_>>()?;
        Ok(HistoryReads { reclaimed, schemas })
    }

    fn history_of(&self, schema: SchemaId) -> InlineHistoryRequest {
        InlineHistoryRequest {
            catalog: self.catalog,
            table: self.table,
            schema,
            snapshot: self.snapshot,
        }
    }

    fn find_base(&self, key: &FoldKey) -> Option<Fold> {
        lock_folds().get(key).filter(|fold| {
            fold.table_uuid.as_ref() == self.table_uuid && fold.snapshot <= self.snapshot
        })
    }

    /// Keeps the newest rows. Only versionstamps order the commits of all
    /// writers, and only a uuid identifies a table.
    fn remember(&self, key: FoldKey, rows: Arc<CapturedInlineRows>, weight: usize) {
        if self.table_uuid.is_empty() || self.snapshot.kind() != CatalogOrderKind::FdbVersionstamp {
            return;
        }
        let mut folds = lock_folds();
        if folds.get(&key).is_some_and(|fold| {
            fold.table_uuid.as_ref() == self.table_uuid && fold.snapshot >= self.snapshot
        }) {
            return;
        }
        folds.insert_weighted(
            key,
            Fold {
                table_uuid: self.table_uuid.into(),
                snapshot: self.snapshot,
                rows,
            },
            weight,
        );
    }
}

/// What the next read of a table's inline rows at `snapshot` fetches, as far
/// as this process already folded them.
pub(crate) fn expected_history_ranges(
    kv: &FdbOrderedCatalogKv,
    catalog: CatalogId,
    table: TableId,
    snapshot: CatalogOrderId,
) -> (Vec<Vec<u8>>, Vec<CatalogReadRange>) {
    let namespace = kv.catalog_cache_namespace().without_read_context();
    let folds = lock_folds();
    folds
        .iter()
        .filter(|(key, fold)| {
            key.namespace == namespace
                && key.catalog == catalog
                && key.table == table
                && fold.snapshot <= snapshot
        })
        .map(|(key, fold)| {
            let request = InlineHistoryRequest {
                catalog,
                table,
                schema: key.schema,
                snapshot,
            };
            (
                inline_next_row_id_key(catalog, table, key.schema),
                request.ranges_after(Some(fold.snapshot)),
            )
        })
        .fold(
            (Vec::new(), Vec::new()),
            |(mut keys, mut ranges), (key, history)| {
                keys.push(key);
                ranges.extend(history);
                (keys, ranges)
            },
        )
}
