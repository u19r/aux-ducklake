use std::collections::{BTreeMap, BTreeSet};
#[cfg(any(feature = "foundationdb", not(test)))]
#[cfg(feature = "foundationdb")]
use std::sync::Arc;

#[cfg(feature = "foundationdb")]
use futures::executor::block_on;

#[cfg(any(feature = "foundationdb", not(test)))]
#[cfg(feature = "foundationdb")]
use crate::file_history::FileHistory;
#[cfg(test)]
use crate::list_data_files_with_deletes_at;
#[cfg(feature = "foundationdb")]
use crate::load_table_at;
#[cfg(feature = "foundationdb")]
use crate::runtime_inline_snapshot::capture::capture_inline_current_rows_at_read_version;
#[cfg(feature = "foundationdb")]
use crate::runtime_protocol::RuntimePayload;
use crate::{
    AttachedDataFile, CatalogCacheNamespace, CatalogId, CatalogOrderId, CatalogResult, DataFileId,
    OrderedCatalogKv, SnapshotRow, TableId,
    inline_data::list_inline_file_deletions_for_data_files_at,
    keys::snapshot_key,
    runtime_metrics::RuntimeMetricStage,
    schema_version_state::{resolve_schema_version_reads, schema_version_read_ranges},
};
#[cfg(feature = "runtime-metrics")]
use crate::{
    runtime_metrics::{RuntimeMetricStatus, record_runtime_request_elapsed},
    runtime_protocol::RuntimeCatalogBackend,
};

#[derive(Clone, Copy)]
pub(crate) struct ListDataFilesAtPayload {
    pub(crate) snapshot_id: u64,
    pub(crate) table_id: TableId,
}

#[cfg(test)]
pub(crate) fn data_files_at_payload(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    payload: ListDataFilesAtPayload,
) -> CatalogResult<Vec<u8>> {
    let request = FileListingRequestContext::for_current_catalog(kv, catalog)?;
    let snapshot = request.resolve_snapshot(kv, catalog, payload.snapshot_id)?;
    let files = list_data_files_with_deletes_at(kv, catalog, payload.table_id, snapshot.order)?;
    let mut out = String::new();
    push_files_payload(&mut out, kv, catalog, snapshot.order, &files)?;
    Ok(out.into_bytes())
}

#[cfg(feature = "foundationdb")]
pub(crate) fn foundationdb_data_files_at_payload(
    kv: &crate::FdbOrderedCatalogKv,
    catalog: CatalogId,
    payload: ListDataFilesAtPayload,
) -> CatalogResult<RuntimePayload> {
    let started = RuntimeMetricStage::start();
    let read_kv = runtime_read_snapshot_kv(kv)?;
    let request = FileListingRequestContext::for_current_catalog(&read_kv, catalog)?;
    let snapshot = request.resolve_snapshot(&read_kv, catalog, payload.snapshot_id)?;
    record_list_data_files_at_stage("Snapshot", started);
    let read_kv = read_ahead_of_file_listing(
        &read_kv,
        catalog,
        payload.table_id,
        snapshot.order,
        request
            .latest
            .as_ref()
            .is_some_and(|latest| latest.order == snapshot.order),
    )?;
    let files = foundationdb_attached_data_files_at_order(
        &read_kv,
        catalog,
        payload.table_id,
        snapshot.order,
    )?;
    let started = RuntimeMetricStage::start();
    let mut out = String::new();
    push_files_payload(&mut out, &read_kv, catalog, snapshot.order, &files)?;
    record_list_data_files_at_stage("Render", started);
    Ok(out.into_bytes().into())
}

/// Fetches what the listing of a table's files reads, and the inline rows that
/// a read of the latest snapshot captures.
#[cfg(feature = "foundationdb")]
fn read_ahead_of_file_listing(
    kv: &crate::FdbOrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    snapshot_order: CatalogOrderId,
    is_latest: bool,
) -> CatalogResult<crate::FdbOrderedCatalogKv> {
    let mut keys = vec![
        crate::keys::latest_snapshot_row_key(catalog),
        crate::file_history::reclaimed_history_key(catalog, table_id),
        crate::file_history::removed_rows_key(catalog, table_id),
    ];
    let mut prefixes = vec![
        crate::object_keys::table_object_prefix(catalog, table_id),
        crate::keys::current_data_file_prefix(catalog, table_id),
        crate::change_keys::table_delete_file_change_prefix(catalog, table_id),
        crate::keys::inline_file_deletion_table_prefix(catalog, table_id),
    ];
    let mut ranges = Vec::new();
    if is_latest {
        prefixes.push(
            crate::runtime_inline_snapshot::history::inline_flush_watermark_table_prefix(
                catalog, table_id,
            ),
        );
        let (inline_keys, inline_ranges) =
            crate::runtime_inline_snapshot::live_rows::expected_history_ranges(
                kv,
                catalog,
                table_id,
                snapshot_order,
            );
        keys.extend(inline_keys);
        ranges = inline_ranges;
    } else {
        prefixes.push(crate::keys::data_file_begin_prefix(catalog, table_id));
    }
    ranges.extend(
        prefixes
            .iter()
            .map(|prefix| crate::kv::CatalogReadRange::of_prefix(prefix)),
    );
    kv.with_read_ahead(keys, ranges)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn foundationdb_attached_data_files_at_order(
    kv: &crate::FdbOrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    snapshot_order: CatalogOrderId,
) -> CatalogResult<Arc<Vec<AttachedDataFile>>> {
    let read_kv = runtime_read_snapshot_kv(kv)?;
    if let Some(table) = load_table_at(&read_kv, catalog, table_id, snapshot_order)? {
        capture_inline_current_rows_at_read_version(&read_kv, catalog, &table, snapshot_order)?;
    }
    foundationdb_attached_data_files_at_order_inner(&read_kv, catalog, table_id, snapshot_order)
}

#[cfg(feature = "foundationdb")]
fn foundationdb_attached_data_files_at_order_inner(
    kv: &crate::FdbOrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    snapshot_order: CatalogOrderId,
) -> CatalogResult<Arc<Vec<AttachedDataFile>>> {
    let started = RuntimeMetricStage::start();
    let files = foundationdb_visible_data_files_at(kv, catalog, table_id, snapshot_order)?;
    record_list_data_files_at_stage("ScanAndDedupe", started);
    let started = RuntimeMetricStage::start();
    let files =
        foundationdb_attached_visible_data_files_at(kv, catalog, table_id, snapshot_order, files)?;
    record_list_data_files_at_stage("AttachDeletes", started);
    Ok(files)
}

#[cfg(feature = "foundationdb")]
pub(crate) fn runtime_read_snapshot_kv(
    kv: &crate::FdbOrderedCatalogKv,
) -> CatalogResult<crate::FdbOrderedCatalogKv> {
    if crate::store::active_runtime_read_context_id().is_some() {
        return kv.with_read_version();
    }
    Ok(kv.clone())
}

#[cfg(all(feature = "foundationdb", feature = "runtime-metrics"))]
fn record_list_data_files_at_stage(stage: &str, started: RuntimeMetricStage) {
    record_runtime_request_elapsed(
        RuntimeCatalogBackend::FoundationDb,
        &format!("ListDataFilesAtStage{stage}"),
        RuntimeMetricStatus::Ok,
        started.elapsed_micros(),
    );
}

#[cfg(all(feature = "foundationdb", not(feature = "runtime-metrics")))]
#[inline]
fn record_list_data_files_at_stage(_stage: &str, _started: RuntimeMetricStage) {}

#[cfg(feature = "foundationdb")]
fn foundationdb_visible_data_files_at(
    kv: &crate::FdbOrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    snapshot_order: CatalogOrderId,
) -> CatalogResult<Arc<Vec<crate::DataFileRow>>> {
    let history = FileHistory::load(kv, catalog, snapshot_order)?;
    // Without later commits, the current files are the visible ones.
    let is_latest = kv.read_ahead.is_some()
        && crate::store::latest_snapshot_uncached(kv, catalog)
            .row?
            .is_some_and(|latest| latest.order == snapshot_order);
    let mut rows = if is_latest {
        block_on(kv.list_current_data_files_async(catalog, table_id))?
    } else {
        block_on(kv.list_data_files_begun_by_async(catalog, table_id, snapshot_order))?
    };
    history.reject_reclaimed(kv, catalog, table_id, &rows)?;
    rows.retain(|row| history.is_visible_at(row, snapshot_order));

    Ok(Arc::new(rows))
}

#[cfg(feature = "foundationdb")]
fn foundationdb_attached_visible_data_files_at(
    kv: &crate::FdbOrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    snapshot_order: CatalogOrderId,
    data_files: Arc<Vec<crate::DataFileRow>>,
) -> CatalogResult<Arc<Vec<AttachedDataFile>>> {
    let attached = block_on(kv.attach_delete_files_at_async(
        catalog,
        Arc::unwrap_or_clone(data_files),
        snapshot_order,
    ))?;
    crate::file_history::reject_removed_rows(kv, catalog, table_id, snapshot_order)?;

    Ok(Arc::new(attached))
}

struct FileListingRequestContext {
    latest: Option<SnapshotRow>,
}

impl FileListingRequestContext {
    fn for_current_catalog(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<Self> {
        Ok(Self {
            latest: crate::latest_snapshot(kv, catalog)?,
        })
    }

    /// An open transaction may still read a snapshot that expired.
    fn resolve_snapshot(
        &self,
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        snapshot_id: u64,
    ) -> CatalogResult<SnapshotRow> {
        if let Some(latest) = &self.latest
            && snapshot_id >= latest.sequence.0
        {
            return Ok(latest.clone());
        }
        crate::snapshot_by_raw_sequence(kv, catalog, crate::RawSnapshotSequence(snapshot_id))?
            .ok_or_else(|| {
                crate::CatalogError::Decode(format!("snapshot {snapshot_id} does not exist"))
            })
    }
}

fn push_files_payload(
    out: &mut String,
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    snapshot_order: CatalogOrderId,
    files: &[AttachedDataFile],
) -> CatalogResult<()> {
    let started = RuntimeMetricStage::start();
    if files.is_empty() {
        out.push_str("file_count=0\n");
        record_list_data_files_at_render_stage("InlineFileDeletions", started);
        record_list_data_files_at_render_stage("FormatRows", started);
        return Ok(());
    }
    let inline_file_deletions =
        list_inline_file_deletions_for_visible_files(kv, catalog, snapshot_order, files)?;
    record_list_data_files_at_render_stage("InlineFileDeletions", started);
    let started = RuntimeMetricStage::start();
    let public_snapshot_orders = file_payload_public_snapshot_orders(snapshot_order, files);
    let render_context = FilePayloadRenderContext::fetch(kv, catalog, &public_snapshot_orders)?;
    record_list_data_files_at_render_stage("Context", started);
    let started = RuntimeMetricStage::start();
    out.push_str(&format!("file_count={}\n", files.len()));
    for attached in files {
        let file = &attached.data_file;
        let inline_row_ids = inline_file_deletions
            .get(&file.data_file_id)
            .map(|rows| {
                rows.iter()
                    .map(u64::to_string)
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .unwrap_or_default();
        let delete_file_id = attached
            .delete_file
            .as_ref()
            .map_or(String::new(), |delete_file| {
                delete_file.delete_file_id.0.to_string()
            });
        let delete_path = attached
            .delete_file
            .as_ref()
            .map_or("", |delete_file| delete_file.path.as_str());
        let delete_count = attached
            .delete_file
            .as_ref()
            .map_or(String::new(), |delete_file| {
                delete_file.record_count.to_string()
            });
        let delete_file_size = attached
            .delete_file
            .as_ref()
            .map_or(String::new(), |delete_file| {
                delete_file.file_size_bytes.to_string()
            });
        let delete_begin_snapshot =
            attached
                .delete_file
                .as_ref()
                .map_or(Ok(String::new()), |delete_file| {
                    render_context
                        .public_snapshot_id_for_order(delete_file.validity.begin_order)
                        .map(|sequence| sequence.to_string())
                })?;
        let delete_max_partial_snapshot = attached
            .delete_file
            .as_ref()
            .and_then(|delete_file| delete_file.max_partial_order)
            .map(|order| {
                render_context
                    .public_snapshot_id_for_order(order)
                    .map(|sequence| sequence.to_string())
            })
            .transpose()?
            .unwrap_or_default();
        let begin_snapshot = render_context
            .public_snapshot_id_for_order(file.validity.begin_order)?
            .to_string();
        let max_partial_snapshot = file
            .max_partial_order
            .map(|order| {
                render_context
                    .public_snapshot_id_for_order(order)
                    .map(|sequence| sequence.to_string())
            })
            .transpose()?
            .unwrap_or_default();
        let snapshot_filter_max = file
            .max_partial_order
            .filter(|max_partial_order| *max_partial_order > snapshot_order)
            .map(|_| {
                render_context
                    .public_snapshot_id_for_order(snapshot_order)
                    .map(|sequence| sequence.to_string())
            })
            .transpose()?
            .unwrap_or_default();
        let footer_size = file
            .footer_size
            .map(|value| value.to_string())
            .unwrap_or_default();
        let schema_version = render_context.schema_version_for_order(file_schema_order(file))?;
        let row_id_start = if file.row_id_start_known {
            file.row_id_start.to_string()
        } else {
            Default::default()
        };
        out.push_str(&format!(
            "file\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
            file.data_file_id.0,
            file.table_id.0,
            file.path,
            file.record_count,
            file.file_size_bytes,
            row_id_start,
            file.mapping_id.map_or(String::new(), |id| id.to_string()),
            delete_file_id,
            delete_path,
            delete_count,
            delete_file_size,
            delete_begin_snapshot,
            inline_row_ids,
            begin_snapshot,
            max_partial_snapshot,
            footer_size,
            schema_version,
            delete_max_partial_snapshot,
            snapshot_filter_max,
            file.encryption_key,
            attached
                .delete_file
                .as_ref()
                .map_or("", |delete_file| delete_file.encryption_key.as_str()),
            file.partition_id
                .map_or(String::new(), |id| id.to_string()),
            attached
                .delete_file
                .as_ref()
                .map_or(String::new(), |delete_file| delete_file.footer_size.to_string()),
            attached
                .delete_file
                .as_ref()
                .map_or("", |delete_file| delete_file.format.as_str()),
        ));
    }
    record_list_data_files_at_render_stage("FormatRows", started);
    Ok(())
}

fn list_inline_file_deletions_for_visible_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    snapshot_order: CatalogOrderId,
    files: &[AttachedDataFile],
) -> CatalogResult<BTreeMap<DataFileId, BTreeSet<u64>>> {
    let mut files_by_table = BTreeMap::<TableId, BTreeSet<DataFileId>>::new();
    for attached in files {
        files_by_table
            .entry(attached.data_file.table_id)
            .or_default()
            .insert(attached.data_file.data_file_id);
    }
    let mut inline_file_deletions = BTreeMap::new();
    for (table_id, data_file_ids) in files_by_table {
        inline_file_deletions.extend(list_inline_file_deletions_for_data_files_at(
            kv,
            catalog,
            table_id,
            snapshot_order,
            &data_file_ids,
        )?);
    }
    Ok(inline_file_deletions)
}

fn file_payload_public_snapshot_orders(
    snapshot_order: CatalogOrderId,
    files: &[AttachedDataFile],
) -> BTreeSet<CatalogOrderId> {
    let mut orders = BTreeSet::new();
    orders.insert(snapshot_order);
    for attached in files {
        let file = &attached.data_file;
        orders.insert(file.validity.begin_order);
        if let Some(order) = file.max_partial_order {
            orders.insert(order);
        }
        if let Some(delete_file) = &attached.delete_file {
            orders.insert(delete_file.validity.begin_order);
            if let Some(order) = delete_file.max_partial_order {
                orders.insert(order);
            }
        }
    }
    orders
}

#[cfg(feature = "runtime-metrics")]
fn record_list_data_files_at_render_stage(stage: &str, started: RuntimeMetricStage) {
    record_runtime_request_elapsed(
        RuntimeCatalogBackend::FoundationDb,
        &format!("ListDataFilesAtRenderStage{stage}"),
        RuntimeMetricStatus::Ok,
        started.elapsed_micros(),
    );
}

#[cfg(not(feature = "runtime-metrics"))]
#[inline]
fn record_list_data_files_at_render_stage(_stage: &str, _started: RuntimeMetricStage) {}

/// The snapshot id and schema version of commits, which never change.
type SnapshotIdentities = BTreeMap<CatalogOrderId, (u64, u64)>;

type SnapshotKey = (CatalogCacheNamespace, CatalogId, CatalogOrderId);

struct SnapshotIdentityCache(std::sync::Mutex<crate::lru_cache::LruCache<SnapshotKey, (u64, u64)>>);

static SNAPSHOT_IDENTITIES: std::sync::LazyLock<SnapshotIdentityCache> =
    std::sync::LazyLock::new(|| {
        SnapshotIdentityCache(std::sync::Mutex::new(crate::lru_cache::LruCache::new(
            MAX_CACHED_SNAPSHOT_IDENTITIES,
        )))
    });
const MAX_CACHED_SNAPSHOT_IDENTITIES: usize = 64 * 1024;

impl SnapshotIdentityCache {
    fn find(
        &self,
        namespace: CatalogCacheNamespace,
        catalog: CatalogId,
        orders: &BTreeSet<CatalogOrderId>,
    ) -> SnapshotIdentities {
        let mut cache = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        orders
            .iter()
            .filter_map(|order| Some((*order, cache.get(&(namespace, catalog, *order))?)))
            .collect()
    }

    /// Only versionstamps are unique for all time.
    fn remember(
        &self,
        namespace: CatalogCacheNamespace,
        catalog: CatalogId,
        identities: &SnapshotIdentities,
    ) {
        let mut cache = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (order, ids) in identities {
            if order.kind() == crate::CatalogOrderKind::FdbVersionstamp {
                cache.insert((namespace, catalog, *order), *ids);
            }
        }
    }
}

struct FilePayloadRenderContext {
    public_snapshot_by_order: BTreeMap<CatalogOrderId, u64>,
    schema_version_by_order: BTreeMap<CatalogOrderId, u64>,
}

impl FilePayloadRenderContext {
    fn fetch(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        public_snapshot_orders: &BTreeSet<CatalogOrderId>,
    ) -> CatalogResult<Self> {
        let stage =
            crate::runtime_trace::RuntimeSpan::enter("method.file_payload.ReadDependencies");
        let namespace = kv.catalog_cache_namespace().without_read_context();
        let mut known = SNAPSHOT_IDENTITIES.find(namespace, catalog, public_snapshot_orders);
        let missing = public_snapshot_orders
            .iter()
            .filter(|order| !known.contains_key(order))
            .copied()
            .collect::<BTreeSet<_>>();
        if !missing.is_empty() {
            let keys = missing
                .iter()
                .map(|order| snapshot_key(catalog, *order))
                .collect::<Vec<_>>();
            let ranges = schema_version_read_ranges(catalog, &missing);
            let reads = kv.read_set(&keys, &ranges)?;
            let snapshot_ids = resolve_public_snapshot_values(catalog, &missing, reads.values)?;
            let schema_versions = resolve_schema_version_reads(catalog, &missing, reads.ranges)?;
            let fetched = missing
                .iter()
                .map(|order| (*order, (snapshot_ids[order], schema_versions[order])))
                .collect::<BTreeMap<_, _>>();
            SNAPSHOT_IDENTITIES.remember(namespace, catalog, &fetched);
            known.extend(fetched);
        }
        let public_snapshot_by_order = known.iter().map(|(order, ids)| (*order, ids.0)).collect();
        let schema_version_by_order = known
            .into_iter()
            .map(|(order, ids)| (order, ids.1))
            .collect();
        stage.finish(true);
        Ok(Self {
            public_snapshot_by_order,
            schema_version_by_order,
        })
    }

    fn public_snapshot_id_for_order(&self, order: CatalogOrderId) -> CatalogResult<u64> {
        self.public_snapshot_by_order
            .get(&order)
            .copied()
            .ok_or_else(|| {
                crate::CatalogError::Decode(format!("snapshot order {order} does not exist"))
            })
    }

    fn schema_version_for_order(&self, order: CatalogOrderId) -> CatalogResult<u64> {
        self.schema_version_by_order
            .get(&order)
            .copied()
            .ok_or_else(|| {
                crate::CatalogError::Decode(format!("snapshot order {order} does not exist"))
            })
    }
}

fn resolve_public_snapshot_values(
    catalog: CatalogId,
    orders: &BTreeSet<CatalogOrderId>,
    values: Vec<Option<Vec<u8>>>,
) -> CatalogResult<BTreeMap<CatalogOrderId, u64>> {
    if values.len() != orders.len() {
        return Err(crate::CatalogError::Backend(
            "file snapshot read set has wrong key count".to_owned(),
        ));
    }
    let mut sequences = BTreeMap::new();
    for (order, value) in orders.iter().zip(values) {
        let value = value.as_deref().ok_or_else(|| {
            crate::CatalogError::Decode(format!("snapshot order {order} does not exist"))
        })?;
        let snapshot =
            crate::store::decode_snapshot_item(catalog, &snapshot_key(catalog, *order), value)?;
        sequences.insert(*order, snapshot.sequence.0);
    }
    Ok(sequences)
}

fn file_schema_order(file: &crate::DataFileRow) -> CatalogOrderId {
    file.max_partial_order.unwrap_or(file.validity.begin_order)
}

#[cfg(test)]
#[path = "runtime_file_listing_tests.rs"]
mod runtime_file_listing_tests;
