#[cfg(debug_assertions)]
use std::sync::{Barrier, Mutex, OnceLock};
use std::{
    collections::{BTreeMap, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    ops::Deref,
    sync::Arc,
};

use foundationdb::{
    Database,
    options::{MutationType, TransactionOption},
};

use crate::{
    CatalogCacheNamespace, CatalogError, CatalogResult, DataFileRow, MetadataSettingRow,
    SnapshotRow, ValidityWindow,
    conflict_watermarks::stage_fdb_conflict_watermarks_initialized,
    fdb_commit_unit::{FdbCommitOutcome, FdbCommitRequest},
    fdb_data_mutation_staging::{stage_data_file, stage_expired_data_file},
    fdb_runtime::{map_fdb_commit_error, map_fdb_error, shared_foundationdb_database},
    fdb_versionstamp::{
        append_versionstamp_offset, committed_order, incomplete_order, snapshot_key_order_offset,
        snapshot_timestamp_key_order_offset,
    },
    keys::{
        conflict_watermarks_initialized_key, data_file_key, snapshot_key, snapshot_timestamp_key,
    },
    kv::OrderedCatalogKv,
    metadata_settings::metadata_setting_key,
    runtime_metadata_ops::stored_table_stats::clear_table_stats,
    store::{latest_snapshot_uncached, stage_fdb_snapshot_indexes},
};

#[derive(Clone)]
pub struct FdbOrderedCatalogKv {
    db: Arc<Database>,
    key_prefix: Vec<u8>,
    read_version: Option<i64>,
    // The rows of an open commit unit. FoundationDB refuses to read back a key
    // that the same transaction wrote with a versionstamp.
    unit_rows: Option<Arc<std::sync::Mutex<UnitRows>>>,
    pub(crate) read_ahead: Option<Arc<crate::fdb_read_ahead::ReadAhead>>,
}

type RowsByKey = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

#[derive(Default)]
struct UnitRows {
    staged: RowsByKey,
    /// Rows that the unit read together before it needed them.
    known: RowsByKey,
}

impl FdbOrderedCatalogKv {
    // Reserve 2 MB below FoundationDB's 10,000,000-byte transaction limit for
    // conflict ranges and any conservative-estimate drift.
    pub(crate) const MAX_COMMIT_BYTES: usize = 8_000_000;

    pub fn open_default_with_prefix(key_prefix: impl Into<Vec<u8>>) -> CatalogResult<Self> {
        Self::open_with_prefix(None, key_prefix)
    }

    pub fn open_with_prefix(
        cluster_file: Option<&str>,
        key_prefix: impl Into<Vec<u8>>,
    ) -> CatalogResult<Self> {
        let db = shared_foundationdb_database(cluster_file)?;
        Ok(Self::from_shared_database_with_prefix(db, key_prefix))
    }

    pub fn from_database_with_prefix(db: Database, key_prefix: impl Into<Vec<u8>>) -> Self {
        Self::from_shared_database_with_prefix(Arc::new(db), key_prefix)
    }

    pub fn from_shared_database_with_prefix(
        db: Arc<Database>,
        key_prefix: impl Into<Vec<u8>>,
    ) -> Self {
        Self {
            db,
            key_prefix: key_prefix.into(),
            read_version: None,
            unit_rows: None,
            read_ahead: None,
        }
    }

    /// Reads at a version newer than any this process already observed, even
    /// inside a runtime read context.
    pub(crate) fn with_fresh_read_version(&self) -> CatalogResult<Self> {
        Ok(Self {
            db: Arc::clone(&self.db),
            key_prefix: self.key_prefix.clone(),
            read_version: Some(self.fetch_fresh_read_version()?),
            unit_rows: None,
            read_ahead: None,
        })
    }

    pub(crate) fn with_unit_rows(mut self) -> Self {
        self.unit_rows = Some(Arc::default());
        self
    }

    fn unit_rows(&self) -> Option<std::sync::MutexGuard<'_, UnitRows>> {
        self.unit_rows.as_ref().map(|rows| {
            rows.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        })
    }

    pub(crate) fn remember_staged_row(&self, key: Vec<u8>, value: Option<Vec<u8>>) {
        if let Some(mut rows) = self.unit_rows() {
            rows.staged.insert(key, value);
        }
    }

    pub(crate) fn has_staged_row(&self, key: &[u8]) -> bool {
        self.unit_rows()
            .is_some_and(|rows| rows.staged.contains_key(key))
    }

    /// Keeps rows that the unit's transaction read, so that no later step of
    /// the unit reads them again.
    pub(crate) fn remember_known_rows(
        &self,
        known: impl IntoIterator<Item = (Vec<u8>, Option<Vec<u8>>)>,
    ) {
        if let Some(mut rows) = self.unit_rows() {
            rows.known.extend(known);
        }
    }

    /// Forgets those rows once the unit staged changes to them.
    pub(crate) fn forget_known_rows(&self) {
        if let Some(mut rows) = self.unit_rows() {
            rows.known.clear();
        }
    }

    /// What the unit staged or this view already read of each key, if anything.
    fn find_unit_rows(&self, keys: &[Vec<u8>]) -> Option<Vec<Option<Option<Vec<u8>>>>> {
        let rows = self
            .unit_rows()
            .filter(|rows| !rows.staged.is_empty() || !rows.known.is_empty());
        let read_ahead = self.read_ahead.as_deref();
        if rows.is_none() && read_ahead.is_none() {
            return None;
        }
        // A staged row replaces what was read before.
        let find_row = |key: &Vec<u8>| {
            rows.as_ref()
                .and_then(|rows| rows.staged.get(key).or_else(|| rows.known.get(key)))
                .or_else(|| read_ahead?.find_row(key))
                .cloned()
        };
        Some(keys.iter().map(find_row).collect())
    }

    /// Reads `keys` with `fetch`, except those that the unit staged or knows.
    pub(crate) fn fetch_unknown_rows(
        &self,
        keys: &[Vec<u8>],
        fetch: impl FnOnce(&[Vec<u8>]) -> CatalogResult<Vec<Option<Vec<u8>>>>,
    ) -> CatalogResult<Vec<Option<Vec<u8>>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let Some(found) = self.find_unit_rows(keys) else {
            return fetch(keys);
        };
        let unknown = keys
            .iter()
            .zip(&found)
            .filter(|(_, found)| found.is_none())
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        let fetched = if unknown.is_empty() {
            Vec::new()
        } else {
            fetch(&unknown)?
        };
        let mut fetched = fetched.into_iter();
        found
            .into_iter()
            .map(|found| {
                found.or_else(|| fetched.next()).ok_or_else(|| {
                    CatalogError::Backend("catalog batch has wrong key count".to_owned())
                })
            })
            .collect()
    }

    /// Replaces the values of keys that the open commit unit has staged.
    pub(crate) fn overlay_staged_rows(&self, keys: &[Vec<u8>], values: &mut [Option<Vec<u8>>]) {
        let Some(rows) = self.unit_rows() else {
            return;
        };
        if rows.staged.is_empty() {
            return;
        }
        for (key, value) in keys.iter().zip(values) {
            if let Some(staged) = rows.staged.get(key) {
                value.clone_from(staged);
            }
        }
    }

    pub(crate) fn with_read_version(&self) -> CatalogResult<Self> {
        if self.read_version.is_some() {
            return Ok(self.clone());
        }
        let read_version = self.fetch_read_version()?;
        Ok(Self {
            db: Arc::clone(&self.db),
            key_prefix: self.key_prefix.clone(),
            read_version: Some(read_version),
            unit_rows: self.unit_rows.clone(),
            read_ahead: self.read_ahead.clone(),
        })
    }

    #[must_use]
    pub fn key_prefix(&self) -> &[u8] {
        &self.key_prefix
    }

    pub(crate) fn namespaced_key(&self, key: &[u8]) -> Vec<u8> {
        crate::fdb_key_codec::encode_key(&self.key_prefix, key)
    }

    pub(crate) fn namespaced_range_bound(&self, key: &[u8]) -> Vec<u8> {
        crate::fdb_key_codec::encode_range_bound(&self.key_prefix, key)
    }

    pub(crate) fn catalog_cache_namespace(&self) -> CatalogCacheNamespace {
        let mut hasher = DefaultHasher::new();
        self.key_prefix.hash(&mut hasher);
        CatalogCacheNamespace::foundationdb(Arc::as_ptr(&self.db) as usize, hasher.finish())
            .with_read_context(crate::store::active_runtime_read_context_id())
    }

    pub(crate) fn strip_namespace(&self, key: &[u8]) -> CatalogResult<Vec<u8>> {
        crate::fdb_key_codec::decode_key(&self.key_prefix, key)
    }

    pub(crate) fn create_transaction(&self) -> CatalogResult<foundationdb::Transaction> {
        let trx = self.create_unpinned_transaction()?;
        if let Some(version) = self.read_version {
            trx.set_read_version(version);
        } else if crate::store::active_runtime_read_context_id().is_some() {
            trx.set_read_version(self.fetch_read_version()?);
        }
        Ok(trx)
    }

    fn fetch_read_version(&self) -> CatalogResult<i64> {
        if crate::store::active_runtime_read_context_id().is_some() {
            return crate::runtime_read_versions::fetch_version(
                self.catalog_cache_namespace(),
                || self.fetch_fresh_read_version(),
            );
        }
        self.fetch_fresh_read_version()
    }

    fn fetch_fresh_read_version(&self) -> CatalogResult<i64> {
        let trx = self.create_unpinned_transaction()?;
        crate::fdb_runtime::wait_for_fdb("wait.fdb.get_read_version", trx.get_read_version())
            .map_err(map_fdb_error)
    }

    fn create_unpinned_transaction(&self) -> CatalogResult<foundationdb::Transaction> {
        let trx = self.db.create_trx().map_err(map_fdb_error)?;
        crate::runtime_metrics::record_runtime_measurement("fdb.transaction.created", 1, 0);
        trx.set_option(TransactionOption::Timeout(5_000))
            .map_err(map_fdb_error)?;
        Ok(trx)
    }

    pub(crate) fn reset_read_transaction_after_error(
        &self,
        transaction: foundationdb::Transaction,
        error: foundationdb::FdbError,
    ) -> CatalogResult<foundationdb::Transaction> {
        let transaction =
            crate::fdb_runtime::wait_for_fdb("wait.fdb.on_error", transaction.on_error(error))
                .map_err(map_fdb_error)?;
        self.apply_read_version(&transaction);
        Ok(transaction)
    }

    pub(super) fn apply_read_version(&self, transaction: &foundationdb::Transaction) {
        if let Some(read_version) = self.read_version.or_else(|| {
            crate::runtime_read_versions::request_version(self.catalog_cache_namespace())
        }) {
            transaction.set_read_version(read_version);
        }
    }

    pub fn initialize_empty_catalog_versionstamped(
        &self,
        catalog: crate::CatalogId,
    ) -> CatalogResult<SnapshotRow> {
        match self.initialize_empty_catalog_with_metadata_versionstamped(catalog, &[])? {
            SyncInitializeAttempt::Created(row) => Ok(row),
            SyncInitializeAttempt::AlreadyInitialized => {
                self.latest_snapshot_for_initialization(catalog)
            }
        }
    }

    fn initialize_empty_catalog_with_metadata_versionstamped(
        &self,
        catalog: crate::CatalogId,
        metadata: &[MetadataSettingRow],
    ) -> CatalogResult<SyncInitializeAttempt> {
        let placeholder = incomplete_order();
        let read_version = self.fetch_fresh_read_version()?;
        let trx = self.create_transaction()?;
        trx.set_read_version(read_version);
        if crate::fdb_runtime::wait_for_fdb(
            "wait.fdb.get",
            trx.get(
                &self.namespaced_key(&conflict_watermarks_initialized_key(catalog)),
                false,
            ),
        )
        .map_err(map_fdb_error)?
        .is_some()
        {
            return Ok(SyncInitializeAttempt::AlreadyInitialized);
        }
        let row = SnapshotRow::initial(placeholder);
        trx.atomic_op(
            &self.versionstamped_key(
                &snapshot_key(catalog, placeholder),
                snapshot_key_order_offset(catalog),
            )?,
            &row.encode(),
            MutationType::SetVersionstampedKey,
        );
        trx.atomic_op(
            &self.versionstamped_key(
                &snapshot_timestamp_key(catalog, row.created_at_micros, placeholder),
                snapshot_timestamp_key_order_offset(catalog, row.created_at_micros),
            )?,
            &row.encode(),
            MutationType::SetVersionstampedKey,
        );
        stage_fdb_snapshot_indexes(self, &trx, catalog, &row)?;
        stage_fdb_conflict_watermarks_initialized(self, &trx, catalog);
        for setting in metadata {
            trx.set(
                &self.namespaced_key(&metadata_setting_key(catalog, setting.scope, &setting.key)),
                setting.value.as_bytes(),
            );
        }
        let versionstamp = trx.get_versionstamp();
        wait_for_sync_initialize_commit_barrier(catalog);
        crate::fdb_runtime::record_transaction_usage(&trx);
        crate::fdb_runtime::wait_for_fdb("wait.fdb.commit", trx.commit())
            .map_err(map_fdb_commit_error)?;
        inject_sync_initialize_commit_unknown(catalog)?;
        let order = committed_order(
            crate::fdb_runtime::wait_for_fdb("wait.fdb.versionstamp", versionstamp)
                .map_err(map_fdb_error)?
                .deref(),
        )?;
        Ok(SyncInitializeAttempt::Created(
            SnapshotRow::with_created_at_micros(order, row.sequence, row.created_at_micros),
        ))
    }

    pub fn initialize_catalog_if_absent_versionstamped(
        &self,
        catalog: crate::CatalogId,
    ) -> CatalogResult<SnapshotRow> {
        self.initialize_catalog_if_absent_with_metadata_versionstamped(catalog, &[])
    }

    pub(crate) fn initialize_catalog_with_metadata_if_absent_versionstamped(
        &self,
        catalog: crate::CatalogId,
        metadata: &[MetadataSettingRow],
    ) -> CatalogResult<SnapshotRow> {
        self.initialize_catalog_if_absent_with_metadata_versionstamped(catalog, metadata)
    }

    fn initialize_catalog_if_absent_with_metadata_versionstamped(
        &self,
        catalog: crate::CatalogId,
        metadata: &[MetadataSettingRow],
    ) -> CatalogResult<SnapshotRow> {
        let mut last_retry_error = None;
        for _ in 0..=crate::fdb_async::MAX_FDB_READ_RETRIES {
            match self.try_initialize_catalog(catalog, metadata)? {
                SyncInitializeOutcome::Complete(row) => return Ok(row),
                SyncInitializeOutcome::Retry(error) => last_retry_error = Some(error),
            }
        }
        Err(last_retry_error.unwrap_or_else(|| {
            CatalogError::InvalidMutation(
                "foundationdb sync catalog initialization retry loop did not run".to_owned(),
            )
        }))
    }

    fn try_initialize_catalog(
        &self,
        catalog: crate::CatalogId,
        metadata: &[MetadataSettingRow],
    ) -> CatalogResult<SyncInitializeOutcome> {
        match latest_snapshot_uncached(self, catalog).row {
            Ok(Some(row)) => return Ok(SyncInitializeOutcome::Complete(row)),
            Ok(None) => {}
            Err(error) if crate::fdb_async::is_retryable_async_catalog_error(&error) => {
                return Ok(SyncInitializeOutcome::Retry(error));
            }
            Err(error) => return Err(error),
        }
        let attempt =
            match self.initialize_empty_catalog_with_metadata_versionstamped(catalog, metadata) {
                Ok(attempt) => attempt,
                Err(error) if crate::fdb_async::is_retryable_async_catalog_error(&error) => {
                    return Ok(SyncInitializeOutcome::Retry(error));
                }
                Err(error) => return Err(error),
            };
        match attempt {
            SyncInitializeAttempt::Created(row) => Ok(SyncInitializeOutcome::Complete(row)),
            SyncInitializeAttempt::AlreadyInitialized => self.load_initialized_catalog(catalog),
        }
    }

    fn load_initialized_catalog(
        &self,
        catalog: crate::CatalogId,
    ) -> CatalogResult<SyncInitializeOutcome> {
        match latest_snapshot_uncached(self, catalog).row {
            Ok(Some(row)) => Ok(SyncInitializeOutcome::Complete(row)),
            Ok(None) => Err(CatalogError::InvalidMutation(
                "foundationdb initialization marker exists without a snapshot".to_owned(),
            )),
            Err(error) if crate::fdb_async::is_retryable_async_catalog_error(&error) => {
                Ok(SyncInitializeOutcome::Retry(error))
            }
            Err(error) => Err(error),
        }
    }

    fn latest_snapshot_for_initialization(
        &self,
        catalog: crate::CatalogId,
    ) -> CatalogResult<SnapshotRow> {
        latest_snapshot_uncached(self, catalog).row?.ok_or_else(|| {
            CatalogError::InvalidMutation(
                "foundationdb initialization marker exists without a snapshot".to_owned(),
            )
        })
    }

    pub fn append_data_files_versionstamped(
        &self,
        catalog: crate::CatalogId,
        rows: Vec<DataFileRow>,
    ) -> CatalogResult<Vec<DataFileRow>> {
        if rows.is_empty() {
            return Ok(rows);
        }
        let outcome = self.commit_unit(&FdbCommitRequest::standalone(catalog, None), |unit| {
            let mut staged = rows.clone();
            for row in &mut staged {
                row.validity = ValidityWindow::new(unit.snapshot.order, None);
                stage_data_file(&unit.kv, &unit.trx, catalog, row)?;
                clear_table_stats(&unit.kv, &unit.trx, catalog, row.table_id)?;
            }
            unit.mark_changed();
            Ok(staged)
        })?;
        let FdbCommitOutcome::Committed { mut staged, order } = outcome else {
            return Ok(Vec::new());
        };
        for row in &mut staged {
            row.validity = ValidityWindow::new(order, None);
        }
        Ok(staged)
    }

    pub fn expire_data_file_versionstamped(
        &self,
        catalog: crate::CatalogId,
        data_file_id: crate::DataFileId,
    ) -> CatalogResult<DataFileRow> {
        let request = FdbCommitRequest::standalone(catalog, None);
        let outcome = self.commit_unit(&request, |unit| {
            let value = unit
                .kv
                .get(&data_file_key(catalog, data_file_id))?
                .ok_or(CatalogError::NotFound("data file"))?;
            let mut row = DataFileRow::decode(&value)?;
            if row.validity.end_order.is_some() {
                return Err(CatalogError::InvalidMutation(format!(
                    "data file {} is already expired",
                    data_file_id.0
                )));
            }
            row.validity.end_order = Some(unit.snapshot.order);
            stage_expired_data_file(&unit.kv, &unit.trx, catalog, &row)?;
            clear_table_stats(&unit.kv, &unit.trx, catalog, row.table_id)?;
            unit.mark_changed();
            Ok(row)
        })?;
        let FdbCommitOutcome::Committed {
            staged: mut row,
            order,
        } = outcome
        else {
            return Err(CatalogError::NotFound("expired data file"));
        };
        row.validity.end_order = Some(order);
        Ok(row)
    }

    pub(crate) fn versionstamped_key(
        &self,
        catalog_key: &[u8],
        order_offset: usize,
    ) -> CatalogResult<Vec<u8>> {
        let prefix = catalog_key.get(..order_offset).ok_or_else(|| {
            CatalogError::InvalidMutation("versionstamp offset exceeds its catalog key".to_owned())
        })?;
        let namespaced_offset = self.namespaced_key(prefix).len();
        let mut key = self.namespaced_key(catalog_key);
        append_versionstamp_offset(&mut key, namespaced_offset)?;
        Ok(key)
    }
}

enum SyncInitializeAttempt {
    Created(SnapshotRow),
    AlreadyInitialized,
}

enum SyncInitializeOutcome {
    Complete(SnapshotRow),
    Retry(CatalogError),
}

#[cfg(debug_assertions)]
fn inject_sync_initialize_commit_unknown(catalog: crate::CatalogId) -> CatalogResult<()> {
    let Ok(request) = std::env::var("AUX_DUCKLAKE_TEST_FDB_SYNC_INITIALIZE_UNKNOWN_ONCE") else {
        return Ok(());
    };
    let Some(requested_catalog) = request
        .strip_prefix("after:")
        .and_then(|value| value.parse::<u64>().ok())
    else {
        return Ok(());
    };
    if requested_catalog != catalog.0 {
        return Ok(());
    }
    let Ok(mut last_request) = LAST_SYNC_INITIALIZE_UNKNOWN_INJECTION.lock() else {
        return Ok(());
    };
    if last_request.as_ref() == Some(&request) {
        return Ok(());
    }
    *last_request = Some(request);
    Err(map_fdb_error(foundationdb::FdbError::from_code(1021)))
}

#[cfg(not(debug_assertions))]
const fn inject_sync_initialize_commit_unknown(_catalog: crate::CatalogId) -> CatalogResult<()> {
    Ok(())
}

#[cfg(debug_assertions)]
fn wait_for_sync_initialize_commit_barrier(catalog: crate::CatalogId) {
    let barrier_catalog = std::env::var("AUX_DUCKLAKE_TEST_FDB_SYNC_INITIALIZE_BARRIER")
        .ok()
        .and_then(|value| value.parse::<u64>().ok());
    if barrier_catalog == Some(catalog.0) {
        SYNC_INITIALIZE_COMMIT_BARRIER
            .get_or_init(|| Barrier::new(2))
            .wait();
    }
}

#[cfg(not(debug_assertions))]
const fn wait_for_sync_initialize_commit_barrier(_catalog: crate::CatalogId) {}

#[cfg(debug_assertions)]
static LAST_SYNC_INITIALIZE_UNKNOWN_INJECTION: Mutex<Option<String>> = Mutex::new(None);

#[cfg(debug_assertions)]
static SYNC_INITIALIZE_COMMIT_BARRIER: OnceLock<Barrier> = OnceLock::new();
