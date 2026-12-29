use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, OnceLock},
};

#[cfg(feature = "runtime-metrics")]
use crate::runtime_metrics::{record_runtime_measurement, record_runtime_method_elapsed};
use crate::{
    CatalogCacheNamespace, CatalogError, CatalogId, CatalogOrderId, CatalogResult, ColumnId,
    DataFileId, DataFileRow, KvBatch, MutableCatalogKv, OrderedCatalogKv, RangeDirection, TableId,
    immutable_file_metadata::immutable_data_file_metadata_batch,
    keys::{
        KeyFamily, family_prefix, file_column_stats_data_file_prefix, file_column_stats_key,
        prefix_end, table_file_stats_version_key,
    },
    lru_cache::LruCache,
    retyped_file_bounds::restate_retyped_file_bounds,
    row_codec::{RowReader, RowWriter},
    runtime_metrics::RuntimeMetricStage,
};

const FILE_COLUMN_STATS_ROW_CACHE_CAPACITY: usize = 131_072;
const DENSE_FILE_COLUMN_STATS_SCAN_MIN_FILES: usize = 2;
const DENSE_FILE_COLUMN_STATS_SCAN_MAX_GAP_FACTOR: u64 = 8;
const FULL_FILE_STATS_LOAD_MIN_COLUMNS: usize = 8;
const FULL_FILE_STATS_LOAD_MIN_FILES: usize = 64;

static FILE_COLUMN_STATS_ROW_CACHE: OnceLock<
    Mutex<LruCache<FileColumnStatsCacheKey, FileColumnStatsRow>>,
> = OnceLock::new();
static FILE_COLUMN_STATS_FILE_CACHE: OnceLock<
    Mutex<LruCache<FileColumnStatsFileCacheKey, Arc<Vec<FileColumnStatsRow>>>>,
> = OnceLock::new();

#[cfg(feature = "runtime-metrics")]
fn record_runtime_method_stage(operation: &str, started: RuntimeMetricStage) {
    record_runtime_method_elapsed(operation, started.elapsed_micros());
}

#[cfg(not(feature = "runtime-metrics"))]
#[inline]
fn record_runtime_method_stage(_operation: &str, _started: RuntimeMetricStage) {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileColumnStatsRow {
    pub data_file_id: DataFileId,
    pub table_id: TableId,
    pub column_id: ColumnId,
    /// Values that are not NULL. Without it, a zero `null_count` is unknown.
    pub value_count: Option<u64>,
    pub null_count: u64,
    /// Bounds of the values that are not NaN.
    pub min_value: Option<String>,
    pub max_value: Option<String>,
    pub extra_stats: Option<String>,
    pub contains_nan: Option<bool>,
    pub exact_bounds: ExactBounds,
}

/// Which bounds are values of the file rather than limits around them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExactBounds {
    pub min: bool,
    pub max: bool,
}

impl FileColumnStatsRow {
    const VERSION: u8 = 5;

    #[must_use]
    pub fn new(
        data_file_id: DataFileId,
        table_id: TableId,
        column_id: ColumnId,
        null_count: u64,
        min_value: Option<String>,
        max_value: Option<String>,
    ) -> Self {
        Self {
            data_file_id,
            table_id,
            column_id,
            value_count: None,
            null_count,
            min_value,
            max_value,
            extra_stats: None,
            contains_nan: None,
            exact_bounds: ExactBounds::default(),
        }
    }

    #[must_use]
    pub fn with_value_count(mut self, value_count: Option<u64>) -> Self {
        self.value_count = value_count;
        self
    }

    #[must_use]
    pub fn with_extra_stats(mut self, extra_stats: Option<String>) -> Self {
        self.extra_stats = extra_stats;
        self
    }

    #[must_use]
    pub fn with_contains_nan(mut self, contains_nan: Option<bool>) -> Self {
        self.contains_nan = contains_nan;
        self
    }

    #[must_use]
    pub fn with_exact_bounds(mut self, exact_bounds: ExactBounds) -> Self {
        self.exact_bounds = exact_bounds;
        self
    }

    /// The number of NULLs, unless the writer did not count them.
    #[must_use]
    pub fn known_null_count(&self) -> Option<u64> {
        known_null_count(self.value_count, self.null_count)
    }

    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let values = [&self.min_value, &self.max_value, &self.extra_stats];
        let text_len = values
            .iter()
            .filter_map(|value| value.as_ref())
            .map(|value| 5 + value.len())
            .sum::<usize>();
        let mut out = RowWriter::new(Self::VERSION, 32 + text_len);
        out.flags([encode_flags(self)]);
        out.number(self.data_file_id.0);
        out.number(self.table_id.0);
        out.number(self.column_id.0);
        if let Some(value_count) = self.value_count {
            out.number(value_count);
        }
        out.number(self.null_count);
        for value in values.into_iter().flatten() {
            out.text(value);
        }
        out.finish()
    }

    pub fn decode(bytes: &[u8]) -> CatalogResult<Self> {
        FileColumnStatsRef::decode(bytes).map(Into::into)
    }
}

pub(crate) struct FileColumnStatsRef<'a> {
    pub data_file_id: DataFileId,
    pub table_id: TableId,
    pub column_id: ColumnId,
    pub value_count: Option<u64>,
    pub null_count: u64,
    pub min_value: Option<&'a str>,
    pub max_value: Option<&'a str>,
    pub extra_stats: Option<&'a str>,
    pub contains_nan: Option<bool>,
    pub exact_bounds: ExactBounds,
}

pub(crate) fn known_null_count(value_count: Option<u64>, null_count: u64) -> Option<u64> {
    (value_count.is_some() || null_count > 0).then_some(null_count)
}

const HAS_CONTAINS_NAN: u8 = 1;
const CONTAINS_NAN: u8 = 1 << 1;
const EXACT_MIN: u8 = 1 << 2;
const EXACT_MAX: u8 = 1 << 3;
const HAS_VALUE_COUNT: u8 = 1 << 4;
const HAS_MIN: u8 = 1 << 5;
const HAS_MAX: u8 = 1 << 6;
const HAS_EXTRA_STATS: u8 = 1 << 7;

fn encode_flags(row: &FileColumnStatsRow) -> u8 {
    [
        (row.contains_nan.is_some(), HAS_CONTAINS_NAN),
        (row.contains_nan == Some(true), CONTAINS_NAN),
        (row.exact_bounds.min, EXACT_MIN),
        (row.exact_bounds.max, EXACT_MAX),
        (row.value_count.is_some(), HAS_VALUE_COUNT),
        (row.min_value.is_some(), HAS_MIN),
        (row.max_value.is_some(), HAS_MAX),
        (row.extra_stats.is_some(), HAS_EXTRA_STATS),
    ]
    .into_iter()
    .filter(|(is_set, _)| *is_set)
    .fold(0, |flags, (_, flag)| flags | flag)
}

impl<'a> FileColumnStatsRef<'a> {
    pub(crate) fn decode(bytes: &'a [u8]) -> CatalogResult<Self> {
        let mut row = RowReader::new(bytes, FileColumnStatsRow::VERSION, "file column stats")?;
        let [flags] = row.flags()?;
        let has = |flag: u8| flags & flag != 0;
        let stats = Self {
            data_file_id: DataFileId(row.number("data file id")?),
            table_id: TableId(row.number("table id")?),
            column_id: ColumnId(row.number("column id")?),
            value_count: has(HAS_VALUE_COUNT)
                .then(|| row.number("value count"))
                .transpose()?,
            null_count: row.number("null count")?,
            min_value: has(HAS_MIN).then(|| row.text("min value")).transpose()?,
            max_value: has(HAS_MAX).then(|| row.text("max value")).transpose()?,
            extra_stats: has(HAS_EXTRA_STATS)
                .then(|| row.text("extra stats"))
                .transpose()?,
            contains_nan: has(HAS_CONTAINS_NAN).then(|| has(CONTAINS_NAN)),
            exact_bounds: ExactBounds {
                min: has(EXACT_MIN),
                max: has(EXACT_MAX),
            },
        };
        row.finish()?;
        Ok(stats)
    }
}

impl From<FileColumnStatsRef<'_>> for FileColumnStatsRow {
    fn from(row: FileColumnStatsRef<'_>) -> Self {
        Self {
            data_file_id: row.data_file_id,
            table_id: row.table_id,
            column_id: row.column_id,
            value_count: row.value_count,
            null_count: row.null_count,
            min_value: row.min_value.map(str::to_owned),
            max_value: row.max_value.map(str::to_owned),
            extra_stats: row.extra_stats.map(str::to_owned),
            contains_nan: row.contains_nan,
            exact_bounds: row.exact_bounds,
        }
    }
}

impl<'a> From<&'a FileColumnStatsRow> for FileColumnStatsRef<'a> {
    fn from(row: &'a FileColumnStatsRow) -> Self {
        Self {
            data_file_id: row.data_file_id,
            table_id: row.table_id,
            column_id: row.column_id,
            value_count: row.value_count,
            null_count: row.null_count,
            min_value: row.min_value.as_deref(),
            max_value: row.max_value.as_deref(),
            extra_stats: row.extra_stats.as_deref(),
            contains_nan: row.contains_nan,
            exact_bounds: row.exact_bounds,
        }
    }
}

pub fn register_file_column_stats(
    kv: &mut impl MutableCatalogKv,
    catalog: CatalogId,
    row: FileColumnStatsRow,
) -> CatalogResult<FileColumnStatsRow> {
    register_file_column_stats_batch(kv, catalog, vec![row])?
        .pop()
        .ok_or_else(|| CatalogError::Decode("file column stats batch returned no rows".to_owned()))
}

pub fn register_file_column_stats_batch(
    kv: &mut impl MutableCatalogKv,
    catalog: CatalogId,
    rows: Vec<FileColumnStatsRow>,
) -> CatalogResult<Vec<FileColumnStatsRow>> {
    if rows.is_empty() {
        return Ok(rows);
    }
    let mut batch = KvBatch::new();
    let version = kv.generated_order_id()?;
    let table_ids = stats_data_file_table_ids(kv, catalog, &rows)?;
    for row in &rows {
        validate_file_column_stats_row(&table_ids, row)?;
        stage_file_column_stats(&mut batch, catalog, row);
    }
    stage_table_file_stats_versions_for_rows(&mut batch, catalog, &rows, version);
    kv.commit(batch)?;
    remove_cached_file_column_stats_rows(kv, catalog, &rows);
    Ok(rows)
}

fn stats_data_file_table_ids(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    rows: &[FileColumnStatsRow],
) -> CatalogResult<BTreeMap<DataFileId, TableId>> {
    immutable_data_file_metadata_batch(kv, catalog, rows.iter().map(|row| row.data_file_id)).map(
        |metadata| {
            metadata
                .into_iter()
                .map(|(data_file_id, metadata)| (data_file_id, metadata.table_id))
                .collect()
        },
    )
}

fn validate_file_column_stats_row(
    table_ids: &BTreeMap<DataFileId, TableId>,
    row: &FileColumnStatsRow,
) -> CatalogResult<()> {
    let Some(table_id) = table_ids.get(&row.data_file_id) else {
        return Err(crate::CatalogError::NotFound("data file"));
    };
    if *table_id != row.table_id {
        return Err(crate::CatalogError::InvalidMutation(format!(
            "stats table {} does not match data file table {}",
            row.table_id.0, table_id.0
        )));
    }
    Ok(())
}

pub(crate) fn stage_file_column_stats(
    batch: &mut KvBatch,
    catalog: CatalogId,
    row: &FileColumnStatsRow,
) {
    batch.put(
        file_column_stats_key(catalog, row.data_file_id, row.column_id),
        row.encode(),
    );
}

pub(crate) fn stage_table_file_stats_versions_for_rows(
    batch: &mut KvBatch,
    catalog: CatalogId,
    rows: &[FileColumnStatsRow],
    version: CatalogOrderId,
) {
    if rows.is_empty() {
        return;
    }
    let mut table_ids = BTreeSet::new();
    for row in rows {
        table_ids.insert(row.table_id);
    }
    for table_id in table_ids {
        stage_table_file_stats_version(batch, catalog, table_id, version);
    }
}

pub(crate) fn stage_table_file_stats_version(
    batch: &mut KvBatch,
    catalog: CatalogId,
    table_id: TableId,
    version: CatalogOrderId,
) {
    batch.put(
        table_file_stats_version_key(catalog, table_id),
        version.as_bytes().to_vec(),
    );
}

pub fn list_file_column_stats_for_table_column(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    column_id: ColumnId,
) -> CatalogResult<Vec<FileColumnStatsRow>> {
    let mut rows = list_file_column_stats(kv, catalog)?;
    rows.retain(|row| row.table_id == table_id && row.column_id == column_id);
    Ok(rows)
}

pub fn list_file_column_stats(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<FileColumnStatsRow>> {
    let started = RuntimeMetricStage::start();
    let mut rows = kv
        .scan_prefix(
            &family_prefix(catalog, KeyFamily::FileColumnStats),
            RangeDirection::Forward,
            usize::MAX,
        )?
        .into_iter()
        .map(|item| FileColumnStatsRow::decode(&item.value))
        .collect::<CatalogResult<Vec<_>>>()?;
    rows.sort_by_key(|row| (row.table_id.0, row.data_file_id.0, row.column_id.0));
    record_runtime_method_stage("method.file_stats.list_file_column_stats", started);
    Ok(rows)
}

pub(crate) fn list_file_column_stats_for_data_file_ids(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    data_file_ids: &[DataFileId],
) -> CatalogResult<Vec<FileColumnStatsRow>> {
    let started = RuntimeMetricStage::start();
    let mut rows = Vec::new();
    let mut missing = Vec::new();
    let mut requested = BTreeSet::new();
    for data_file_id in data_file_ids {
        if !requested.insert(*data_file_id) {
            continue;
        }
        let key = file_column_stats_file_cache_key(kv, catalog, *data_file_id);
        if let Some(cached) = cached_file_column_stats_for_data_file(&key) {
            rows.extend(cached.iter().cloned());
        } else {
            missing.push(key);
        }
    }
    rows.extend(load_missing_file_column_stats_for_data_file_ids(
        kv, catalog, missing,
    )?);
    restate_retyped_file_bounds(kv, catalog, &mut rows)?;
    rows.sort_by_key(|row| (row.table_id.0, row.data_file_id.0, row.column_id.0));
    record_runtime_method_stage(
        "method.file_stats.list_file_column_stats_for_data_file_ids",
        started,
    );
    Ok(rows)
}

pub(crate) fn list_file_column_stats_for_data_file_columns(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    files: &[DataFileId],
    columns: &BTreeSet<ColumnId>,
) -> CatalogResult<Vec<FileColumnStatsRow>> {
    if columns.is_empty() {
        return list_file_column_stats_for_data_file_ids(kv, catalog, files);
    }
    let keys = files
        .iter()
        .flat_map(|file| {
            columns
                .iter()
                .map(move |column| file_column_stats_cache_key(kv, catalog, *file, *column))
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let (mut rows, missing) = cached_file_column_stats_rows(keys);
    rows.extend(load_missing_file_column_stats_for_data_file_columns(
        kv, catalog, missing,
    )?);
    restate_retyped_file_bounds(kv, catalog, &mut rows)?;
    rows.sort_by_key(|row| (row.table_id.0, row.data_file_id.0, row.column_id.0));
    Ok(rows)
}

fn load_missing_file_column_stats_for_data_file_ids(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    mut missing: Vec<FileColumnStatsFileCacheKey>,
) -> CatalogResult<Vec<FileColumnStatsRow>> {
    if missing.is_empty() {
        return Ok(Vec::new());
    }
    missing.sort();
    if dense_file_column_stats_scan_is_worthwhile(&missing) {
        return load_dense_file_column_stats_uncached(kv, catalog, missing);
    }

    let prefixes = missing
        .iter()
        .map(|key| file_column_stats_data_file_prefix(catalog, key.data_file_id))
        .collect::<Vec<_>>();
    let scans = kv.scan_prefixes(&prefixes, RangeDirection::Forward, usize::MAX)?;
    let mut rows = Vec::new();
    for (key, items) in missing.into_iter().zip(scans) {
        let mut file_rows = Vec::with_capacity(items.len());
        for item in items {
            let row = FileColumnStatsRow::decode(&item.value)?;
            validate_file_column_stats_data_file_row(catalog, key.data_file_id, &row)?;
            file_rows.push(row);
        }
        file_rows.sort_by_key(|row| (row.table_id.0, row.data_file_id.0, row.column_id.0));
        insert_file_column_stats_rows(kv, catalog, &file_rows);
        insert_file_column_stats_for_data_file(key, file_rows.clone());
        rows.extend(file_rows);
    }
    Ok(rows)
}

fn dense_file_column_stats_scan_is_worthwhile(keys: &[FileColumnStatsFileCacheKey]) -> bool {
    if keys.len() < DENSE_FILE_COLUMN_STATS_SCAN_MIN_FILES {
        return false;
    }
    let Some(first) = keys.first() else {
        return false;
    };
    let Some(last) = keys.last() else {
        return false;
    };
    let span = last
        .data_file_id
        .0
        .saturating_sub(first.data_file_id.0)
        .saturating_add(1);
    let max_dense_span =
        (keys.len() as u64).saturating_mul(DENSE_FILE_COLUMN_STATS_SCAN_MAX_GAP_FACTOR);
    span <= max_dense_span
}

fn load_dense_file_column_stats_uncached(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    missing: Vec<FileColumnStatsFileCacheKey>,
) -> CatalogResult<Vec<FileColumnStatsRow>> {
    let (Some(first), Some(last)) = (missing.first(), missing.last()) else {
        return Ok(Vec::new());
    };
    let requested_ids = missing
        .iter()
        .map(|key| key.data_file_id)
        .collect::<BTreeSet<_>>();
    let start = file_column_stats_data_file_prefix(catalog, first.data_file_id);
    let end = prefix_end(&file_column_stats_data_file_prefix(
        catalog,
        last.data_file_id,
    ));
    let mut rows_by_file = requested_ids
        .iter()
        .copied()
        .map(|data_file_id| (data_file_id, Vec::new()))
        .collect::<BTreeMap<_, _>>();
    for item in kv.scan_range(&start, &end, RangeDirection::Forward, usize::MAX)? {
        let key_data_file_id = file_column_stats_data_file_id_from_key(catalog, &item.key)?;
        if !requested_ids.contains(&key_data_file_id) {
            continue;
        }
        let row = FileColumnStatsRow::decode(&item.value)?;
        validate_file_column_stats_data_file_row(catalog, key_data_file_id, &row)?;
        rows_by_file.entry(key_data_file_id).or_default().push(row);
    }

    let mut rows = Vec::new();
    for key in missing {
        let mut file_rows = rows_by_file.remove(&key.data_file_id).unwrap_or_default();
        file_rows.sort_by_key(|row| (row.table_id.0, row.data_file_id.0, row.column_id.0));
        insert_file_column_stats_rows(kv, catalog, &file_rows);
        insert_file_column_stats_for_data_file(key, file_rows.clone());
        rows.extend(file_rows);
    }
    Ok(rows)
}

fn insert_file_column_stats_rows(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    rows: &[FileColumnStatsRow],
) {
    for row in rows {
        insert_file_column_stats(
            file_column_stats_cache_key_for_row(kv, catalog, row),
            row.clone(),
        );
    }
}

pub(crate) fn list_file_column_stats_for_data_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    files: &[DataFileRow],
    columns_by_table: &BTreeMap<TableId, Vec<ColumnId>>,
) -> CatalogResult<Vec<FileColumnStatsRow>> {
    let started = RuntimeMetricStage::start();
    let mut rows = Vec::new();
    let mut requested_keys = Vec::new();
    let mut requested = BTreeSet::new();
    #[cfg(feature = "runtime-metrics")]
    let mut touched_tables = BTreeSet::new();
    for file in files {
        let Some(columns) = columns_by_table.get(&file.table_id) else {
            continue;
        };
        #[cfg(feature = "runtime-metrics")]
        touched_tables.insert(file.table_id);
        for column_id in columns {
            let cache_key = file_column_stats_cache_key(kv, catalog, file.data_file_id, *column_id);
            if !requested.insert(cache_key.clone()) {
                continue;
            }
            requested_keys.push(cache_key);
        }
    }
    let (mut cached_rows, missing) = cached_file_column_stats_rows(requested_keys);
    rows.append(&mut cached_rows);
    #[cfg(feature = "runtime-metrics")]
    let missing_count = missing.len();
    rows.extend(load_missing_file_column_stats_for_data_file_columns(
        kv, catalog, missing,
    )?);
    #[cfg(feature = "runtime-metrics")]
    {
        record_runtime_measurement(
            "measure.file_stats.current_files",
            u64::try_from(files.len()).unwrap_or(u64::MAX),
            0,
        );
        record_runtime_measurement(
            "measure.file_stats.current_tables",
            u64::try_from(touched_tables.len()).unwrap_or(u64::MAX),
            0,
        );
        record_runtime_measurement(
            "measure.file_stats.requested_keys",
            u64::try_from(requested.len()).unwrap_or(u64::MAX),
            0,
        );
        record_runtime_measurement(
            "measure.file_stats.cache_misses",
            u64::try_from(missing_count).unwrap_or(u64::MAX),
            0,
        );
        record_runtime_measurement(
            "measure.file_stats.returned_rows",
            u64::try_from(rows.len()).unwrap_or(u64::MAX),
            0,
        );
    }
    restate_retyped_file_bounds(kv, catalog, &mut rows)?;
    rows.sort_by_key(|row| (row.table_id.0, row.data_file_id.0, row.column_id.0));
    record_runtime_method_stage(
        "method.file_stats.list_file_column_stats_for_data_files",
        started,
    );
    Ok(rows)
}

fn load_missing_file_column_stats_for_data_file_columns(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    missing: Vec<FileColumnStatsCacheKey>,
) -> CatalogResult<Vec<FileColumnStatsRow>> {
    if missing.is_empty() {
        return Ok(Vec::new());
    }
    if missing.len()
        < FULL_FILE_STATS_LOAD_MIN_FILES.saturating_mul(FULL_FILE_STATS_LOAD_MIN_COLUMNS)
    {
        return load_exact_missing_file_column_stats(kv, catalog, missing);
    }

    let mut rows = Vec::new();
    let mut missing_by_file =
        BTreeMap::<FileColumnStatsFileCacheKey, Vec<FileColumnStatsCacheKey>>::new();
    for key in missing {
        let file_key = file_column_stats_file_cache_key(kv, catalog, key.data_file_id);
        missing_by_file.entry(file_key).or_default().push(key);
    }

    let mut exact_missing = Vec::new();
    let mut full_file_missing = Vec::new();
    let mut requested_columns_by_file = BTreeMap::<DataFileId, BTreeSet<ColumnId>>::new();
    for (file_key, keys) in missing_by_file {
        let requested_columns = keys
            .iter()
            .map(|key| key.column_id)
            .collect::<BTreeSet<_>>();
        if let Some(cached_rows) = cached_file_column_stats_for_data_file(&file_key) {
            for row in cached_rows.iter() {
                if requested_columns.contains(&row.column_id) {
                    insert_file_column_stats(
                        file_column_stats_cache_key_for_row(kv, catalog, row),
                        row.clone(),
                    );
                    rows.push(row.clone());
                }
            }
        } else if requested_columns.len() >= FULL_FILE_STATS_LOAD_MIN_COLUMNS {
            requested_columns_by_file.insert(file_key.data_file_id, requested_columns);
            full_file_missing.push(file_key);
        } else {
            exact_missing.extend(keys);
        }
    }

    if full_file_missing.len() >= FULL_FILE_STATS_LOAD_MIN_FILES
        && dense_file_column_stats_scan_is_worthwhile(&full_file_missing)
    {
        for row in load_dense_file_column_stats_uncached(kv, catalog, full_file_missing)? {
            if requested_columns_by_file
                .get(&row.data_file_id)
                .is_some_and(|columns| columns.contains(&row.column_id))
            {
                rows.push(row);
            }
        }
    } else {
        for file_key in full_file_missing {
            let Some(columns) = requested_columns_by_file.remove(&file_key.data_file_id) else {
                continue;
            };
            exact_missing.extend(
                columns
                    .into_iter()
                    .map(|column_id| FileColumnStatsCacheKey {
                        namespace: file_key.namespace,
                        catalog: file_key.catalog,
                        data_file_id: file_key.data_file_id,
                        column_id,
                    }),
            );
        }
    }

    rows.extend(load_exact_missing_file_column_stats(
        kv,
        catalog,
        exact_missing,
    )?);
    Ok(rows)
}

fn load_exact_missing_file_column_stats(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    missing: Vec<FileColumnStatsCacheKey>,
) -> CatalogResult<Vec<FileColumnStatsRow>> {
    let missing_keys = missing
        .iter()
        .map(|key| file_column_stats_key(catalog, key.data_file_id, key.column_id))
        .collect::<Vec<_>>();
    let mut rows = Vec::new();
    for (cache_key, value) in missing.into_iter().zip(kv.batch_get(&missing_keys)?) {
        let Some(value) = value else {
            continue;
        };
        let row = FileColumnStatsRow::decode(&value)?;
        validate_file_column_stats_cache_row(&cache_key, &row)?;
        insert_file_column_stats(cache_key, row.clone());
        rows.push(row);
    }
    Ok(rows)
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct FileColumnStatsCacheKey {
    namespace: CatalogCacheNamespace,
    catalog: CatalogId,
    data_file_id: DataFileId,
    column_id: ColumnId,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct FileColumnStatsFileCacheKey {
    namespace: CatalogCacheNamespace,
    catalog: CatalogId,
    data_file_id: DataFileId,
}

fn file_column_stats_cache_key(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    data_file_id: DataFileId,
    column_id: ColumnId,
) -> FileColumnStatsCacheKey {
    FileColumnStatsCacheKey {
        namespace: kv.catalog_cache_namespace().without_read_context(),
        catalog,
        data_file_id,
        column_id,
    }
}

fn file_column_stats_cache_key_for_row(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    row: &FileColumnStatsRow,
) -> FileColumnStatsCacheKey {
    file_column_stats_cache_key(kv, catalog, row.data_file_id, row.column_id)
}

fn file_column_stats_file_cache_key(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    data_file_id: DataFileId,
) -> FileColumnStatsFileCacheKey {
    FileColumnStatsFileCacheKey {
        namespace: kv.catalog_cache_namespace().without_read_context(),
        catalog,
        data_file_id,
    }
}

fn cached_file_column_stats_rows(
    keys: Vec<FileColumnStatsCacheKey>,
) -> (Vec<FileColumnStatsRow>, Vec<FileColumnStatsCacheKey>) {
    if keys.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let Ok(mut cache) = file_column_stats_row_cache().lock() else {
        return (Vec::new(), keys);
    };
    let mut rows = Vec::new();
    let mut missing = Vec::new();
    for key in keys {
        if let Some(row) = cache.get(&key) {
            rows.push(row);
        } else {
            missing.push(key);
        }
    }
    (rows, missing)
}

fn insert_file_column_stats(key: FileColumnStatsCacheKey, row: FileColumnStatsRow) {
    let Ok(mut cache) = file_column_stats_row_cache().lock() else {
        return;
    };
    cache.insert(key, row);
}

fn cached_file_column_stats_for_data_file(
    key: &FileColumnStatsFileCacheKey,
) -> Option<Arc<Vec<FileColumnStatsRow>>> {
    let Ok(mut cache) = file_column_stats_file_cache().lock() else {
        return None;
    };
    cache.get(key)
}

fn insert_file_column_stats_for_data_file(
    key: FileColumnStatsFileCacheKey,
    rows: Vec<FileColumnStatsRow>,
) {
    let Ok(mut cache) = file_column_stats_file_cache().lock() else {
        return;
    };
    cache.insert(key, Arc::new(rows));
}

pub(crate) fn remove_cached_file_column_stats(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    data_file_id: DataFileId,
    column_id: ColumnId,
) {
    let key = file_column_stats_cache_key(kv, catalog, data_file_id, column_id);
    if let Some(cache) = FILE_COLUMN_STATS_ROW_CACHE.get()
        && let Ok(mut cache) = cache.lock()
    {
        cache.remove(&key);
    }
}

pub(crate) fn remove_cached_file_column_stats_rows(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    rows: &[FileColumnStatsRow],
) {
    let mut invalidated_files = BTreeSet::new();
    for row in rows {
        remove_cached_file_column_stats(kv, catalog, row.data_file_id, row.column_id);
        invalidated_files.insert(row.data_file_id);
    }
    for data_file_id in invalidated_files {
        remove_cached_file_column_stats_file_entry(kv, catalog, data_file_id);
    }
}

pub(crate) fn remove_cached_file_column_stats_for_data_file(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    data_file_id: DataFileId,
) {
    let namespace = kv.catalog_cache_namespace().without_read_context();
    if let Some(cache) = FILE_COLUMN_STATS_ROW_CACHE.get()
        && let Ok(mut cache) = cache.lock()
    {
        cache.retain(|key, _| {
            key.namespace != namespace || key.catalog != catalog || key.data_file_id != data_file_id
        });
    }
    remove_cached_file_column_stats_file_entry(kv, catalog, data_file_id);
}

fn remove_cached_file_column_stats_file_entry(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    data_file_id: DataFileId,
) {
    let Some(cache) = FILE_COLUMN_STATS_FILE_CACHE.get() else {
        return;
    };
    let Ok(mut cache) = cache.lock() else {
        return;
    };
    cache.remove(&file_column_stats_file_cache_key(kv, catalog, data_file_id));
}

fn file_column_stats_row_cache()
-> &'static Mutex<LruCache<FileColumnStatsCacheKey, FileColumnStatsRow>> {
    FILE_COLUMN_STATS_ROW_CACHE
        .get_or_init(|| Mutex::new(LruCache::new(FILE_COLUMN_STATS_ROW_CACHE_CAPACITY)))
}

fn file_column_stats_file_cache()
-> &'static Mutex<LruCache<FileColumnStatsFileCacheKey, Arc<Vec<FileColumnStatsRow>>>> {
    FILE_COLUMN_STATS_FILE_CACHE
        .get_or_init(|| Mutex::new(LruCache::new(FILE_COLUMN_STATS_ROW_CACHE_CAPACITY)))
}

fn validate_file_column_stats_cache_row(
    key: &FileColumnStatsCacheKey,
    row: &FileColumnStatsRow,
) -> CatalogResult<()> {
    if row.data_file_id != key.data_file_id || row.column_id != key.column_id {
        return Err(CatalogError::Decode(format!(
            "file column stats key ({}, {}) contained row ({}, {})",
            key.data_file_id.0, key.column_id.0, row.data_file_id.0, row.column_id.0
        )));
    }
    Ok(())
}

fn validate_file_column_stats_data_file_row(
    catalog: CatalogId,
    data_file_id: DataFileId,
    row: &FileColumnStatsRow,
) -> CatalogResult<()> {
    if row.data_file_id != data_file_id {
        return Err(CatalogError::Decode(format!(
            "file column stats prefix for catalog {} data file {} decoded data file {}",
            catalog.0, data_file_id.0, row.data_file_id.0
        )));
    }
    Ok(())
}

fn file_column_stats_data_file_id_from_key(
    catalog: CatalogId,
    key: &[u8],
) -> CatalogResult<DataFileId> {
    let prefix = family_prefix(catalog, KeyFamily::FileColumnStats);
    let Some(tail) = key.strip_prefix(prefix.as_slice()) else {
        return Err(CatalogError::InvalidKey(
            "file column stats key has wrong prefix".to_owned(),
        ));
    };
    let minimum_len = 8 + 1 + 8;
    if tail.len() != minimum_len || tail[8] != b'/' {
        return Err(CatalogError::InvalidKey(format!(
            "file column stats key tail must be {minimum_len} bytes with separator, got {}",
            tail.len()
        )));
    }
    let bytes: [u8; 8] = tail[..8].try_into().map_err(|_| {
        CatalogError::InvalidKey("file column stats data file id is truncated".to_owned())
    })?;
    Ok(DataFileId(u64::from_be_bytes(bytes)))
}

#[cfg(test)]
#[path = "file_stats_tests.rs"]
mod file_stats_tests;
