use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    sync::{Mutex, OnceLock},
};

use crate::{
    AttachedDataFile, CatalogCacheNamespace, CatalogError, CatalogId, CatalogResult, DataFileId,
    DataFileRow, KvBatch, MutableCatalogKv, OrderedCatalogKv, PartitionKeyIndex, RangeDirection,
    RangeItem, TableId,
    data_file_store::{
        attach_current_delete_files, attach_delete_files_at, list_current_data_files,
        list_data_files_at,
    },
    ids::CatalogOrderId,
    keys::{data_file_key, file_partition_value_key, file_partition_value_prefix, prefix_end},
    lru_cache::LruCache,
    row_codec::{RowReader, RowWriter},
};

const FILE_PARTITION_VALUES_CACHE_CAPACITY: usize = 131_072;
const DENSE_PARTITION_VALUE_SCAN_MIN_FILES: usize = 2;
const DENSE_PARTITION_VALUE_SCAN_MAX_GAP_FACTOR: u64 = 8;

static FILE_PARTITION_VALUES_CACHE: OnceLock<
    Mutex<LruCache<FilePartitionValuesCacheKey, Vec<FilePartitionValueRow>>>,
> = OnceLock::new();

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilePartitionValueRow {
    pub data_file_id: DataFileId,
    pub table_id: TableId,
    pub partition_key_index: PartitionKeyIndex,
    pub partition_value: String,
}

impl FilePartitionValueRow {
    const VERSION: u8 = 2;

    #[must_use]
    pub fn new(
        data_file_id: DataFileId,
        table_id: TableId,
        partition_key_index: PartitionKeyIndex,
        partition_value: impl Into<String>,
    ) -> Self {
        Self {
            data_file_id,
            table_id,
            partition_key_index,
            partition_value: partition_value.into(),
        }
    }

    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = RowWriter::new(Self::VERSION, 24 + self.partition_value.len());
        out.number(self.data_file_id.0);
        out.number(self.table_id.0);
        out.number(u64::from(self.partition_key_index.0));
        out.finish_with_text(&self.partition_value)
    }

    pub fn decode(bytes: &[u8]) -> CatalogResult<Self> {
        let mut row = RowReader::new(bytes, Self::VERSION, "file partition value")?;
        Ok(Self {
            data_file_id: DataFileId(row.number("data file id")?),
            table_id: TableId(row.number("table id")?),
            partition_key_index: PartitionKeyIndex(
                u32::try_from(row.number("key index")?).map_err(|_| {
                    CatalogError::Decode("partition key index exceeds 32 bits".to_owned())
                })?,
            ),
            partition_value: row.finish_with_text("value")?.to_owned(),
        })
    }
}

pub fn register_file_partition_value(
    kv: &mut impl MutableCatalogKv,
    catalog: CatalogId,
    row: FilePartitionValueRow,
) -> CatalogResult<FilePartitionValueRow> {
    let Some(value) = kv.get(&data_file_key(catalog, row.data_file_id))? else {
        return Err(CatalogError::NotFound("data file"));
    };
    let data_file = DataFileRow::decode(&value)?;
    if data_file.table_id != row.table_id {
        return Err(CatalogError::InvalidMutation(format!(
            "partition table {} does not match data file table {}",
            row.table_id.0, data_file.table_id.0
        )));
    }

    let mut batch = KvBatch::new();
    stage_file_partition_value(&mut batch, catalog, &row);
    kv.commit(batch)?;
    remove_cached_file_partition_values(kv, catalog, row.data_file_id);
    Ok(row)
}

pub fn list_file_partition_values(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
) -> CatalogResult<Vec<FilePartitionValueRow>> {
    let mut rows = kv
        .scan_prefix(
            &crate::keys::family_prefix(catalog, crate::keys::KeyFamily::FilePartitionValue),
            RangeDirection::Forward,
            usize::MAX,
        )?
        .into_iter()
        .map(|item| FilePartitionValueRow::decode(&item.value))
        .collect::<CatalogResult<Vec<_>>>()?;
    rows.sort_by(compare_partition_values);
    Ok(rows)
}

pub(crate) fn list_file_partition_values_for_data_files(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    data_file_ids: &BTreeSet<DataFileId>,
) -> CatalogResult<Vec<FilePartitionValueRow>> {
    let mut rows = Vec::new();
    let mut missing = Vec::new();
    for data_file_id in data_file_ids {
        let key = file_partition_values_cache_key(kv, catalog, *data_file_id);
        if let Some(cached) = cached_file_partition_values(&key) {
            rows.extend(cached);
        } else {
            missing.push(key);
        }
    }
    rows.extend(load_missing_file_partition_values(kv, catalog, missing)?);
    rows.sort_by(compare_partition_values);
    Ok(rows)
}

fn load_missing_file_partition_values(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    mut missing: Vec<FilePartitionValuesCacheKey>,
) -> CatalogResult<Vec<FilePartitionValueRow>> {
    if missing.is_empty() {
        return Ok(Vec::new());
    }
    missing.sort();
    if dense_partition_value_scan_is_worthwhile(&missing) {
        return load_dense_file_partition_values_uncached(kv, catalog, missing);
    }

    let prefixes = missing
        .iter()
        .map(|key| file_partition_value_prefix(catalog, key.data_file_id))
        .collect::<Vec<_>>();
    let mut rows = Vec::new();
    for (key, items) in
        missing
            .into_iter()
            .zip(kv.scan_prefixes(&prefixes, RangeDirection::Forward, usize::MAX)?)
    {
        let file_rows = decode_file_partition_values(items, catalog, key.data_file_id)?;
        insert_file_partition_values(key, file_rows.clone());
        rows.extend(file_rows);
    }
    Ok(rows)
}

fn dense_partition_value_scan_is_worthwhile(keys: &[FilePartitionValuesCacheKey]) -> bool {
    if keys.len() < DENSE_PARTITION_VALUE_SCAN_MIN_FILES {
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
        (keys.len() as u64).saturating_mul(DENSE_PARTITION_VALUE_SCAN_MAX_GAP_FACTOR);
    span <= max_dense_span
}

fn load_dense_file_partition_values_uncached(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    missing: Vec<FilePartitionValuesCacheKey>,
) -> CatalogResult<Vec<FilePartitionValueRow>> {
    let (Some(first), Some(last)) = (missing.first(), missing.last()) else {
        return Ok(Vec::new());
    };
    let requested_ids = missing
        .iter()
        .map(|key| key.data_file_id)
        .collect::<BTreeSet<_>>();
    let start = file_partition_value_prefix(catalog, first.data_file_id);
    let end = prefix_end(&file_partition_value_prefix(catalog, last.data_file_id));
    let mut rows_by_file = requested_ids
        .iter()
        .copied()
        .map(|data_file_id| (data_file_id, Vec::new()))
        .collect::<BTreeMap<_, _>>();
    for item in kv.scan_range(&start, &end, RangeDirection::Forward, usize::MAX)? {
        let row = FilePartitionValueRow::decode(&item.value)?;
        if requested_ids.contains(&row.data_file_id) {
            rows_by_file.entry(row.data_file_id).or_default().push(row);
        }
    }

    let mut rows = Vec::new();
    for key in missing {
        let mut file_rows = rows_by_file.remove(&key.data_file_id).unwrap_or_default();
        file_rows.sort_by(compare_partition_values);
        insert_file_partition_values(key, file_rows.clone());
        rows.extend(file_rows);
    }
    Ok(rows)
}

fn decode_file_partition_values(
    items: Vec<RangeItem>,
    catalog: CatalogId,
    data_file_id: DataFileId,
) -> CatalogResult<Vec<FilePartitionValueRow>> {
    let mut rows = Vec::new();
    for item in items {
        let row = FilePartitionValueRow::decode(&item.value)?;
        if row.data_file_id != data_file_id {
            return Err(CatalogError::Decode(format!(
                "file partition value prefix for catalog {} data file {} decoded data file {}",
                catalog.0, data_file_id.0, row.data_file_id.0
            )));
        }
        rows.push(row);
    }
    rows.sort_by(compare_partition_values);
    Ok(rows)
}

pub(crate) fn remove_cached_file_partition_values(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    data_file_id: DataFileId,
) {
    let Some(cache) = FILE_PARTITION_VALUES_CACHE.get() else {
        return;
    };
    let Ok(mut cache) = cache.lock() else {
        return;
    };
    cache.remove(&file_partition_values_cache_key(kv, catalog, data_file_id));
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct FilePartitionValuesCacheKey {
    namespace: CatalogCacheNamespace,
    catalog: CatalogId,
    data_file_id: DataFileId,
}

fn file_partition_values_cache_key(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    data_file_id: DataFileId,
) -> FilePartitionValuesCacheKey {
    FilePartitionValuesCacheKey {
        namespace: kv.catalog_cache_namespace(),
        catalog,
        data_file_id,
    }
}

fn cached_file_partition_values(
    key: &FilePartitionValuesCacheKey,
) -> Option<Vec<FilePartitionValueRow>> {
    let Ok(mut cache) = file_partition_values_cache().lock() else {
        return None;
    };
    cache.get(key)
}

fn insert_file_partition_values(
    key: FilePartitionValuesCacheKey,
    rows: Vec<FilePartitionValueRow>,
) {
    let Ok(mut cache) = file_partition_values_cache().lock() else {
        return;
    };
    cache.insert(key, rows);
}

fn file_partition_values_cache()
-> &'static Mutex<LruCache<FilePartitionValuesCacheKey, Vec<FilePartitionValueRow>>> {
    FILE_PARTITION_VALUES_CACHE
        .get_or_init(|| Mutex::new(LruCache::new(FILE_PARTITION_VALUES_CACHE_CAPACITY)))
}

pub fn list_current_data_files_by_partition_value(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    partition_key_index: PartitionKeyIndex,
    partition_value: &str,
) -> CatalogResult<Vec<DataFileRow>> {
    let files = list_current_data_files(kv, catalog, table_id)?;
    let filter =
        PartitionScanFilter::load(kv, catalog, &files, partition_key_index, partition_value)?;
    Ok(files
        .into_iter()
        .filter(|file| filter.matched.contains(&file.data_file_id))
        .collect())
}

pub fn list_current_data_files_by_partition_value_with_deletes(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    partition_key_index: PartitionKeyIndex,
    partition_value: &str,
) -> CatalogResult<Vec<AttachedDataFile>> {
    let rows = list_current_data_files_by_partition_value(
        kv,
        catalog,
        table_id,
        partition_key_index,
        partition_value,
    )?;
    attach_current_delete_files(kv, catalog, rows)
}

pub(crate) fn list_current_data_files_for_partition_scan(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    partition_key_index: PartitionKeyIndex,
    partition_value: &str,
) -> CatalogResult<Vec<DataFileRow>> {
    let files = list_current_data_files(kv, catalog, table_id)?;
    let filter =
        PartitionScanFilter::load(kv, catalog, &files, partition_key_index, partition_value)?;
    Ok(files
        .into_iter()
        .filter(|file| filter.includes(file.data_file_id))
        .collect())
}

pub fn list_current_data_files_for_partition_scan_with_deletes(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    partition_key_index: PartitionKeyIndex,
    partition_value: &str,
) -> CatalogResult<Vec<AttachedDataFile>> {
    let rows = list_current_data_files_for_partition_scan(
        kv,
        catalog,
        table_id,
        partition_key_index,
        partition_value,
    )?;
    attach_current_delete_files(kv, catalog, rows)
}

pub fn list_data_files_for_partition_scan_at_with_deletes(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    partition_key_index: PartitionKeyIndex,
    partition_value: &str,
    snapshot_order: CatalogOrderId,
) -> CatalogResult<Vec<AttachedDataFile>> {
    let mut rows = list_data_files_at(kv, catalog, table_id, snapshot_order)?;
    let filter =
        PartitionScanFilter::load(kv, catalog, &rows, partition_key_index, partition_value)?;
    rows.retain(|data_file| filter.includes(data_file.data_file_id));
    attach_delete_files_at(kv, catalog, rows, snapshot_order)
}

pub(crate) fn delete_partition_values_for_data_file(
    kv: &impl OrderedCatalogKv,
    batch: &mut KvBatch,
    catalog: CatalogId,
    data_file_id: DataFileId,
) -> CatalogResult<()> {
    for item in kv.scan_prefix(
        &file_partition_value_prefix(catalog, data_file_id),
        RangeDirection::Forward,
        usize::MAX,
    )? {
        batch.delete(item.key);
    }
    remove_cached_file_partition_values(kv, catalog, data_file_id);
    Ok(())
}

pub(crate) fn stage_file_partition_value(
    batch: &mut KvBatch,
    catalog: CatalogId,
    row: &FilePartitionValueRow,
) {
    batch.put(
        file_partition_value_key(catalog, row.data_file_id, row.partition_key_index),
        row.encode(),
    );
}

pub(crate) struct PartitionScanFilter {
    matched: HashSet<DataFileId>,
    partitioned: HashSet<DataFileId>,
}

impl PartitionScanFilter {
    pub(crate) fn load(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        files: &[DataFileRow],
        partition_key_index: PartitionKeyIndex,
        partition_value: &str,
    ) -> CatalogResult<Self> {
        let data_file_ids = files.iter().map(|file| file.data_file_id).collect();
        let mut filter = Self {
            matched: HashSet::new(),
            partitioned: HashSet::new(),
        };
        for row in list_file_partition_values_for_data_files(kv, catalog, &data_file_ids)? {
            if row.partition_key_index != partition_key_index {
                continue;
            }
            filter.partitioned.insert(row.data_file_id);
            if row.partition_value == partition_value {
                filter.matched.insert(row.data_file_id);
            }
        }
        Ok(filter)
    }

    pub(crate) fn includes(&self, data_file_id: DataFileId) -> bool {
        self.matched.contains(&data_file_id) || !self.partitioned.contains(&data_file_id)
    }
}

#[cfg(test)]
#[path = "file_partitions_tests.rs"]
mod file_partitions_tests;

fn compare_partition_values(
    a: &FilePartitionValueRow,
    b: &FilePartitionValueRow,
) -> std::cmp::Ordering {
    (
        a.table_id,
        a.data_file_id,
        a.partition_key_index,
        a.partition_value.as_str(),
    )
        .cmp(&(
            b.table_id,
            b.data_file_id,
            b.partition_key_index,
            b.partition_value.as_str(),
        ))
}
