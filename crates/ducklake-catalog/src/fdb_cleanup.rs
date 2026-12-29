use std::{
    collections::BTreeSet,
    time::{Duration, Instant},
};

use foundationdb::options::TransactionOption;
use futures::TryStreamExt;

use crate::{
    CatalogError, CatalogId, CatalogResult, DataFileId, DataFileRow, DeleteFileCleanupRow,
    DeleteFileId, FdbOrderedCatalogKv, RangeDirection,
    fdb_async::{MAX_FDB_READ_RETRIES, is_retryable_fdb_read_error},
    fdb_data_mutation_staging::{stage_maintenance_version, stage_rows_removed},
    fdb_runtime::{TRANSACTION_TIMED_OUT, map_fdb_commit_error, map_fdb_error},
    file_history::{reclaimed_history_entry, removed_rows_key},
    file_partitions::remove_cached_file_partition_values,
    file_stats::remove_cached_file_column_stats_for_data_file,
    keys::{
        KeyFamily, current_data_file_key, data_file_begin_key, data_file_end_key, data_file_key,
        family_prefix, file_partition_value_prefix, inline_file_deletion_file_prefix, prefix_end,
        scheduled_data_file_cleanup_key,
    },
    kv::{CatalogReadRange, RangeItem},
    maintenance::{delete_file_metadata_keys, list_removable_files},
};

/// The files whose metadata one transaction removes. Each file takes about 3
/// kB.
const FILES_PER_TRANSACTION: usize = 500;

enum RemovedFile<'a> {
    Data(&'a DataFileRow),
    Delete(&'a DeleteFileCleanupRow),
}

impl FdbOrderedCatalogKv {
    pub fn remove_old_data_files_checked(
        &self,
        catalog: CatalogId,
        data_file_ids: &[DataFileId],
    ) -> CatalogResult<Vec<DataFileRow>> {
        self.remove_old_files_checked(catalog, data_file_ids, &[])
            .map(|(data_files, _)| data_files)
    }

    pub fn remove_old_delete_files_checked(
        &self,
        catalog: CatalogId,
        delete_file_ids: &[DeleteFileId],
    ) -> CatalogResult<Vec<DeleteFileCleanupRow>> {
        self.remove_old_files_checked(catalog, &[], delete_file_ids)
            .map(|(_, delete_files)| delete_files)
    }

    /// Removes the metadata of the requested files that nothing reads any more.
    pub(crate) fn remove_old_files_checked(
        &self,
        catalog: CatalogId,
        data_file_ids: &[DataFileId],
        delete_file_ids: &[DeleteFileId],
    ) -> CatalogResult<(Vec<DataFileRow>, Vec<DeleteFileCleanupRow>)> {
        let removable = list_removable_files(self, catalog)?;
        let requested = data_file_ids.iter().copied().collect::<BTreeSet<_>>();
        let data_files = removable
            .data_files
            .into_iter()
            .map(|removable| removable.file)
            .filter(|row| requested.contains(&row.data_file_id))
            .collect::<Vec<_>>();
        let requested = delete_file_ids.iter().copied().collect::<BTreeSet<_>>();
        let delete_files = removable
            .delete_files
            .into_iter()
            .map(|removable| removable.file)
            .filter(|row| requested.contains(&row.delete_file.delete_file_id))
            .collect::<Vec<_>>();
        // The delete files go first: without its data file, a delete file
        // still has the metadata that a repeated cleanup needs.
        let files = delete_files
            .iter()
            .map(RemovedFile::Delete)
            .chain(data_files.iter().map(RemovedFile::Data))
            .collect::<Vec<_>>();
        for files in files.chunks(FILES_PER_TRANSACTION) {
            self.commit_file_removal(catalog, files)?;
        }
        Ok((data_files, delete_files))
    }

    fn commit_file_removal(
        &self,
        catalog: CatalogId,
        files: &[RemovedFile<'_>],
    ) -> CatalogResult<()> {
        let data_files = files
            .iter()
            .filter_map(|file| match file {
                RemovedFile::Delete(row) => Some(row.delete_file.data_file_id),
                RemovedFile::Data(_) => None,
            })
            .collect::<BTreeSet<_>>();
        let read_ahead = if data_files.is_empty() {
            None
        } else {
            let (rows, timelines) = data_files
                .into_iter()
                .map(|id| {
                    let timeline = crate::keys::delete_file_timeline_prefix(catalog, id);
                    (
                        crate::keys::data_file_key(catalog, id),
                        CatalogReadRange::of_prefix(&timeline),
                    )
                })
                .unzip();
            Some(self.with_read_ahead(rows, timelines)?)
        };
        let reads = read_ahead.as_ref().unwrap_or(self);
        let trx = self.create_transaction()?;
        for file in files {
            match file {
                RemovedFile::Data(row) => self.stage_remove_data_file(&trx, catalog, row)?,
                RemovedFile::Delete(row) => {
                    if let Some(end_order) = row.delete_file.validity.end_order {
                        let key = removed_rows_key(catalog, row.table_id);
                        stage_rows_removed(self, &trx, catalog, row.table_id, &key, end_order)?;
                    }
                    for key in delete_file_metadata_keys(reads, catalog, row)? {
                        trx.clear(&self.namespaced_key(&key));
                    }
                }
            }
        }
        commit_removal(self, trx)?;
        for file in files {
            if let RemovedFile::Data(row) = file {
                let id = row.data_file_id;
                crate::immutable_file_metadata::remove_immutable_data_file_metadata(
                    self, catalog, id,
                );
                remove_cached_file_partition_values(self, catalog, id);
                remove_cached_file_column_stats_for_data_file(self, catalog, id);
            }
        }
        Ok(())
    }

    fn stage_remove_data_file(
        &self,
        trx: &foundationdb::Transaction,
        catalog: CatalogId,
        row: &DataFileRow,
    ) -> CatalogResult<()> {
        let id = row.data_file_id;
        if let Some((key, end_order)) = reclaimed_history_entry(catalog, row) {
            stage_rows_removed(self, trx, catalog, row.table_id, &key, end_order)?;
        }
        let mut keys = vec![
            data_file_key(catalog, id),
            data_file_begin_key(catalog, row.table_id, row.validity.begin_order, id),
            current_data_file_key(catalog, row.table_id, id),
            scheduled_data_file_cleanup_key(catalog, id),
        ];
        if let Some(end_order) = row.validity.end_order {
            keys.push(data_file_end_key(catalog, row.table_id, end_order, id));
        }
        for key in keys {
            trx.clear(&self.namespaced_key(&key));
        }
        for prefix in [
            file_partition_value_prefix(catalog, id),
            file_column_stats_prefix(catalog, id),
            inline_file_deletion_file_prefix(catalog, row.table_id, id),
        ] {
            trx.clear_range(
                &self.namespaced_key(&prefix),
                &self.namespaced_key(&prefix_end(&prefix)),
            );
        }
        Ok(())
    }
}

fn commit_removal(kv: &FdbOrderedCatalogKv, trx: foundationdb::Transaction) -> CatalogResult<()> {
    stage_maintenance_version(kv, &trx)?;
    crate::fdb_runtime::record_transaction_usage(&trx);
    crate::fdb_runtime::wait_for_fdb("wait.fdb.commit", trx.commit())
        .map(|_| ())
        .map_err(map_fdb_commit_error)
}

fn file_column_stats_prefix(catalog: CatalogId, data_file_id: DataFileId) -> Vec<u8> {
    let mut prefix = family_prefix(catalog, KeyFamily::FileColumnStats);
    prefix.extend_from_slice(&data_file_id.0.to_be_bytes());
    prefix.push(b'/');
    prefix
}

const DEFAULT_SYNC_FDB_SCAN_PAGE_SIZE: usize = 256;
const SYNC_FDB_SCAN_DEADLINE: Duration = Duration::from_secs(5);
const SYNC_FDB_SCAN_TIMEOUT_MS: i32 = 5_000;

pub(crate) struct SyncFdbScanRequest {
    start: Vec<u8>,
    end: Vec<u8>,
    direction: RangeDirection,
    limit: usize,
}

impl SyncFdbScanRequest {
    #[must_use]
    pub(crate) fn new(start: &[u8], end: &[u8], direction: RangeDirection) -> Self {
        Self::with_limit(start, end, direction, usize::MAX)
    }

    #[must_use]
    pub(crate) fn with_limit(
        start: &[u8],
        end: &[u8],
        direction: RangeDirection,
        limit: usize,
    ) -> Self {
        Self {
            start: start.to_vec(),
            end: end.to_vec(),
            direction,
            limit,
        }
    }
}

pub(crate) struct SyncFdbScanBudget {
    operation: &'static str,
    deadline: Instant,
    retries_remaining: usize,
    attempts: usize,
    last_retry_error: Option<CatalogError>,
    key_family: &'static str,
    table_schema: Option<(u64, u64)>,
    range: SyncFdbScanProgress,
}

#[derive(Default)]
struct SyncFdbScanProgress {
    attempts: usize,
    successful_pages: usize,
    items: usize,
    bytes: usize,
    retryable_failures: usize,
    last_fdb: Option<(i32, crate::error::FoundationDbErrorClass)>,
}

impl SyncFdbScanBudget {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self::new_for_operation("scan_range")
    }

    #[must_use]
    pub(crate) fn new_for_operation(operation: &'static str) -> Self {
        Self::with_operation_limits(
            operation,
            MAX_FDB_READ_RETRIES,
            Instant::now() + SYNC_FDB_SCAN_DEADLINE,
        )
    }

    #[must_use]
    #[cfg(test)]
    pub(crate) fn with_limits(retries: usize, deadline: Instant) -> Self {
        Self::with_operation_limits("scan_range", retries, deadline)
    }

    #[must_use]
    pub(crate) fn with_operation_limits(
        operation: &'static str,
        retries: usize,
        deadline: Instant,
    ) -> Self {
        Self {
            operation,
            deadline,
            retries_remaining: retries,
            attempts: 0,
            last_retry_error: None,
            key_family: "unknown",
            table_schema: None,
            range: SyncFdbScanProgress::default(),
        }
    }

    // The limits span the operation; diagnostics describe only this range.
    fn observe_range(&mut self, start: &[u8]) {
        self.range = SyncFdbScanProgress::default();
        let family_offset = std::mem::size_of::<u64>() + 1;
        let family = if start.get(family_offset - 1) == Some(&b'/')
            && start.get(family_offset + 1) == Some(&b'/')
        {
            start
                .get(family_offset)
                .and_then(|code| KeyFamily::from_code(*code).ok())
        } else {
            None
        };
        self.key_family = family.map_or("unknown", KeyFamily::label);
        self.table_schema = family.and_then(|family| {
            if family != KeyFamily::InlineTable {
                return None;
            }
            let table_start = family_prefix(CatalogId(0), family).len();
            let schema_start = table_start + std::mem::size_of::<u64>() + 1;
            if start.get(table_start - 1) != Some(&b'/')
                || start.get(schema_start - 1) != Some(&b'/')
                || start.get(schema_start + std::mem::size_of::<u64>()) != Some(&b'/')
            {
                return None;
            }
            Some((
                u64::from_be_bytes(start.get(table_start..table_start + 8)?.try_into().ok()?),
                u64::from_be_bytes(start.get(schema_start..schema_start + 8)?.try_into().ok()?),
            ))
        });
    }

    fn record_successful_page(&mut self, items: usize, bytes: usize) {
        self.range.successful_pages = self.range.successful_pages.saturating_add(1);
        self.range.items = self.range.items.saturating_add(items);
        self.range.bytes = self.range.bytes.saturating_add(bytes);
        // A large scan may take longer, as long as it makes progress.
        self.deadline = Instant::now() + SYNC_FDB_SCAN_DEADLINE;
    }

    fn begin_attempt(&mut self) -> CatalogResult<i32> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(self.deadline_error());
        }
        self.attempts = self.attempts.saturating_add(1);
        self.range.attempts = self.range.attempts.saturating_add(1);
        let timeout_ms = remaining
            .as_millis()
            .min(u128::from(SYNC_FDB_SCAN_TIMEOUT_MS as u32))
            .max(1);
        Ok(i32::try_from(timeout_ms).unwrap_or(SYNC_FDB_SCAN_TIMEOUT_MS))
    }

    fn record_retryable_failure(&mut self, error: CatalogError) -> CatalogResult<()> {
        self.range.retryable_failures = self.range.retryable_failures.saturating_add(1);
        self.range.last_fdb = match &error {
            CatalogError::FoundationDb { code, class, .. }
            | CatalogError::FoundationDbRetryExhausted { code, class, .. } => Some((*code, *class)),
            _ => None,
        };
        self.last_retry_error = Some(error);
        if self.retries_remaining == 0 {
            return Err(self.exhausted_error());
        }
        self.retries_remaining -= 1;
        Ok(())
    }

    fn exhausted_error(&self) -> CatalogError {
        self.last_retry_error.as_ref().map_or_else(
            || self.deadline_error(),
            |error| scan_retry_exhausted(self.operation, self.attempts, error.clone()),
        )
    }

    fn deadline_error(&self) -> CatalogError {
        let message = format!(
            "foundationdb sync range scan stopped making progress for {}: family={} table_schema={:?} \
             total_attempts={} current_range_attempts={} successful_pages={} items={} bytes={} \
             retryable_failures={} last_fdb={:?}",
            self.operation,
            self.key_family,
            self.table_schema,
            self.attempts,
            self.range.attempts,
            self.range.successful_pages,
            self.range.items,
            self.range.bytes,
            self.range.retryable_failures,
            self.range.last_fdb,
        );
        CatalogError::FoundationDbRetryExhausted {
            operation: self.operation,
            attempts: self.attempts,
            code: TRANSACTION_TIMED_OUT,
            message,
            class: crate::error::FoundationDbErrorClass::RetryableNotCommitted,
        }
    }
}

pub(crate) struct SyncFdbScanCursor {
    start: Vec<u8>,
    end: Vec<u8>,
    direction: RangeDirection,
    page_size: usize,
    remaining: Option<usize>,
    done: bool,
    items: Vec<RangeItem>,
}

impl SyncFdbScanCursor {
    #[cfg(test)]
    pub(crate) fn try_new(
        start: Vec<u8>,
        end: Vec<u8>,
        direction: RangeDirection,
        page_size: usize,
    ) -> CatalogResult<Self> {
        Self::try_new_with_limit(start, end, direction, page_size, usize::MAX)
    }

    pub(crate) fn try_new_with_limit(
        start: Vec<u8>,
        end: Vec<u8>,
        direction: RangeDirection,
        page_size: usize,
        limit: usize,
    ) -> CatalogResult<Self> {
        if page_size == 0 {
            return Err(CatalogError::InvalidMutation(
                "bounded sync scan page size must be greater than zero".to_owned(),
            ));
        }
        if start > end {
            return Err(CatalogError::InvalidMutation(
                "bounded sync scan start must precede its end".to_owned(),
            ));
        }
        let empty = start == end;
        Ok(Self {
            start,
            end,
            direction,
            page_size,
            remaining: (limit != usize::MAX).then_some(limit),
            done: limit == 0 || empty,
            items: Vec::new(),
        })
    }

    fn wants_page(&self) -> bool {
        !self.done
    }

    fn start(&self) -> &[u8] {
        &self.start
    }

    fn end(&self) -> &[u8] {
        &self.end
    }

    fn page_size(&self) -> usize {
        self.remaining
            .map_or(self.page_size, |remaining| remaining.min(self.page_size))
    }

    fn into_items(self) -> Vec<RangeItem> {
        self.items
    }

    fn accept_page(&mut self, page: Vec<RangeItem>) -> CatalogResult<()> {
        if page.is_empty() {
            self.done = true;
            return Ok(());
        }
        let requested = self.page_size();
        if page.len() > requested
            || !page_is_ordered(&page, self.direction)
            || page
                .iter()
                .any(|item| !key_is_in_range(&item.key, &self.start, &self.end))
        {
            return Err(CatalogError::InvalidMutation(
                "foundationdb sync scan page violated its ordering or size bound".to_owned(),
            ));
        }
        if let Some(previous) = self.items.last()
            && !keys_are_ordered(previous, &page[0], self.direction)
        {
            return Err(CatalogError::InvalidMutation(
                "foundationdb sync scan continuation was not ordered".to_owned(),
            ));
        }
        let last_key = &page[page.len() - 1].key;
        match self.direction {
            RangeDirection::Forward => {
                let next_start = key_after(last_key);
                if next_start <= self.start {
                    return Err(CatalogError::InvalidMutation(
                        "foundationdb sync scan continuation did not advance".to_owned(),
                    ));
                }
            }
            RangeDirection::Reverse => {
                if last_key >= &self.end {
                    return Err(CatalogError::InvalidMutation(
                        "foundationdb sync scan continuation did not advance".to_owned(),
                    ));
                }
            }
        }
        let should_continue = page.len() == requested
            && self
                .remaining
                .is_none_or(|remaining| remaining > page.len());
        if let Some(remaining) = &mut self.remaining {
            *remaining -= page.len();
        }
        match self.direction {
            RangeDirection::Forward => {
                self.start = key_after(last_key);
            }
            RangeDirection::Reverse => {
                self.end = last_key.clone();
            }
        }
        self.items.extend(page);
        self.done = !should_continue;
        Ok(())
    }
}

pub(crate) fn scan_pages<Read>(
    mut cursor: SyncFdbScanCursor,
    budget: &mut SyncFdbScanBudget,
    mut read_page: Read,
) -> CatalogResult<Vec<RangeItem>>
where
    Read: FnMut(&SyncFdbScanCursor, usize, i32) -> CatalogResult<Vec<RangeItem>>,
{
    while cursor.wants_page() {
        let page = loop {
            let timeout_ms = budget.begin_attempt()?;
            match read_page(&cursor, cursor.page_size(), timeout_ms) {
                Ok(page) => break page,
                Err(error) if is_retryable_fdb_read_error(&error) => {
                    budget.record_retryable_failure(error)?;
                }
                Err(error) => return Err(error),
            }
        };
        let items = page.len();
        let bytes = page
            .iter()
            .map(|item| item.key.len().saturating_add(item.value.len()))
            .sum();
        cursor.accept_page(page)?;
        budget.record_successful_page(items, bytes);
    }
    Ok(cursor.into_items())
}

pub(crate) fn scan_range_all_with_budget(
    kv: &FdbOrderedCatalogKv,
    request: SyncFdbScanRequest,
    budget: &mut SyncFdbScanBudget,
) -> CatalogResult<Vec<RangeItem>> {
    budget.observe_range(&request.start);
    let cursor = SyncFdbScanCursor::try_new_with_limit(
        request.start,
        request.end,
        request.direction,
        DEFAULT_SYNC_FDB_SCAN_PAGE_SIZE,
        request.limit,
    )?;
    scan_pages(cursor, budget, |cursor, page_size, timeout_ms| {
        scan_range_page(kv, cursor, page_size, timeout_ms)
    })
}

#[cfg(test)]
pub(crate) fn scan_range_all_with_kv_budget(
    kv: &impl crate::OrderedCatalogKv,
    request: SyncFdbScanRequest,
    budget: &mut SyncFdbScanBudget,
) -> CatalogResult<Vec<RangeItem>> {
    let direction = request.direction;
    budget.observe_range(&request.start);
    let cursor = SyncFdbScanCursor::try_new_with_limit(
        request.start,
        request.end,
        direction,
        DEFAULT_SYNC_FDB_SCAN_PAGE_SIZE,
        request.limit,
    )?;
    scan_pages(cursor, budget, |cursor, page_size, _timeout_ms| {
        kv.scan_range(cursor.start(), cursor.end(), direction, page_size)
    })
}

fn scan_range_page(
    kv: &FdbOrderedCatalogKv,
    cursor: &SyncFdbScanCursor,
    page_size: usize,
    timeout_ms: i32,
) -> CatalogResult<Vec<RangeItem>> {
    let trx = kv.create_transaction()?;
    trx.set_option(TransactionOption::Timeout(i64::from(timeout_ms)))
        .map_err(map_fdb_error)?;
    let options = kv.create_scan_options(cursor.start(), cursor.end(), cursor.direction, page_size);
    let values = crate::fdb_runtime::wait_for_fdb(
        "wait.fdb.range_page",
        trx.get_ranges_keyvalues(options, false)
            .try_collect::<Vec<_>>(),
    )
    .map_err(map_fdb_error)?;
    crate::fdb_runtime::record_transaction_usage(&trx);
    crate::runtime_metrics::record_runtime_measurement(
        "fdb.range.logical_page",
        values.len() as u64,
        values
            .iter()
            .map(|item| (item.key().len() + item.value().len()) as u64)
            .sum(),
    );
    values
        .into_iter()
        .map(|item| {
            let key = kv.strip_namespace(item.key())?;
            let value = crate::fdb_key_codec::decode_value(&key, item.value())?;
            Ok(RangeItem { key, value })
        })
        .collect()
}

fn page_is_ordered(page: &[RangeItem], direction: RangeDirection) -> bool {
    page.windows(2)
        .all(|pair| keys_are_ordered(&pair[0], &pair[1], direction))
}

fn keys_are_ordered(previous: &RangeItem, next: &RangeItem, direction: RangeDirection) -> bool {
    match direction {
        RangeDirection::Forward => previous.key < next.key,
        RangeDirection::Reverse => previous.key > next.key,
    }
}

fn key_is_in_range(key: &[u8], start: &[u8], end: &[u8]) -> bool {
    key >= start && key < end
}

fn key_after(key: &[u8]) -> Vec<u8> {
    let mut next = Vec::with_capacity(key.len().saturating_add(1));
    next.extend_from_slice(key);
    next.push(0);
    next
}

fn scan_retry_exhausted(
    operation: &'static str,
    attempts: usize,
    error: CatalogError,
) -> CatalogError {
    match error {
        CatalogError::FoundationDb {
            code,
            message,
            class,
        } => CatalogError::FoundationDbRetryExhausted {
            operation,
            attempts,
            code,
            message,
            class,
        },
        other => other,
    }
}

#[cfg(test)]
#[path = "fdb_cleanup_tests.rs"]
mod fdb_cleanup_tests;
