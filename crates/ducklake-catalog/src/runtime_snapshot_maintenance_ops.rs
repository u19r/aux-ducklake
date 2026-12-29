#[cfg(feature = "foundationdb")]
use crate::{
    CatalogError, KvBatch, MutableCatalogKv,
    error::FoundationDbErrorClass,
    metadata_settings::{MetadataSettingChange, stage_setting_changes},
    runtime_metadata_ops::config_option_changes_payload,
    snapshot_expiry::{SnapshotExpiry, SnapshotRange, parse_snapshot_ranges},
};
use crate::{CatalogId, CatalogResult};

#[cfg(feature = "foundationdb")]
const MAX_ATTEMPTS: usize = 10;
#[cfg(feature = "foundationdb")]
const RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(20);

/// Commits the changes of a transaction that publishes no snapshot: the
/// snapshots that it expires and the options that it changes. All of them take
/// effect, or none.
#[cfg(feature = "foundationdb")]
pub(crate) fn commit_without_snapshot(
    catalog: CatalogId,
    payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    let (expired, options) = parse_changes(payload)?;
    let mut kv = crate::runtime_foundationdb::open_foundationdb_catalog()?;
    let expired_count =
        commit_with_retries(|| commit_changes(&mut kv, catalog, &expired, &options))?;
    Ok(format!(
        "expired_snapshot_count={expired_count}\nconfig_option_change_count={}\n",
        options.len()
    )
    .into_bytes())
}

/// Repeats `commit`, whose changes can be applied again, while it can succeed.
#[cfg(feature = "foundationdb")]
fn commit_with_retries<T>(mut commit: impl FnMut() -> CatalogResult<T>) -> CatalogResult<T> {
    let mut may_be_published = false;
    let mut attempts_left = MAX_ATTEMPTS;
    loop {
        attempts_left -= 1;
        let error = match commit() {
            Ok(result) => return Ok(result),
            Err(error) => error,
        };
        let can_retry = match &error {
            // Another expiry committed at the same time.
            CatalogError::ConflictFenceChanged { .. } => true,
            CatalogError::FoundationDb { class, .. } => {
                may_be_published |= *class == FoundationDbErrorClass::MaybeCommitted;
                *class != FoundationDbErrorClass::NonRetryable
            }
            _ => false,
        };
        if attempts_left == 0 || !can_retry {
            return Err(if may_be_published {
                CatalogError::CommitOutcomeUnknown {
                    attempt_id: None,
                    message: error.to_string(),
                }
            } else {
                error
            });
        }
        std::thread::sleep(RETRY_DELAY);
    }
}

#[cfg(feature = "foundationdb")]
fn commit_changes(
    kv: &mut impl MutableCatalogKv,
    catalog: CatalogId,
    expired: &[SnapshotRange],
    options: &[MetadataSettingChange],
) -> CatalogResult<usize> {
    let (mut batch, expired_count) = if expired.is_empty() {
        (KvBatch::new(), 0)
    } else {
        let expiry = SnapshotExpiry::plan(kv, catalog, expired)?;
        let expired_count = expiry.snapshots.len();
        (expiry.into_batch(catalog), expired_count)
    };
    stage_setting_changes(&mut batch, catalog, options);
    kv.commit(batch)?;
    crate::store::invalidate_runtime_read_context(catalog);
    Ok(expired_count)
}

#[cfg(feature = "foundationdb")]
fn parse_changes(
    payload: &[u8],
) -> CatalogResult<(Vec<SnapshotRange>, Vec<MetadataSettingChange>)> {
    let Some(rest) = payload.strip_prefix(b"expired_snapshots\t") else {
        return Ok((Vec::new(), config_option_changes_payload(payload)?));
    };
    let end = rest
        .iter()
        .position(|byte| *byte == b'\n')
        .unwrap_or(rest.len());
    let (ranges, options) = rest.split_at(end);
    let ranges = std::str::from_utf8(ranges).map_err(|error| {
        CatalogError::Decode(format!("expired snapshots are not utf8: {error}"))
    })?;
    Ok((
        parse_snapshot_ranges(ranges)?,
        config_option_changes_payload(options)?,
    ))
}

#[cfg(not(feature = "foundationdb"))]
pub(crate) fn commit_without_snapshot(
    _catalog: CatalogId,
    _payload: &[u8],
) -> CatalogResult<Vec<u8>> {
    Err(crate::CatalogError::Backend(
        "foundationdb runtime requires ducklake-catalog --features foundationdb".to_owned(),
    ))
}

/// Removes what only expired snapshots used: flushed inline rows and dropped
/// objects. It is safe to repeat.
pub(crate) fn remove_expired_metadata(catalog: CatalogId) -> CatalogResult<Vec<u8>> {
    #[cfg(feature = "foundationdb")]
    {
        let mut kv = crate::runtime_foundationdb::open_foundationdb_catalog()?;
        let flushes = kv.remove_unreachable_inline_rows(catalog)?;
        let objects = crate::expired_objects::remove_expired_objects(&mut kv, catalog)?;
        Ok(format!("removed_flush_count={flushes}\nremoved_object_count={objects}\n").into_bytes())
    }
    #[cfg(not(feature = "foundationdb"))]
    {
        commit_without_snapshot(catalog, &[])
    }
}

#[cfg(all(test, feature = "foundationdb"))]
#[path = "runtime_snapshot_maintenance_ops_tests.rs"]
mod runtime_snapshot_maintenance_ops_tests;
