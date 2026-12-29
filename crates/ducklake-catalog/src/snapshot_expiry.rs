//! Records which snapshots expired, and when. The cleanup derives from it how
//! long a file has been out of use, and an open transaction whether it still
//! reads a snapshot that expired.

use std::ops::RangeInclusive;

use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, KvBatch, OrderedCatalogKv,
    RangeDirection, RawSnapshotSequence, SnapshotRow,
    keys::{prefix_end, raw_snapshot_row_key, snapshot_timestamp_key, snapshot_timestamp_prefix},
    object_keys::conflict_fence_key,
    rows::{current_timestamp_micros, decode_stored_order, encode_stored_order},
    store::{decode_latest_snapshot_value, decode_timestamp_snapshot, latest_snapshot},
};

const TIMESTAMP_BYTES: usize = 8;

/// A run of snapshots that one call expired. Runs do not overlap.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ExpiredRun {
    first: CatalogOrderId,
    last: CatalogOrderId,
    expired_at_micros: i64,
}

impl ExpiredRun {
    fn encode(self) -> Vec<u8> {
        let mut value = self.expired_at_micros.to_be_bytes().to_vec();
        for order in [self.first, self.last] {
            let mut encoded = Vec::new();
            encode_stored_order(&mut encoded, order);
            value.extend_from_slice(&encoded);
        }
        value
    }

    fn decode(value: &[u8]) -> CatalogResult<Self> {
        let invalid = || CatalogError::Decode("expired snapshot run has a wrong size".to_owned());
        let (timestamp, orders) = value
            .split_first_chunk::<TIMESTAMP_BYTES>()
            .ok_or_else(invalid)?;
        if orders.is_empty() || !orders.len().is_multiple_of(2) {
            return Err(invalid());
        }
        let (first, last) = orders.split_at(orders.len() / 2);
        Ok(Self {
            first: decode_stored_order(first, "first expired snapshot")?,
            last: decode_stored_order(last, "last expired snapshot")?,
            expired_at_micros: i64::from_be_bytes(*timestamp),
        })
    }
}

/// Snapshots that a request names, from the first to the last of each range.
pub(crate) type SnapshotRange = RangeInclusive<RawSnapshotSequence>;

/// Each run takes about 750 bytes of a transaction.
const MAX_RUNS: usize = 8_000;

/// What expiring a set of snapshots changes in the catalog.
pub(crate) struct SnapshotExpiry {
    pub(crate) snapshots: Vec<SnapshotRow>,
    runs: Vec<ExpiredRun>,
    /// The index entries that go, one range for each run.
    index_ranges: Vec<(Vec<u8>, Vec<u8>)>,
    /// The number of earlier expiries, which serialises concurrent ones.
    fence: Option<Vec<u8>>,
}

impl SnapshotExpiry {
    /// Plans the expiry of those `requested` snapshots that are still there.
    /// It can read more than one transaction could, and the plan fails to
    /// commit when another expiry comes between.
    pub(crate) fn plan(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        requested: &[SnapshotRange],
    ) -> CatalogResult<Self> {
        let requested = merge_ranges(requested);
        let is_requested = |sequence: RawSnapshotSequence| {
            let after = requested.partition_point(|range| *range.start() <= sequence);
            after > 0 && requested[after - 1].contains(&sequence)
        };
        let latest = latest_snapshot(kv, catalog)?.ok_or(CatalogError::NotFound("snapshot"))?;
        if is_requested(latest.sequence) {
            return Err(CatalogError::InvalidMutation(format!(
                "cannot expire latest snapshot {}",
                latest.sequence
            )));
        }
        let fence = kv.read_conflict_fence(&expiry_fence_key(catalog))?;
        let expired_at_micros = current_timestamp_micros();
        let mut expiry = Self {
            snapshots: Vec::new(),
            runs: Vec::new(),
            index_ranges: Vec::new(),
            fence,
        };
        let mut continues_run = false;
        for row in retained_snapshots(kv, catalog, &requested)? {
            if !is_requested(row.sequence) {
                continues_run = false;
                continue;
            }
            let key = index_key(catalog, &row);
            let mut end = key.clone();
            end.push(0);
            let follows_last = expiry
                .snapshots
                .last()
                .is_some_and(|last| last.sequence.next() == row.sequence);
            match (expiry.runs.last_mut(), expiry.index_ranges.last_mut()) {
                (Some(run), Some(range)) if continues_run && follows_last => {
                    run.last = row.order;
                    range.1 = end;
                }
                _ => {
                    expiry.runs.push(ExpiredRun {
                        first: row.order,
                        last: row.order,
                        expired_at_micros,
                    });
                    expiry.index_ranges.push((key, end));
                }
            }
            continues_run = true;
            expiry.snapshots.push(row);
        }
        if expiry.runs.len() > MAX_RUNS {
            return Err(CatalogError::InvalidMutation(format!(
                "the snapshots to expire form {} separate runs, over the limit of {MAX_RUNS} for \
                 one transaction; expire them in several transactions",
                expiry.runs.len()
            )));
        }
        Ok(expiry)
    }

    /// The writes of this expiry. They fail when another expiry came between.
    pub(crate) fn into_batch(self, catalog: CatalogId) -> KvBatch {
        let mut batch = KvBatch::new();
        let fence_key = expiry_fence_key(catalog);
        batch.check_value(fence_key.clone(), self.fence);
        batch.write_conflict_fence(fence_key);
        for (start, end) in self.index_ranges {
            batch.delete_range(start, end);
        }
        for run in self.runs {
            batch.put(expired_run_key(catalog, run.first), run.encode());
        }
        batch
    }

    /// Stages this expiry in a commit. It fails when another expiry came
    /// between.
    #[cfg(feature = "foundationdb")]
    pub(crate) fn stage(&self, unit: &crate::fdb_commit_unit::FdbCommitUnit) -> CatalogResult<()> {
        if self.runs.is_empty() {
            return Ok(());
        }
        let (kv, trx) = (&unit.kv, &unit.trx);
        let fence_key = expiry_fence_key(unit.catalog);
        let stored_fence = kv
            .fetch_transaction_values(trx, std::slice::from_ref(&fence_key))?
            .pop()
            .flatten();
        if stored_fence != self.fence {
            return Err(CatalogError::ConflictFenceChanged { fence: fence_key });
        }
        let fence_key = kv.namespaced_key(&fence_key);
        trx.add_conflict_range(
            &fence_key,
            &prefix_end(&fence_key),
            foundationdb::options::ConflictRangeType::Read,
        )
        .map_err(crate::fdb_runtime::map_fdb_error)?;
        let count = stored_fence
            .as_deref()
            .map(crate::fdb_runtime::decode_fence_version)
            .transpose()?
            .unwrap_or(0);
        trx.set(&fence_key, &(count + 1).to_be_bytes());
        for (start, end) in &self.index_ranges {
            trx.clear_range(
                &kv.namespaced_range_bound(start),
                &kv.namespaced_range_bound(end),
            );
        }
        for run in &self.runs {
            trx.set(
                &kv.namespaced_key(&expired_run_key(unit.catalog, run.first)),
                &run.encode(),
            );
        }
        unit.mark_changed();
        Ok(())
    }
}

/// The ranges in order, without overlaps.
fn merge_ranges(ranges: &[SnapshotRange]) -> Vec<SnapshotRange> {
    let mut sorted = ranges.to_vec();
    sorted.retain(|range| !range.is_empty());
    sorted.sort_unstable_by_key(|range| *range.start());
    let mut merged = Vec::<SnapshotRange>::new();
    for range in sorted {
        match merged.last_mut() {
            Some(last) if range.start() <= last.end() => {
                *last = *last.start()..=*last.end().max(range.end());
            }
            _ => merged.push(range),
        }
    }
    merged
}

/// The snapshots from the first to the last requested one that have not
/// expired, in the order of their index.
fn retained_snapshots(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    requested: &[SnapshotRange],
) -> CatalogResult<Vec<SnapshotRow>> {
    let (Some(first), Some(last)) = (requested.first(), requested.last()) else {
        return Ok(Vec::new());
    };
    // The row of an expired snapshot stays; only its index entry goes.
    let bounds = kv.batch_get(&[
        raw_snapshot_row_key(catalog, *first.start()),
        raw_snapshot_row_key(catalog, *last.end()),
    ])?;
    let [first, last] = bounds.as_slice() else {
        return Err(CatalogError::Backend(
            "snapshot bounds batch has wrong key count".to_owned(),
        ));
    };
    let bound = |value: &Option<Vec<u8>>| {
        value
            .as_deref()
            .map(|value| decode_latest_snapshot_value(value).map(|row| index_key(catalog, &row)))
            .transpose()
    };
    let prefix = snapshot_timestamp_prefix(catalog);
    let start = bound(first)?.unwrap_or_else(|| prefix.clone());
    let end = bound(last)?.map_or_else(
        || prefix_end(&prefix),
        |mut key| {
            key.push(0);
            key
        },
    );
    kv.scan_range(&start, &end, RangeDirection::Forward, usize::MAX)?
        .iter()
        .map(|item| decode_timestamp_snapshot(catalog, item))
        .collect()
}

/// Reads ranges such as `1-4,7`.
pub(crate) fn parse_snapshot_ranges(text: &str) -> CatalogResult<Vec<SnapshotRange>> {
    let parse = |id: &str| {
        id.parse().map(RawSnapshotSequence).map_err(|error| {
            CatalogError::Decode(format!("invalid expired snapshot id {id}: {error}"))
        })
    };
    text.split(',')
        .map(|range| {
            let (first, last) = range.split_once('-').unwrap_or((range, range));
            Ok(parse(first)?..=parse(last)?)
        })
        .collect()
}

/// All recorded expiries, in the order of their snapshots.
pub(crate) struct ExpiryHistory(Vec<ExpiredRun>);

impl ExpiryHistory {
    pub(crate) fn load(kv: &impl OrderedCatalogKv, catalog: CatalogId) -> CatalogResult<Self> {
        kv.scan_prefix(
            &expired_run_prefix(catalog),
            RangeDirection::Forward,
            usize::MAX,
        )?
        .iter()
        .map(|item| ExpiredRun::decode(&item.value))
        .collect::<CatalogResult<_>>()
        .map(Self)
    }

    /// When the last snapshot from `begin` up to `end` expired, if any did.
    pub(crate) fn last_expiry_between(
        &self,
        begin: CatalogOrderId,
        end: CatalogOrderId,
    ) -> Option<i64> {
        let start = self.0.partition_point(|run| run.last < begin);
        self.0[start..]
            .iter()
            .take_while(|run| run.first < end)
            .map(|run| run.expired_at_micros)
            .max()
    }
}

/// Whether the snapshot at `order` has expired.
pub(crate) fn is_expired(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    order: CatalogOrderId,
) -> CatalogResult<bool> {
    let mut end = expired_run_key(catalog, order);
    end.push(0);
    let newest = kv.scan_range(
        &expired_run_prefix(catalog),
        &end,
        RangeDirection::Reverse,
        1,
    )?;
    newest
        .first()
        .map(|item| ExpiredRun::decode(&item.value).map(|run| order <= run.last))
        .transpose()
        .map(|found| found.unwrap_or(false))
}

fn index_key(catalog: CatalogId, snapshot: &SnapshotRow) -> Vec<u8> {
    snapshot_timestamp_key(catalog, snapshot.created_at_micros, snapshot.order)
}

fn expiry_fence_key(catalog: CatalogId) -> Vec<u8> {
    conflict_fence_key(catalog, b"snapshot-expiry-count")
}

pub(crate) fn expired_run_prefix(catalog: CatalogId) -> Vec<u8> {
    conflict_fence_key(catalog, b"expired-snapshots/")
}

fn expired_run_key(catalog: CatalogId, first: CatalogOrderId) -> Vec<u8> {
    let mut key = expired_run_prefix(catalog);
    key.extend_from_slice(&first.as_bytes());
    key
}

#[cfg(test)]
#[path = "snapshot_expiry_tests.rs"]
mod snapshot_expiry_tests;
