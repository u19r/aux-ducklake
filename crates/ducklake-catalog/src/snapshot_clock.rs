//! Snapshot times when the clocks of two writers disagree.
//!
//! A snapshot gets the time of the client that writes it, and a small step back
//! is evened out. After a large step back one of the two clocks was wrong: this
//! one is slow, or the one before was fast. Keeping the time of a fast clock
//! would date all later snapshots in the future, where a time travel query does
//! not find them. The time keeper of the FoundationDB cluster decides: every
//! ten seconds it records which version belongs to which time, and the cluster
//! hands out about a million versions per second.
//!
//! The time keeper is a judge and not the clock itself, because its time stands
//! still while the machine of a development cluster sleeps.

use foundationdb::{RangeOption, Transaction, options::TransactionOption, tuple};

use crate::{
    CatalogError, CatalogResult, FdbOrderedCatalogKv,
    fdb_runtime::{map_fdb_error, wait_for_fdb},
    rows::current_timestamp_micros,
};

const TIME_KEEPER_BEGIN: &[u8] = b"\xff\x02/timeKeeper/map/";
const TIME_KEEPER_END: &[u8] = b"\xff\x02/timeKeeper/map0";
const VERSIONS_PER_MICRO: i64 = 1;
const MICROS_PER_SECOND: i64 = 1_000_000;
/// A larger step back shows that one of two clocks is wrong.
const MAX_CLOCK_SKEW_MICROS: i64 = 10 * MICROS_PER_SECOND;
/// A recovery of the cluster skips versions. Until the time keeper writes its
/// next entry, the newest one looks older than this and tells no time.
const MAX_ENTRY_AGE_VERSIONS: i64 = 30 * MICROS_PER_SECOND * VERSIONS_PER_MICRO;

/// The time of the cluster at one version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ClusterTime {
    version: i64,
    micros: i64,
}

impl ClusterTime {
    /// The time at a later version, unless the entry is too old to tell.
    fn micros_at(self, version: i64) -> Option<i64> {
        let age = version - self.version;
        (age <= MAX_ENTRY_AGE_VERSIONS).then_some(self.micros + age / VERSIONS_PER_MICRO)
    }
}

impl FdbOrderedCatalogKv {
    /// The time of the snapshot after one with the time `latest`.
    pub(crate) fn snapshot_time_micros(&self, latest: i64) -> i64 {
        let own = current_timestamp_micros();
        if own >= latest.saturating_sub(MAX_CLOCK_SKEW_MICROS) {
            return own.max(latest);
        }
        // A cluster can refuse to show its system keys, or run no time keeper.
        let cluster = self.fetch_cluster_micros().unwrap_or_default();
        choose_time(own, latest, cluster)
    }

    fn fetch_cluster_micros(&self) -> CatalogResult<Option<i64>> {
        let trx = self.create_transaction()?;
        trx.set_option(TransactionOption::ReadSystemKeys)
            .map_err(map_fdb_error)?;
        let version = wait_for_fdb("wait.fdb.get_read_version", trx.get_read_version())
            .map_err(map_fdb_error)?;
        let Some((key, value)) = fetch_newest_entry(&trx)? else {
            return Ok(None);
        };
        Ok(decode_entry(&key, &value)?.micros_at(version))
    }
}

fn fetch_newest_entry(trx: &Transaction) -> CatalogResult<Option<(Vec<u8>, Vec<u8>)>> {
    let range = RangeOption {
        limit: Some(1),
        reverse: true,
        ..RangeOption::from((TIME_KEEPER_BEGIN, TIME_KEEPER_END))
    };
    let entries = wait_for_fdb("wait.fdb.get_range", trx.get_range(&range, 1, true))
        .map_err(map_fdb_error)?;
    Ok(entries
        .first()
        .map(|entry| (entry.key().to_vec(), entry.value().to_vec())))
}

fn decode_entry(key: &[u8], value: &[u8]) -> CatalogResult<ClusterTime> {
    let invalid = |error: tuple::PackError| {
        CatalogError::Decode(format!("invalid time keeper entry: {error}"))
    };
    let seconds = tuple::unpack::<(i64,)>(key.strip_prefix(TIME_KEEPER_BEGIN).unwrap_or(key))
        .map_err(invalid)?
        .0;
    Ok(ClusterTime {
        version: tuple::unpack::<(i64,)>(value).map_err(invalid)?.0,
        micros: seconds.saturating_mul(MICROS_PER_SECOND),
    })
}

/// The time of the cluster can only fall behind. When it is later than the time
/// of this writer, the writer is slow; otherwise the one before was fast.
fn choose_time(own: i64, latest: i64, cluster: Option<i64>) -> i64 {
    let is_slow = cluster.is_some_and(|cluster| cluster > own + MAX_CLOCK_SKEW_MICROS / 2);
    if is_slow { latest } else { own }
}

#[cfg(test)]
#[path = "snapshot_clock_tests.rs"]
mod snapshot_clock_tests;
