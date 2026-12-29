//! One catalog commit: one read version, one FoundationDB transaction, one
//! snapshot row and one receipt.
//!
//! Every part of a commit prepares against [`FdbCommitUnit::kv`], which reads
//! at the version of the unit's transaction, and stages into
//! [`FdbCommitUnit::trx`]. The transaction also read-conflicts on the latest
//! snapshot row that every commit writes. A preflight check therefore still
//! holds when the transaction commits, and no two commits share a snapshot id.

#[cfg(debug_assertions)]
use std::sync::Mutex;
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    hash::{BuildHasher, RandomState},
    ops::Deref,
    time::{Duration, Instant},
};

use foundationdb::options::MutationType;

use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, CommitAttemptId, CommitAttemptRow,
    FdbOrderedCatalogKv, FoundationDbErrorClass, RawSnapshotSequence, SnapshotCommitMetadata,
    SnapshotRow,
    conflict::commit_attempt_key,
    fdb_data_mutation_staging::stage_snapshot,
    fdb_runtime::{classify_fdb_commit_error, map_fdb_commit_error, map_fdb_error, wait_for_fdb},
    fdb_versionstamp::{committed_order, incomplete_order, versionstamped_value},
    keys::{conflict_max_file_id_key, current_schema_version_key, latest_snapshot_row_key},
    kv::CatalogReadRange,
    runtime_trace::RuntimeSpan,
    store::decode_latest_snapshot_value,
};

const MAX_COMMIT_ATTEMPTS: usize = 8;
const FIRST_RETRY_DELAY_MICROS: u64 = 1_000;

/// How a unit chooses its public snapshot id.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProposedSequence {
    /// Take the id after the latest snapshot.
    Next,
    /// Take this id when it is still free, or else the id after the latest.
    AtLeast(RawSnapshotSequence),
    /// Take this id, or report a conflict so that the caller can revalidate.
    Exactly(RawSnapshotSequence),
}

impl ProposedSequence {
    /// The id that an outside caller proposed, if any.
    pub(crate) fn exactly(requested: Option<RawSnapshotSequence>) -> Self {
        requested.map_or(Self::Next, Self::Exactly)
    }

    pub(crate) fn from_attempt_id(
        proposed: Option<CommitAttemptId>,
        propose: fn(RawSnapshotSequence) -> Self,
    ) -> CatalogResult<Self> {
        let Some(proposed) = proposed else {
            return Ok(Self::Next);
        };
        u64::try_from(proposed.0)
            .map(|sequence| propose(RawSnapshotSequence(sequence)))
            .map_err(|_| {
                CatalogError::InvalidMutation(format!(
                    "ducklake snapshot id {} is too large for aux catalog snapshots",
                    proposed.0
                ))
            })
    }

    fn resolve(self, latest: Option<&SnapshotRow>) -> CatalogResult<RawSnapshotSequence> {
        let next = latest.map_or(RawSnapshotSequence::initial(), |row| row.sequence.next());
        match self {
            Self::Next => Ok(next),
            Self::AtLeast(requested) => Ok(requested.max(next)),
            Self::Exactly(requested) if requested >= next => Ok(requested),
            Self::Exactly(requested) => Err(CatalogError::InvalidMutation(format!(
                "conflict committing snapshot {}: another transaction already committed snapshot {}",
                requested.0,
                latest.map_or(0, |row| row.sequence.0)
            ))),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct FdbCommitRequest {
    pub(crate) catalog: CatalogId,
    pub(crate) sequence: ProposedSequence,
    pub(crate) commit_metadata: SnapshotCommitMetadata,
    pub(crate) recovery_id: Option<CommitAttemptId>,
    /// Keys that staging will need, to read together with the unit's header.
    pub(crate) known_keys: Vec<Vec<u8>>,
    /// Ranges that staging will scan, to read in one round trip.
    pub(crate) known_ranges: Vec<CatalogReadRange>,
}

impl FdbCommitRequest {
    /// A commit that carries no metadata and that no caller will repeat.
    pub(crate) fn standalone(catalog: CatalogId, proposed: Option<RawSnapshotSequence>) -> Self {
        Self {
            catalog,
            sequence: proposed.map_or(ProposedSequence::Next, ProposedSequence::AtLeast),
            commit_metadata: SnapshotCommitMetadata::default(),
            recovery_id: None,
            known_keys: Vec::new(),
            known_ranges: Vec::new(),
        }
    }

    /// A standalone commit whose caller proposes a snapshot id.
    pub(crate) fn proposed(
        catalog: CatalogId,
        attempt_id: Option<CommitAttemptId>,
    ) -> CatalogResult<Self> {
        Ok(Self {
            sequence: ProposedSequence::from_attempt_id(attempt_id, ProposedSequence::AtLeast)?,
            ..Self::standalone(catalog, None)
        })
    }
}

#[derive(Debug)]
pub(crate) enum FdbCommitOutcome<T> {
    /// The unit committed at this order.
    Committed { staged: T, order: CatalogOrderId },
    /// Nothing was staged, so nothing was published.
    Unchanged(T),
    /// The receipt shows that an earlier call already committed this request.
    AlreadyCommitted(CommitReceipt),
}

impl<T> FdbCommitOutcome<T> {
    pub(crate) fn committed_order(&self) -> Option<CatalogOrderId> {
        match self {
            Self::Committed { order, .. } => Some(*order),
            Self::AlreadyCommitted(receipt) => Some(receipt.order),
            Self::Unchanged(_) => None,
        }
    }
}

/// What an earlier call left behind when it committed.
#[derive(Debug)]
pub(crate) struct CommitReceipt {
    pub(crate) order: CatalogOrderId,
    /// The bytes that [`FdbCommitUnit::record_response`] kept for the caller.
    pub(crate) response: Vec<u8>,
}

impl CommitReceipt {
    fn decode(value: &[u8]) -> CatalogResult<Self> {
        let row = CommitAttemptRow::decode(value)?;
        Ok(Self {
            order: row.commit_order,
            response: value[CommitAttemptRow::ENCODED_LEN..].to_vec(),
        })
    }
}

/// An attempt whose commit result FoundationDB could not report.
struct UnresolvedAttempt<T> {
    staged: T,
    latest_order: Option<CatalogOrderId>,
}

pub(crate) struct FdbCommitUnit {
    pub(crate) kv: FdbOrderedCatalogKv,
    pub(crate) trx: foundationdb::Transaction,
    pub(crate) catalog: CatalogId,
    pub(crate) latest: Option<SnapshotRow>,
    /// The snapshot row this unit publishes; its order is a placeholder.
    pub(crate) snapshot: SnapshotRow,
    file_id_watermark: Option<u64>,
    used_file_ids: RefCell<BTreeSet<u64>>,
    has_staged_changes: Cell<bool>,
    response: RefCell<Vec<u8>>,
}

struct UnitHeader {
    schema_version: Option<Vec<u8>>,
    kv: FdbOrderedCatalogKv,
    trx: foundationdb::Transaction,
    receipt: Option<CommitReceipt>,
    latest: Option<SnapshotRow>,
    file_id_watermark: Option<u64>,
}

enum UnitFailure {
    /// Nothing was published; a fresh unit may succeed.
    NotCommitted(CatalogError),
    /// FoundationDB cannot say. The receipt decides on the next attempt.
    Unknown(CatalogError),
    Rejected(CatalogError),
}

impl FdbOrderedCatalogKv {
    /// Runs `stage` in one commit unit and publishes everything it staged, or
    /// nothing. `stage` runs again from a new read version after a conflict.
    pub(crate) fn commit_unit<T>(
        &self,
        request: &FdbCommitRequest,
        mut stage: impl FnMut(&FdbCommitUnit) -> CatalogResult<T>,
    ) -> CatalogResult<FdbCommitOutcome<T>> {
        let receipt_id = request.recovery_id.unwrap_or_else(random_receipt_id);
        let mut unresolved = None;
        for attempt_index in 0..MAX_COMMIT_ATTEMPTS {
            crate::catalog_request_read_set::invalidate_snapshot(request.catalog);
            let result = self.try_commit_unit(request, receipt_id, &mut unresolved, &mut stage);
            crate::store::invalidate_runtime_read_context(request.catalog);
            crate::catalog_request_read_set::invalidate_snapshot(request.catalog);
            let error = match result {
                Ok(outcome) => return Ok(outcome),
                Err(UnitFailure::Rejected(error)) if unresolved.is_none() => return Err(error),
                // The rejection may come from our own unresolved commit, whose
                // receipt the next attempt reads first.
                Err(
                    UnitFailure::Rejected(error)
                    | UnitFailure::NotCommitted(error)
                    | UnitFailure::Unknown(error),
                ) => error,
            };
            crate::runtime_metrics::record_runtime_measurement("fdb.mutation.retry", 1, 0);
            if attempt_index + 1 == MAX_COMMIT_ATTEMPTS {
                // The conflict can come from an earlier call for this request
                // whose commit was still under way.
                if let Some(receipt) = self
                    .read_unit_header(
                        &FdbCommitRequest::standalone(request.catalog, None),
                        receipt_id,
                    )
                    .map_err(|_| CatalogError::CommitOutcomeUnknown {
                        attempt_id: Some(receipt_id),
                        message: error.to_string(),
                    })?
                    .receipt
                {
                    return Ok(FdbCommitOutcome::AlreadyCommitted(receipt));
                }
                return Err(exhausted_commit_error(
                    error,
                    unresolved.is_some(),
                    receipt_id,
                ));
            }
            std::thread::sleep(retry_delay(attempt_index));
        }
        unreachable!("the last commit attempt returns")
    }

    fn try_commit_unit<T>(
        &self,
        request: &FdbCommitRequest,
        receipt_id: CommitAttemptId,
        unresolved: &mut Option<UnresolvedAttempt<T>>,
        stage: &mut impl FnMut(&FdbCommitUnit) -> CatalogResult<T>,
    ) -> Result<FdbCommitOutcome<T>, UnitFailure> {
        let span = RuntimeSpan::enter("method.fdb_commit_unit.Open");
        let mut header = self
            .read_unit_header(request, receipt_id)
            .map_err(classify_unit_error)?;
        if let Some(receipt) = header.receipt.take() {
            return Ok(match unresolved.take() {
                Some(UnresolvedAttempt { staged, .. }) => FdbCommitOutcome::Committed {
                    staged,
                    order: receipt.order,
                },
                None => FdbCommitOutcome::AlreadyCommitted(receipt),
            });
        }
        // A newer snapshot makes our unresolved transaction conflict, so it can
        // no longer commit.
        let latest_order = header.latest.as_ref().map(|row| row.order);
        unresolved.take_if(|attempt| attempt.latest_order != latest_order);
        let unit = FdbCommitUnit::open(header, request).map_err(UnitFailure::Rejected)?;
        span.finish(true);
        let span = RuntimeSpan::enter("method.fdb_commit_unit.Stage");
        let staged = stage(&unit).map_err(classify_unit_error)?;
        span.finish(true);
        if !unit.has_staged_changes.get() {
            return Ok(FdbCommitOutcome::Unchanged(staged));
        }
        let span = RuntimeSpan::enter("method.fdb_commit_unit.Commit");
        match unit.commit(receipt_id) {
            Ok(order) => {
                span.finish(true);
                Ok(FdbCommitOutcome::Committed { staged, order })
            }
            Err(failure) => {
                if matches!(failure, UnitFailure::Unknown(_)) {
                    *unresolved = Some(UnresolvedAttempt {
                        staged,
                        latest_order,
                    });
                }
                Err(failure)
            }
        }
    }

    fn read_unit_header(
        &self,
        request: &FdbCommitRequest,
        receipt_id: CommitAttemptId,
    ) -> CatalogResult<UnitHeader> {
        let catalog = request.catalog;
        let mut kv = self.with_fresh_read_version()?;
        if !request.known_ranges.is_empty() {
            kv = kv.with_read_ahead(Vec::new(), request.known_ranges.clone())?;
        }
        let kv = kv.with_unit_rows();
        let trx = kv.create_transaction()?;
        let mut keys = vec![
            commit_attempt_key(catalog, receipt_id),
            latest_snapshot_row_key(catalog),
            conflict_max_file_id_key(catalog),
            current_schema_version_key(catalog),
        ];
        let header_len = keys.len();
        keys.extend_from_slice(&request.known_keys);
        let mut values = kv.fetch_transaction_values(&trx, &keys)?;
        let known = values.split_off(header_len);
        kv.remember_known_rows(keys.drain(header_len..).zip(known));
        let [receipt, latest, file_id_watermark, schema_version]: [Option<Vec<u8>>; 4] =
            values.try_into().map_err(|_| {
                CatalogError::Backend("commit unit header has wrong key count".to_owned())
            })?;
        Ok(UnitHeader {
            schema_version,
            kv,
            trx,
            receipt: receipt
                .map(|value| CommitReceipt::decode(&value))
                .transpose()?,
            latest: latest
                .map(|value| decode_latest_snapshot_value(&value))
                .transpose()?,
            file_id_watermark: file_id_watermark
                .map(|value| decode_file_id_watermark(&value))
                .transpose()?,
        })
    }
}

impl FdbCommitUnit {
    fn open(header: UnitHeader, request: &FdbCommitRequest) -> CatalogResult<Self> {
        let sequence = request.sequence.resolve(header.latest.as_ref())?;
        let mut snapshot = SnapshotRow::new(incomplete_order(), sequence)
            .with_optional_commit_metadata(Some(&request.commit_metadata));
        if let Some(latest) = &header.latest {
            snapshot.created_at_micros = header.kv.snapshot_time_micros(latest.created_at_micros);
        }
        crate::catalog_request_read_set::remember_unit_header(
            &header.kv,
            request.catalog,
            header.latest.clone(),
            header.schema_version,
        );
        Ok(Self {
            kv: header.kv,
            trx: header.trx,
            catalog: request.catalog,
            latest: header.latest,
            snapshot,
            file_id_watermark: header.file_id_watermark,
            used_file_ids: RefCell::default(),
            has_staged_changes: Cell::new(false),
            response: RefCell::default(),
        })
    }

    pub(crate) fn require_latest(&self) -> CatalogResult<&SnapshotRow> {
        self.latest
            .as_ref()
            .ok_or(CatalogError::NotFound("catalog snapshot"))
    }

    /// Keeps `response` with the receipt, for a caller that repeats a request
    /// because it never saw the first answer.
    pub(crate) fn record_response(&self, response: Vec<u8>) {
        self.response.replace(response);
    }

    /// Records that this unit has something to publish.
    pub(crate) fn mark_changed(&self) {
        self.has_staged_changes.set(true);
    }

    /// Claims the proposed file ids. An id that the catalog or this unit has
    /// already used is replaced; every other id stays as the caller chose it.
    pub(crate) fn claim_file_ids(&self, proposed: &[u64]) -> CatalogResult<BTreeMap<u64, u64>> {
        let mut used = self.used_file_ids.borrow_mut();
        let highest = proposed
            .iter()
            .copied()
            .chain(self.file_id_watermark)
            .chain(used.last().copied())
            .max();
        let mut next_free = highest;
        let mut claimed = BTreeMap::new();
        for id in proposed {
            let is_taken =
                self.file_id_watermark.is_some_and(|last| *id <= last) || used.contains(id);
            let id_to_use = if is_taken {
                let free = next_free
                    .map_or(Some(0), |last| last.checked_add(1))
                    .ok_or_else(|| {
                        CatalogError::InvalidMutation("file ID range overflow".to_owned())
                    })?;
                next_free = Some(free);
                free
            } else {
                *id
            };
            used.insert(id_to_use);
            claimed.insert(*id, id_to_use);
        }
        Ok(claimed)
    }

    fn commit(self, receipt_id: CommitAttemptId) -> Result<CatalogOrderId, UnitFailure> {
        let Self {
            kv,
            trx,
            catalog,
            mut snapshot,
            response,
            ..
        } = self;
        crate::snapshot_changes::stage_long_changes(&kv, &trx, catalog, &mut snapshot)
            .map_err(classify_unit_error)?;
        stage_snapshot(&kv, &trx, catalog, &snapshot).map_err(classify_unit_error)?;
        stage_receipt(&kv, &trx, catalog, receipt_id, &response.into_inner())
            .map_err(classify_unit_error)?;
        reject_oversized_transaction(&trx).map_err(classify_unit_error)?;
        let versionstamp = trx.get_versionstamp();
        commit_transaction(trx, snapshot.sequence).map_err(|error| {
            let is_unknown =
                classify_fdb_commit_error(error) == FoundationDbErrorClass::MaybeCommitted;
            let error = map_fdb_commit_error(error);
            if is_unknown {
                UnitFailure::Unknown(error)
            } else {
                classify_unit_error(error)
            }
        })?;
        wait_for_fdb("wait.fdb.versionstamp", versionstamp)
            .map_err(map_fdb_error)
            .and_then(|stamp| committed_order(stamp.deref()))
            .map_err(UnitFailure::Unknown)
    }
}

fn stage_receipt(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    receipt_id: CommitAttemptId,
    response: &[u8],
) -> CatalogResult<()> {
    let mut value = CommitAttemptRow::new(receipt_id, incomplete_order()).encode();
    value.extend_from_slice(response);
    trx.atomic_op(
        &kv.namespaced_key(&commit_attempt_key(catalog, receipt_id)),
        &versionstamped_value(&value, CommitAttemptRow::COMMIT_ORDER_BYTES_OFFSET)?,
        MutationType::SetVersionstampedValue,
    );
    Ok(())
}

fn reject_oversized_transaction(trx: &foundationdb::Transaction) -> CatalogResult<()> {
    let approximate_size =
        wait_for_fdb("wait.fdb.size", trx.get_approximate_size()).map_err(map_fdb_error)?;
    let limit = FdbOrderedCatalogKv::MAX_COMMIT_BYTES;
    if usize::try_from(approximate_size).is_ok_and(|size| size <= limit) {
        return Ok(());
    }
    Err(CatalogError::InvalidMutation(format!(
        "staged foundationdb commit is {approximate_size} bytes, over {limit} byte limit; run \
         ducklake_flush_inlined_data first if the statement changes many inlined rows, or split \
         the transaction"
    )))
}

fn classify_unit_error(error: CatalogError) -> UnitFailure {
    match &error {
        // The unit's one read version expired, or a read failed for a
        // transient reason. Nothing was sent to commit.
        CatalogError::FoundationDb { class, .. }
        | CatalogError::FoundationDbRetryExhausted { class, .. }
            if *class != FoundationDbErrorClass::NonRetryable =>
        {
            UnitFailure::NotCommitted(error)
        }
        _ => UnitFailure::Rejected(error),
    }
}

fn exhausted_commit_error(
    error: CatalogError,
    is_unresolved: bool,
    receipt_id: CommitAttemptId,
) -> CatalogError {
    if is_unresolved {
        return CatalogError::CommitOutcomeUnknown {
            attempt_id: Some(receipt_id),
            message: error.to_string(),
        };
    }
    match error {
        CatalogError::FoundationDb {
            code,
            message,
            class,
        } => CatalogError::FoundationDbRetryExhausted {
            operation: "catalog commit",
            attempts: MAX_COMMIT_ATTEMPTS,
            code,
            message,
            class,
        },
        other => other,
    }
}

fn retry_delay(attempt_index: usize) -> Duration {
    let ceiling = FIRST_RETRY_DELAY_MICROS << attempt_index.min(6);
    Duration::from_micros(ceiling / 2 + random_u64() % (ceiling / 2))
}

fn random_receipt_id() -> CommitAttemptId {
    CommitAttemptId((u128::from(random_u64()) << 64) | u128::from(random_u64()))
}

fn random_u64() -> u64 {
    // RandomState draws its keys from the operating system.
    RandomState::new().hash_one(Instant::now())
}

fn decode_file_id_watermark(value: &[u8]) -> CatalogResult<u64> {
    value
        .try_into()
        .map(u64::from_be_bytes)
        .map_err(|_| CatalogError::Decode("file ID watermark must be 8 bytes".to_owned()))
}

#[cfg(debug_assertions)]
static LAST_COMMIT_UNKNOWN_INJECTION: Mutex<Option<String>> = Mutex::new(None);

fn commit_transaction(
    transaction: foundationdb::Transaction,
    sequence: RawSnapshotSequence,
) -> Result<(), foundationdb::FdbError> {
    #[cfg(test)]
    crate::snapshot_fence::snapshot_fence_tests::invoke_before_commit();
    inject_commit_unknown("before", sequence)?;
    crate::fdb_runtime::record_transaction_usage(&transaction);
    crate::fdb_runtime::wait_for_fdb("wait.fdb.commit", transaction.commit())
        .map(|_| ())
        .map_err(|error| *error)?;
    inject_commit_unknown("after", sequence)
}

#[cfg(debug_assertions)]
fn inject_commit_unknown(
    stage: &str,
    sequence: RawSnapshotSequence,
) -> Result<(), foundationdb::FdbError> {
    let Ok(request) = std::env::var("AUX_DUCKLAKE_TEST_FDB_COMMIT_UNKNOWN_ONCE") else {
        return Ok(());
    };
    let Some((requested_stage, requested_attempt)) = request.split_once(':') else {
        return Ok(());
    };
    let receipt = std::env::var_os("AUX_DUCKLAKE_TEST_FDB_COMMIT_UNKNOWN_RECEIPT");
    let matches_attempt = if requested_attempt == "any" {
        // The caller arms this receipt after schema setup, so startup commits
        // cannot consume the fault intended for the first data mutation.
        receipt.as_ref().is_some_and(|path| {
            std::fs::read_to_string(path).is_ok_and(|contents| contents == "armed")
        })
    } else {
        requested_attempt.parse::<u64>().ok() == Some(sequence.0)
    };
    if requested_stage != stage || !matches_attempt {
        return Ok(());
    }
    let Ok(mut last_request) = LAST_COMMIT_UNKNOWN_INJECTION.lock() else {
        return Ok(());
    };
    if last_request.as_ref() == Some(&request) {
        return Ok(());
    }
    if let Some(path) = receipt
        && std::fs::write(path, format!("{stage}:{}", sequence.0)).is_err()
    {
        return Ok(());
    }
    *last_request = Some(request);
    Err(foundationdb::FdbError::from_code(1021))
}

#[cfg(not(debug_assertions))]
const fn inject_commit_unknown(
    _stage: &str,
    _sequence: RawSnapshotSequence,
) -> Result<(), foundationdb::FdbError> {
    Ok(())
}
