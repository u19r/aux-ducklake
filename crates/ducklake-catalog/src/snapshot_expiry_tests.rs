use super::{ExpiryHistory, SnapshotExpiry, is_expired};
use crate::{
    CatalogId, CatalogOrderId, FakeOrderedCatalogKv, KvBatch, RawSnapshotSequence, SnapshotRow,
    store::stage_snapshot,
};

const CATALOG: CatalogId = CatalogId(1);

fn catalog_with_snapshots(count: u64) -> FakeOrderedCatalogKv {
    let mut kv = FakeOrderedCatalogKv::new();
    for sequence in 1..=count {
        let mut batch = KvBatch::new();
        let row = SnapshotRow::new(order(sequence), RawSnapshotSequence(sequence));
        stage_snapshot(&mut batch, CATALOG, &row);
        kv.commit(batch).unwrap();
    }
    kv
}

fn order(sequence: u64) -> CatalogOrderId {
    CatalogOrderId::uuid_v7(sequence.into())
}

fn plan(kv: &FakeOrderedCatalogKv, sequences: &[u64]) -> SnapshotExpiry {
    let sequences = sequences
        .iter()
        .copied()
        .map(|sequence| RawSnapshotSequence(sequence)..=RawSnapshotSequence(sequence))
        .collect::<Vec<_>>();
    SnapshotExpiry::plan(kv, CATALOG, &sequences).unwrap()
}

fn expire(kv: &mut FakeOrderedCatalogKv, sequences: &[u64]) -> usize {
    let expiry = plan(kv, sequences);
    let count = expiry.snapshots.len();
    kv.commit(expiry.into_batch(CATALOG)).unwrap();
    count
}

#[test]
fn given_gaps_between_expired_snapshots_when_checking_then_only_expired_ones_match() {
    let mut kv = catalog_with_snapshots(8);
    expire(&mut kv, &[2, 3, 5]);

    let expired = (1..=8)
        .filter(|sequence| is_expired(&kv, CATALOG, order(*sequence)).unwrap())
        .collect::<Vec<_>>();

    assert_eq!(expired, vec![2, 3, 5]);
}

#[test]
fn given_expired_snapshot_when_expiring_it_again_then_its_expiry_time_stays() {
    let mut kv = catalog_with_snapshots(4);
    expire(&mut kv, &[2]);
    let first = ExpiryHistory::load(&kv, CATALOG)
        .unwrap()
        .last_expiry_between(order(2), order(3));
    std::thread::sleep(std::time::Duration::from_millis(2));

    assert_eq!(expire(&mut kv, &[1, 2]), 1);

    let history = ExpiryHistory::load(&kv, CATALOG).unwrap();
    assert!(first.is_some());
    assert_eq!(history.last_expiry_between(order(2), order(3)), first);
}

#[test]
fn given_file_window_when_later_snapshot_of_it_expires_then_window_ends_with_that_expiry() {
    let mut kv = catalog_with_snapshots(6);
    expire(&mut kv, &[1]);
    std::thread::sleep(std::time::Duration::from_millis(2));
    expire(&mut kv, &[2]);

    let history = ExpiryHistory::load(&kv, CATALOG).unwrap();
    let only_first = history.last_expiry_between(order(1), order(2)).unwrap();
    let both = history.last_expiry_between(order(1), order(3)).unwrap();

    assert!(both > only_first);
    assert_eq!(history.last_expiry_between(order(3), order(6)), None);
}

#[test]
fn given_two_planned_expiries_when_both_commit_then_the_second_conflicts() {
    let mut kv = catalog_with_snapshots(4);
    let first = plan(&kv, &[1]);
    let second = plan(&kv, &[1, 2]);

    kv.commit(first.into_batch(CATALOG)).unwrap();

    assert!(kv.commit(second.into_batch(CATALOG)).is_err());
}

#[test]
fn given_latest_snapshot_when_expiring_it_then_it_is_rejected() {
    let kv = catalog_with_snapshots(3);

    assert!(
        SnapshotExpiry::plan(
            &kv,
            CATALOG,
            &[RawSnapshotSequence(3)..=RawSnapshotSequence(3)]
        )
        .is_err()
    );
}

#[test]
fn given_thousands_of_consecutive_snapshots_when_expired_then_the_commit_stays_small() {
    let mut kv = catalog_with_snapshots(5_000);
    let all_but_latest = [RawSnapshotSequence(1)..=RawSnapshotSequence(4_999)];

    let expiry = SnapshotExpiry::plan(&kv, CATALOG, &all_but_latest).unwrap();
    assert_eq!(expiry.snapshots.len(), 4_999);
    let batch = expiry.into_batch(CATALOG);

    assert!(batch.estimated_mutation_bytes() < 1_000);
    kv.commit(batch).unwrap();
    assert!(is_expired(&kv, CATALOG, order(4_999)).unwrap());
    assert!(!is_expired(&kv, CATALOG, order(5_000)).unwrap());
}

#[test]
fn given_overlapping_ranges_around_an_expired_snapshot_when_expired_then_runs_do_not_overlap() {
    let mut kv = catalog_with_snapshots(9);
    expire(&mut kv, &[4]);
    let ranges = super::parse_snapshot_ranges("2-6,3-7").unwrap();

    let expiry = SnapshotExpiry::plan(&kv, CATALOG, &ranges).unwrap();

    let expired = expiry.snapshots.iter().map(|row| row.sequence.0);
    assert_eq!(expired.collect::<Vec<_>>(), [2, 3, 5, 6, 7]);
    assert_eq!(expiry.runs.len(), 2);
}

#[test]
fn given_more_separate_runs_than_one_transaction_holds_when_planned_then_it_is_refused() {
    let count = 2 * super::MAX_RUNS as u64 + 3;
    let kv = catalog_with_snapshots(count);
    let every_other = (1..count)
        .step_by(2)
        .map(|sequence| RawSnapshotSequence(sequence)..=RawSnapshotSequence(sequence))
        .collect::<Vec<_>>();

    let error = SnapshotExpiry::plan(&kv, CATALOG, &every_other)
        .err()
        .unwrap();

    assert!(error.to_string().contains("separate runs"), "{error}");
}
