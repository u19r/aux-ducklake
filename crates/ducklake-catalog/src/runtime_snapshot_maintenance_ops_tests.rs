use super::{commit_changes, commit_with_retries};
use crate::{
    CatalogError, CatalogId, FakeOrderedCatalogKv, FoundationDbErrorClass, KvBatch,
    MetadataSettingRow, RawSnapshotSequence, SnapshotRow, initialize_catalog_if_absent,
    list_metadata_settings, list_snapshots,
    metadata_settings::MetadataSettingChange,
    snapshot_expiry::{SnapshotRange, parse_snapshot_ranges},
    store::stage_snapshot,
};

const CATALOG: CatalogId = CatalogId(1);

fn catalog_with_snapshots(count: u64) -> FakeOrderedCatalogKv {
    let mut kv = FakeOrderedCatalogKv::new();
    initialize_catalog_if_absent(&mut kv, CATALOG).unwrap();
    let first = crate::latest_snapshot(&kv, CATALOG).unwrap().unwrap();
    for sequence in first.sequence.0 + 1..=count {
        let mut batch = KvBatch::new();
        let order = kv.generated_order_id();
        let row = SnapshotRow::new(order, RawSnapshotSequence(sequence));
        stage_snapshot(&mut batch, CATALOG, &row);
        kv.commit(batch).unwrap();
    }
    kv
}

fn option() -> [MetadataSettingChange; 1] {
    [MetadataSettingChange::Set(MetadataSettingRow::global(
        "target_file_size",
        "10",
    ))]
}

fn expire_with_option(
    kv: &mut FakeOrderedCatalogKv,
    ranges: &[SnapshotRange],
) -> crate::CatalogResult<usize> {
    commit_changes(kv, CATALOG, ranges, &option())
}

#[test]
fn given_expired_snapshots_and_an_option_when_committed_then_both_take_effect() {
    let mut kv = catalog_with_snapshots(6);
    let ranges = parse_snapshot_ranges("2-3,5").unwrap();

    assert_eq!(expire_with_option(&mut kv, &ranges).unwrap(), 3);

    let left = list_snapshots(&kv, CATALOG).unwrap();
    let left = left.iter().map(|row| row.sequence.0).collect::<Vec<_>>();
    assert!(left.ends_with(&[4, 6]) && !left.contains(&2), "{left:?}");
    assert_eq!(list_metadata_settings(&kv, CATALOG).unwrap().len(), 1);
}

#[test]
fn given_an_expiry_that_is_refused_when_committed_then_the_option_is_not_stored() {
    let mut kv = catalog_with_snapshots(6);
    let ranges = parse_snapshot_ranges("2-6").unwrap();

    let error = expire_with_option(&mut kv, &ranges).unwrap_err();

    assert!(error.to_string().contains("cannot expire latest snapshot"));
    assert!(list_metadata_settings(&kv, CATALOG).unwrap().is_empty());
}

fn commit_error(class: FoundationDbErrorClass) -> CatalogError {
    CatalogError::FoundationDb {
        code: 1021,
        message: "commit failed".to_owned(),
        class,
    }
}

#[test]
fn given_a_commit_whose_reply_was_lost_when_no_retry_succeeds_then_the_outcome_is_unknown() {
    let mut classes = vec![FoundationDbErrorClass::MaybeCommitted];

    let error = commit_with_retries(|| -> crate::CatalogResult<()> {
        Err(commit_error(
            classes
                .pop()
                .unwrap_or(FoundationDbErrorClass::RetryableNotCommitted),
        ))
    })
    .unwrap_err();

    assert!(
        error.to_string().contains("commit_outcome_unknown"),
        "{error}"
    );
}

#[test]
fn given_commits_that_never_reached_the_cluster_when_retries_run_out_then_it_failed() {
    let failure = commit_error(FoundationDbErrorClass::RetryableNotCommitted);

    let error =
        commit_with_retries(|| -> crate::CatalogResult<()> { Err(failure.clone()) }).unwrap_err();

    assert_eq!(error, failure);
}
