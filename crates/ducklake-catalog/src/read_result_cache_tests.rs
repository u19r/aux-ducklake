use super::{CatalogState, CurrentPayload, Scope, Visibility};
use crate::{
    CatalogCacheNamespace, CatalogId, CatalogOrderId, RawSnapshotSequence, SnapshotRow, TableId,
};

fn state(sequence: u64) -> CatalogState {
    CatalogState {
        namespace: CatalogCacheNamespace::process_local(1),
        catalog: CatalogId(1),
        latest: SnapshotRow::new(
            CatalogOrderId::fdb_versionstamp([sequence as u8; 10], 0),
            RawSnapshotSequence(sequence),
        ),
        maintenance: None,
        schema: Some(vec![3]),
        tables: [(TableId(7), vec![1])].into(),
    }
}

#[test]
fn given_only_another_table_changed_when_reading_a_table_then_the_result_is_shared() {
    let read = |sequence, payload: &str| {
        state(sequence).resolve_scope(Visibility::Table, payload.as_bytes())
    };
    let first = read(4, "snapshot_id=4\ntable_id=7\n");
    assert_eq!(first, read(5, "snapshot_id=5\ntable_id=7\n"));
    assert_eq!(first.0, Scope::Table(TableId(7), vec![1]));
}

#[test]
fn given_an_older_snapshot_or_an_unwatched_table_when_reading_then_every_commit_separates_results()
{
    for payload in [
        "snapshot_id=3\ntable_id=7\n",
        "snapshot_id=5\ntable_id=8\n",
        "table_id=7\ntable_id=8\n",
        "start_snapshot_id=5\ntable_id=7\n",
    ] {
        let state = state(5);
        assert_eq!(
            state.resolve_scope(Visibility::Table, payload.as_bytes()),
            (
                Scope::Catalog(state.latest.order),
                payload.as_bytes().to_vec()
            ),
        );
    }
}

#[test]
fn given_an_inline_table_name_when_parsing_then_its_table_is_found() {
    let payload = b"inlined_table_name=ducklake_inlined_data_7_2\nsnapshot_id=5\n";
    let current = CurrentPayload::parse(payload, &state(5).latest).unwrap();
    assert_eq!(current.table, Some(TableId(7)));
    assert_eq!(
        current.payload,
        b"inlined_table_name=ducklake_inlined_data_7_2\n"
    );
}
