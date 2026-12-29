//! Resolves commits to the snapshot ids that users see. Snapshot expiry keeps
//! these rows, because files and inline rows still name expired snapshots.

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, DuckLakeSnapshotId, OrderedCatalogKv,
    keys::snapshot_key, store::decode_snapshot_item,
};

pub(crate) type SnapshotIds = BTreeMap<CatalogOrderId, u64>;

/// The snapshot ids of the commits in `orders`. A commit that wrote no snapshot
/// has no entry.
pub(crate) fn snapshot_ids_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    orders: &BTreeSet<CatalogOrderId>,
) -> CatalogResult<SnapshotIds> {
    if orders.is_empty() {
        return Ok(SnapshotIds::new());
    }
    let keys = orders
        .iter()
        .map(|order| snapshot_key(catalog, *order))
        .collect::<Vec<_>>();
    let mut ids = SnapshotIds::new();
    for (key, value) in keys.iter().zip(kv.batch_get(&keys)?) {
        if let Some(value) = value {
            let row = decode_snapshot_item(catalog, key, &value)?;
            ids.insert(row.order, row.sequence.0);
        }
    }
    Ok(ids)
}

pub(crate) fn required_snapshot_id(ids: &SnapshotIds, order: CatalogOrderId) -> CatalogResult<u64> {
    ids.get(&order)
        .copied()
        .ok_or_else(|| CatalogError::Decode(format!("snapshot order {order} does not exist")))
}

pub fn public_snapshot_sequence_for_order(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    order: CatalogOrderId,
) -> CatalogResult<Option<DuckLakeSnapshotId>> {
    let key = snapshot_key(catalog, order);
    kv.get(&key)?
        .map(|value| {
            decode_snapshot_item(catalog, &key, &value)
                .map(|row| DuckLakeSnapshotId(row.sequence.0))
        })
        .transpose()
}
