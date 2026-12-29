//! The change lists that are too long for a snapshot row, such as the one of a
//! transaction that creates thousands of tables.

use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, OrderedCatalogKv, RangeDirection,
    object_keys::conflict_fence_key,
};

const SCOPE: &[u8] = b"snapshot-changes/";

fn changes_prefix(catalog: CatalogId, order: CatalogOrderId) -> Vec<u8> {
    let mut key = conflict_fence_key(catalog, SCOPE);
    key.extend_from_slice(&order.as_bytes());
    key
}

/// Moves the change list of `snapshot` to entries of its own when it is long.
/// The snapshot row is stored three times and read by every transaction.
#[cfg(feature = "foundationdb")]
pub(crate) fn stage_long_changes(
    kv: &crate::FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    snapshot: &mut crate::SnapshotRow,
) -> CatalogResult<()> {
    const MAX_INLINE_BYTES: usize = 16_000;
    let Some(changes) = snapshot
        .changes_made
        .take_if(|changes| changes.len() > MAX_INLINE_BYTES)
    else {
        return Ok(());
    };
    let order_offset = conflict_fence_key(catalog, SCOPE).len();
    for (chunk, index) in changes
        .as_bytes()
        .chunks(crate::constants::MAX_VALUE_CHUNK_BYTES)
        .zip(0_u32..)
    {
        let mut key = changes_prefix(catalog, snapshot.order);
        key.extend_from_slice(&index.to_be_bytes());
        trx.atomic_op(
            &kv.versionstamped_key(&key, order_offset)?,
            chunk,
            foundationdb::options::MutationType::SetVersionstampedKey,
        );
    }
    snapshot.changes_stored_apart = true;
    Ok(())
}

pub(crate) fn load_long_changes(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    order: CatalogOrderId,
) -> CatalogResult<String> {
    let entries = kv.scan_prefix(
        &changes_prefix(catalog, order),
        RangeDirection::Forward,
        usize::MAX,
    )?;
    let changes = entries
        .into_iter()
        .flat_map(|item| item.value)
        .collect::<Vec<_>>();
    String::from_utf8(changes)
        .map_err(|error| CatalogError::Decode(format!("snapshot changes are not utf8: {error}")))
}
