//! Merges and inline flushes replace how earlier snapshots store their rows. A
//! read applies the ones that its transaction can see, so that each of its
//! requests finds every row exactly once.

use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, DataFileRow, OrderedCatalogKv, TableId,
    rows::{decode_stored_order, encode_stored_order},
    snapshot_expiry::is_expired,
    store::{active_runtime_read_context_id, latest_snapshot, pinned_read_version},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct FileHistory {
    /// The newest commit that the transaction sees, or all of them.
    through: Option<CatalogOrderId>,
}

impl FileHistory {
    pub(crate) const COMPLETE: Self = Self { through: None };

    /// The history that a read at `snapshot_order` applies. A commit attempt
    /// has no read context and applies all of it.
    pub(crate) fn load(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        snapshot_order: CatalogOrderId,
    ) -> CatalogResult<Self> {
        if active_runtime_read_context_id().is_none() {
            return Ok(Self::COMPLETE);
        }
        Ok(Self {
            through: latest_snapshot(kv, catalog)?.map(|latest| latest.order.max(snapshot_order)),
        })
    }

    pub(crate) fn includes(self, order: CatalogOrderId) -> bool {
        self.through.is_none_or(|through| order <= through)
    }

    /// Whether this file, rather than the files that it replaced or that
    /// replaced it, stores its rows.
    pub(crate) fn stores_rows(self, row: &DataFileRow) -> bool {
        self.has_published(row)
            && !(row.replaced && row.validity.end_order.is_some_and(|end| self.includes(end)))
    }

    pub(crate) fn is_visible_at(self, row: &DataFileRow, snapshot_order: CatalogOrderId) -> bool {
        if !self.stores_rows(row) {
            return false;
        }
        if row.replaced {
            return row.validity.begin_order <= snapshot_order;
        }
        row.validity.is_visible_at(snapshot_order)
    }

    fn has_published(self, row: &DataFileRow) -> bool {
        row.published_order.is_none_or(|order| self.includes(order))
    }

    /// Fails when the cleanup removed files that this transaction still needs.
    pub(crate) fn reject_reclaimed<'a>(
        self,
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        table_id: TableId,
        rows: impl IntoIterator<Item = &'a DataFileRow>,
    ) -> CatalogResult<()> {
        if rows.into_iter().all(|row| self.has_published(row)) {
            return Ok(());
        }
        self.reject_reclaimed_rows(kv, catalog, table_id)
    }

    /// Fails when the cleanup removed anything that this transaction can still
    /// read from the table. Call it after the read, or at its read version.
    pub(crate) fn reject_reclaimed_rows(
        self,
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        table_id: TableId,
    ) -> CatalogResult<()> {
        let value = kv.get(&reclaimed_history_key(catalog, table_id))?;
        self.reject_reclaimed_order(table_id, decode_reclaimed(value.as_deref())?)
    }

    /// As `reject_reclaimed_rows`, for a read that fetched the value itself.
    pub(crate) fn reject_reclaimed_order(
        self,
        table_id: TableId,
        reclaimed: Option<CatalogOrderId>,
    ) -> CatalogResult<()> {
        if reclaimed.is_some_and(|order| !self.includes(order)) {
            return Err(CatalogError::RowsCleanedUp(format!(
                "rows that this transaction reads from table {} were moved and cleaned up; start a new transaction",
                table_id.0
            )));
        }
        Ok(())
    }
}

/// Fails when a change feed from `start_order` can lack rows because a cleanup
/// ran after this transaction chose its snapshot. A new transaction reads what
/// is left of expired snapshots instead. Call it after the read, or at its read
/// version.
pub(crate) fn reject_rows_removed_since_pin(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    start_order: CatalogOrderId,
) -> CatalogResult<()> {
    let Some(pinned_version) = pinned_read_version(kv, catalog)? else {
        return Ok(());
    };
    let values = kv.batch_get(&[
        last_removal_key(catalog, table_id),
        removed_rows_key(catalog, table_id),
        reclaimed_history_key(catalog, table_id),
    ])?;
    let [last_removal, ends @ ..] = values.as_slice() else {
        return Ok(());
    };
    let Some(last_removal) = last_removal else {
        return Ok(());
    };
    if decode_removal_version(last_removal)? <= pinned_version {
        return Ok(());
    }
    for end in ends {
        if decode_reclaimed(end.as_deref())?.is_some_and(|end| end >= start_order) {
            return Err(CatalogError::RowsCleanedUp(format!(
                "changes that this transaction reads from table {} were cleaned up; start a new transaction",
                table_id.0
            )));
        }
    }
    Ok(())
}

fn decode_removal_version(value: &[u8]) -> CatalogResult<i64> {
    value
        .first_chunk::<8>()
        .map(|version| i64::from_be_bytes(*version))
        .ok_or_else(|| CatalogError::Decode("removal version is truncated".to_owned()))
}

/// Fails when a read at `snapshot_order` can lack rows because the snapshot
/// expired and the cleanup removed their files or inline copies. Call it after
/// the read, or at its read version.
pub(crate) fn reject_removed_rows(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    snapshot_order: CatalogOrderId,
) -> CatalogResult<()> {
    let removed = newest_reclaimed(kv, &removed_rows_key(catalog, table_id))?;
    reject_rows_removed_through(kv, catalog, table_id, snapshot_order, removed)
}

/// As `reject_removed_rows`, for a read that fetched the value itself.
pub(crate) fn reject_rows_removed_through(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    snapshot_order: CatalogOrderId,
    removed: Option<CatalogOrderId>,
) -> CatalogResult<()> {
    if removed.is_some_and(|end_order| end_order > snapshot_order)
        && is_expired(kv, catalog, snapshot_order)?
    {
        return Err(CatalogError::RowsCleanedUp(format!(
            "the snapshot that this transaction reads from table {} expired and its rows were cleaned up; start a new transaction",
            table_id.0
        )));
    }
    Ok(())
}

fn newest_reclaimed(
    kv: &impl OrderedCatalogKv,
    key: &[u8],
) -> CatalogResult<Option<CatalogOrderId>> {
    decode_reclaimed(kv.get(key)?.as_deref())
}

pub(crate) fn decode_reclaimed(value: Option<&[u8]>) -> CatalogResult<Option<CatalogOrderId>> {
    value
        .map(|value| decode_stored_order(value, "reclaimed file history"))
        .transpose()
}

/// Whether the cleanup removed the sources of a merge or flush that committed
/// after `order`, together with the entries that record what it moved.
pub(crate) fn has_reclaimed_after(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    order: CatalogOrderId,
) -> CatalogResult<bool> {
    Ok(
        newest_reclaimed(kv, &reclaimed_history_key(catalog, table_id))?
            .is_some_and(|reclaimed| reclaimed > order),
    )
}

/// Holds the newest merge or flush whose sources the cleanup removed.
pub(crate) fn reclaimed_history_key(catalog: CatalogId, table_id: TableId) -> Vec<u8> {
    let mut scope = b"reclaimed-file-history/".to_vec();
    scope.extend_from_slice(&table_id.0.to_be_bytes());
    crate::object_keys::conflict_fence_key(catalog, &scope)
}

/// Holds the newest end of the files and inline rows that the cleanup removed
/// after the snapshots that used them expired.
pub(crate) fn removed_rows_key(catalog: CatalogId, table_id: TableId) -> Vec<u8> {
    let mut scope = b"removed-rows/".to_vec();
    scope.extend_from_slice(&table_id.0.to_be_bytes());
    crate::object_keys::conflict_fence_key(catalog, &scope)
}

/// Holds the versionstamp of the last cleanup that removed rows of the table.
pub(crate) fn last_removal_key(catalog: CatalogId, table_id: TableId) -> Vec<u8> {
    let mut scope = b"last-removal/".to_vec();
    scope.extend_from_slice(&table_id.0.to_be_bytes());
    crate::object_keys::conflict_fence_key(catalog, &scope)
}

/// The key that records the removal of a data file, and the end to record.
pub(crate) fn reclaimed_history_entry(
    catalog: CatalogId,
    row: &DataFileRow,
) -> Option<(Vec<u8>, CatalogOrderId)> {
    let end_order = row.validity.end_order?;
    let key = if row.replaced {
        reclaimed_history_key(catalog, row.table_id)
    } else {
        removed_rows_key(catalog, row.table_id)
    };
    Some((key, end_order))
}

pub(crate) fn reclaimed_history_value(end_order: CatalogOrderId) -> Vec<u8> {
    let mut value = Vec::new();
    encode_stored_order(&mut value, end_order);
    value
}
