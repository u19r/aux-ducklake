use std::collections::BTreeSet;

use super::inline_tables::{InlineTableChunkRow, record_inline_tables_stage};
use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, OrderedCatalogKv, RangeDirection,
    SchemaId, TableId,
    file_history::{
        FileHistory, decode_reclaimed, reclaimed_history_key, reject_rows_removed_through,
        removed_rows_key,
    },
    keys::{KeyFamily, family_prefix},
    kv::CatalogReadRange,
    runtime_metrics::RuntimeMetricStage,
};

/// The flushes of one inline table that a read applies. A flushed row is in a
/// data file for every snapshot, so no snapshot reads it here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InlineTableEndOrders {
    history: FileHistory,
    watermarks: Vec<InlineFlushWatermark>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct InlineFlushWatermark {
    max_begin_order: CatalogOrderId,
    end_order: CatalogOrderId,
}

impl InlineTableEndOrders {
    /// The flush that moved this chunk to a data file.
    pub(crate) fn flush_order(&self, row: &InlineTableChunkRow) -> Option<CatalogOrderId> {
        row.validity
            .end_order
            .filter(|order| self.history.includes(*order))
            .or_else(|| self.end_order_for(row.validity.begin_order))
    }

    /// The only flush of the rows that began at `begin_order`. It left inline
    /// the rows that its own commit deleted, until the next flush.
    pub(crate) fn only_flush_of(&self, begin_order: CatalogOrderId) -> Option<CatalogOrderId> {
        let mut flushes = self
            .watermarks
            .iter()
            .filter(|watermark| begin_order <= watermark.max_begin_order)
            .map(|watermark| watermark.end_order)
            .collect::<BTreeSet<_>>()
            .into_iter();
        let first = flushes.next();
        first.filter(|_| flushes.next().is_none())
    }

    pub(crate) fn first_flush_after(&self, order: CatalogOrderId) -> Option<CatalogOrderId> {
        self.flush_orders().find(|flush_order| *flush_order > order)
    }

    pub(crate) fn flush_orders(&self) -> impl Iterator<Item = CatalogOrderId> {
        self.watermarks
            .iter()
            .map(|watermark| watermark.end_order)
            .collect::<BTreeSet<_>>()
            .into_iter()
    }

    /// Earliest flush that covers a chunk beginning at `begin_order`.
    pub(crate) fn end_order_for(&self, begin_order: CatalogOrderId) -> Option<CatalogOrderId> {
        self.watermarks
            .iter()
            .filter(|watermark| begin_order <= watermark.max_begin_order)
            .map(|watermark| watermark.end_order)
            .min()
    }
}

pub(crate) fn inline_table_end_orders_at(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    schema_id: SchemaId,
    snapshot_order: CatalogOrderId,
) -> CatalogResult<InlineTableEndOrders> {
    let started = RuntimeMetricStage::start();
    let history = FileHistory::load(kv, catalog, snapshot_order)?;
    let watermark_family = family_prefix(catalog, KeyFamily::InlineFlushWatermark);
    let mut watermark_prefix = watermark_family.clone();
    watermark_prefix.extend_from_slice(&table_id.0.to_be_bytes());
    watermark_prefix.push(b'/');
    let mut reads = kv.read_set(
        &[
            reclaimed_history_key(catalog, table_id),
            removed_rows_key(catalog, table_id),
        ],
        &[CatalogReadRange::of_prefix(&watermark_prefix)],
    )?;
    let [reclaimed, removed] = reads.values.as_slice() else {
        return Err(CatalogError::Backend(
            "inline history batch has wrong key count".to_owned(),
        ));
    };
    history.reject_reclaimed_order(table_id, decode_reclaimed(reclaimed.as_deref())?)?;
    let removed = decode_reclaimed(removed.as_deref())?;
    reject_rows_removed_through(kv, catalog, table_id, snapshot_order, removed)?;
    let mut end_orders = InlineTableEndOrders {
        history,
        watermarks: Vec::new(),
    };
    for item in reads.ranges.pop().unwrap_or_default() {
        let Some((_table_id, end_order, marker_schema_id, max_begin_order)) =
            decode_inline_flush_watermark(&watermark_family, &item.key, snapshot_order)?
        else {
            continue;
        };
        if marker_schema_id == schema_id && history.includes(end_order) {
            end_orders.watermarks.push(InlineFlushWatermark {
                max_begin_order,
                end_order,
            });
        }
    }
    record_inline_tables_stage("method.inline_tables.inline_table_end_orders", started);
    Ok(end_orders)
}

/// Whether a flush of this inline table committed after `order`.
#[cfg(feature = "foundationdb")]
pub(crate) fn has_inline_flush_after(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    schema_id: SchemaId,
    order: CatalogOrderId,
) -> CatalogResult<bool> {
    let family = family_prefix(catalog, KeyFamily::InlineFlushWatermark);
    let mut table_prefix = family.clone();
    table_prefix.extend_from_slice(&table_id.0.to_be_bytes());
    table_prefix.push(b'/');
    let mut after_order = table_prefix.clone();
    after_order.extend_from_slice(&order.as_bytes());
    let later_flushes = kv.scan_range(
        &crate::keys::prefix_end(&after_order),
        &crate::keys::prefix_end(&table_prefix),
        RangeDirection::Forward,
        usize::MAX,
    )?;
    for item in later_flushes {
        if decode_inline_flush_watermark(&family, &item.key, order)?
            .is_some_and(|(_, _, flushed_schema_id, _)| flushed_schema_id == schema_id)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn inline_chunk_visible_at(
    row: &InlineTableChunkRow,
    end_orders: &InlineTableEndOrders,
    snapshot_order: CatalogOrderId,
) -> bool {
    row.validity.begin_order <= snapshot_order && end_orders.flush_order(row).is_none()
}

/// Decode one flush watermark key. The key tail is
/// `end_order / schema_id / max_begin_order`.
pub(crate) fn decode_inline_flush_watermark(
    prefix: &[u8],
    key: &[u8],
    snapshot_order: CatalogOrderId,
) -> CatalogResult<Option<(TableId, CatalogOrderId, SchemaId, CatalogOrderId)>> {
    let Some(tail) = key.strip_prefix(prefix) else {
        return Ok(None);
    };
    let expected_len = 8 + 1 + CatalogOrderId::LEN + 1 + 8 + 1 + CatalogOrderId::LEN;
    if tail.len() != expected_len || tail[8] != b'/' {
        return Ok(None);
    }
    let table_id = TableId(u64::from_be_bytes(tail[..8].try_into().map_err(|_| {
        CatalogError::InvalidKey("inline watermark table is truncated".to_owned())
    })?));
    let order_start = 9;
    let order_end = order_start + CatalogOrderId::LEN;
    if tail[order_end] != b'/' || tail[order_end + 1 + 8] != b'/' {
        return Ok(None);
    }
    let end_order = CatalogOrderId::from_bytes(
        snapshot_order.kind(),
        tail[order_start..order_end].try_into().map_err(|_| {
            CatalogError::InvalidKey("inline watermark order is truncated".to_owned())
        })?,
    );
    let schema_start = order_end + 1;
    let schema_id = SchemaId(u64::from_be_bytes(
        tail[schema_start..schema_start + 8]
            .try_into()
            .map_err(|_| {
                CatalogError::InvalidKey("inline watermark schema is truncated".to_owned())
            })?,
    ));
    let max_start = schema_start + 8 + 1;
    let max_begin_order = CatalogOrderId::from_bytes(
        snapshot_order.kind(),
        tail[max_start..].try_into().map_err(|_| {
            CatalogError::InvalidKey("inline watermark begin is truncated".to_owned())
        })?,
    );
    Ok(Some((table_id, end_order, schema_id, max_begin_order)))
}
