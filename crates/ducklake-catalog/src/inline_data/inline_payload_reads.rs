//! Reads the inline rows of a snapshot. A flush moves the rows of an inline
//! table to files, except those that its own commit deleted: they stay inline
//! for earlier snapshots until the next flush.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::{Bound, RangeInclusive},
};

use super::{
    inline_end_orders::{
        InlineTableEndOrders, inline_chunk_visible_at, inline_table_end_orders_at,
    },
    inline_group_orders::assemble_inline_payload,
    inline_tables::{
        InlineTableChunkRow, InlineTableFlush, decode_inline_table_item,
        inline_table_payload_prefix,
    },
};
use crate::{
    CatalogId, CatalogOrderId, CatalogResult, OrderedCatalogKv, RangeDirection, SchemaId, TableId,
    inline_change_feed::{inline_payload_rows, list_inline_row_deletions},
    keys::{inline_row_deletion_scan_end, inline_row_deletion_scan_start, prefix_end},
    kv::CatalogReadRange,
};

/// The rows inserted at `orders` that are inline for a read at their end, by
/// the order that inserted them.
pub(crate) fn inline_payloads_between(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
    schema_id: SchemaId,
    orders: RangeInclusive<CatalogOrderId>,
) -> CatalogResult<BTreeMap<CatalogOrderId, Vec<u8>>> {
    let (first_order, last_order) = orders.into_inner();
    let end_orders = inline_table_end_orders_at(kv, catalog, table_id, schema_id, last_order)?;
    let mut inline = BTreeMap::<CatalogOrderId, Vec<InlineTableChunkRow>>::new();
    let mut flushed_once = BTreeMap::<CatalogOrderId, Vec<InlineTableChunkRow>>::new();
    for item in kv.scan_range(
        &inline_table_payload_prefix(catalog, table_id, schema_id, first_order),
        &prefix_end(&inline_table_payload_prefix(
            catalog, table_id, schema_id, last_order,
        )),
        RangeDirection::Forward,
        usize::MAX,
    )? {
        let row = decode_inline_table_item(catalog, &item.key, &item.value)?;
        let begin_order = row.validity.begin_order;
        if inline_chunk_visible_at(&row, &end_orders, last_order) {
            inline.entry(begin_order).or_default().push(row);
        } else if end_orders.only_flush_of(begin_order).is_some() {
            flushed_once.entry(begin_order).or_default().push(row);
        }
    }
    let mut payloads = inline
        .into_iter()
        .map(|(order, chunks)| Ok((order, assemble_inline_payload(chunks)?)))
        .collect::<CatalogResult<BTreeMap<_, _>>>()?;
    let deletions = FlushDeletions::load(
        kv,
        catalog,
        (table_id, schema_id),
        flushed_once.keys().copied(),
        &end_orders,
    )?;
    if deletions.is_empty() {
        return Ok(payloads);
    }
    for (begin_order, chunks) in flushed_once {
        let Some(flush_order) = end_orders.only_flush_of(begin_order) else {
            continue;
        };
        let mut left_inline = Vec::new();
        for (row_id, row) in inline_payload_rows(&assemble_inline_payload(chunks)?)? {
            if deletions.end_version_at(row_id, begin_order, flush_order) {
                left_inline.extend(row);
                left_inline.push(b'\n');
            }
        }
        if !left_inline.is_empty() {
            payloads.insert(begin_order, left_inline);
        }
    }
    Ok(payloads)
}

/// The orders whose rows the next flush has to move although one covered them.
pub(super) fn orders_left_inline(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    flush: InlineTableFlush,
    flush_snapshot_order: CatalogOrderId,
    end_orders: &InlineTableEndOrders,
) -> CatalogResult<BTreeSet<CatalogOrderId>> {
    // A flush leaves rows inline only if its own commit deleted some.
    let deletions_of_flushes = end_orders
        .flush_orders()
        .map(|flush_order| {
            let (table_id, schema_id) = (flush.table_id, flush.schema_id);
            CatalogReadRange {
                start: inline_row_deletion_scan_start(catalog, table_id, schema_id, flush_order),
                end: inline_row_deletion_scan_end(catalog, table_id, schema_id, flush_order),
                direction: RangeDirection::Forward,
                limit: 1,
            }
        })
        .collect::<Vec<_>>();
    if kv
        .read_set(&[], &deletions_of_flushes)?
        .ranges
        .iter()
        .all(Vec::is_empty)
    {
        return Ok(BTreeSet::new());
    }
    let oldest = CatalogOrderId::from_bytes(flush_snapshot_order.kind(), [0; CatalogOrderId::LEN]);
    Ok(inline_payloads_between(
        kv,
        catalog,
        flush.table_id,
        flush.schema_id,
        oldest..=flush_snapshot_order,
    )?
    .into_keys()
    .filter(|begin_order| end_orders.only_flush_of(*begin_order).is_some())
    .collect())
}

/// The deletions of rows that one flush covers, if a flush deleted any itself.
struct FlushDeletions {
    orders_by_row: BTreeMap<u64, BTreeSet<CatalogOrderId>>,
}

impl FlushDeletions {
    fn load(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        (table_id, schema_id): (TableId, SchemaId),
        mut begin_orders: impl Iterator<Item = CatalogOrderId> + Clone,
        end_orders: &InlineTableEndOrders,
    ) -> CatalogResult<Self> {
        let mut last_deleting_flush = None;
        let flushes = begin_orders
            .clone()
            .filter_map(|begin_order| end_orders.only_flush_of(begin_order))
            .collect::<BTreeSet<_>>();
        for flush_order in flushes {
            let deletion = kv.scan_range(
                &inline_row_deletion_scan_start(catalog, table_id, schema_id, flush_order),
                &inline_row_deletion_scan_end(catalog, table_id, schema_id, flush_order),
                RangeDirection::Forward,
                1,
            )?;
            if !deletion.is_empty() {
                last_deleting_flush = Some(flush_order);
            }
        }
        let mut orders_by_row = BTreeMap::<u64, BTreeSet<CatalogOrderId>>::new();
        if let Some((first_order, last_order)) = begin_orders.next().zip(last_deleting_flush) {
            for deletion in list_inline_row_deletions(
                kv,
                catalog,
                table_id,
                schema_id,
                first_order,
                last_order,
            )? {
                orders_by_row
                    .entry(deletion.row_id)
                    .or_default()
                    .insert(deletion.order);
            }
        }
        Ok(Self { orders_by_row })
    }

    fn is_empty(&self) -> bool {
        self.orders_by_row.is_empty()
    }

    fn end_version_at(
        &self,
        row_id: u64,
        begin_order: CatalogOrderId,
        flush_order: CatalogOrderId,
    ) -> bool {
        self.orders_by_row.get(&row_id).is_some_and(|orders| {
            orders
                .range((Bound::Excluded(begin_order), Bound::Unbounded))
                .next()
                == Some(&flush_order)
        })
    }
}
