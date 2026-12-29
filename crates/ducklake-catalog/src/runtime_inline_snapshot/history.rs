use std::collections::BTreeMap;

use super::accumulator::{InlineCurrentAccumulator, insert_payload_chunks};
use crate::{
    CatalogId, CatalogOrderId, CatalogResult, OrderedCatalogKv, RangeDirection, RangeItem,
    SchemaId, TableId,
    inline_change_feed::InlineRowDeletion,
    inline_data::{
        InlineTableChunkRow, decode_inline_flush_watermark, decode_inline_table_item,
        inline_table_payload_prefix, inline_table_prefix,
    },
    keys::{
        KeyFamily, family_prefix, inline_row_deletion_prefix, inline_row_deletion_scan_end,
        prefix_end,
    },
    kv::CatalogReadRange,
};

/// The commits that changed one inline table, up to a snapshot.
#[derive(Clone, Copy)]
pub(super) struct InlineHistoryRequest {
    pub(super) catalog: CatalogId,
    pub(super) table: TableId,
    pub(super) schema: SchemaId,
    pub(super) snapshot: CatalogOrderId,
}

impl InlineHistoryRequest {
    /// The payloads and the deletions of the commits after `start`.
    pub(super) fn ranges_after(&self, start: Option<CatalogOrderId>) -> [CatalogReadRange; 2] {
        let Self {
            catalog,
            table,
            schema,
            snapshot,
        } = *self;
        let payloads_through =
            |order| prefix_end(&inline_table_payload_prefix(catalog, table, schema, order));
        let deletions_through = |order| inline_row_deletion_scan_end(catalog, table, schema, order);
        let range = |start, end| CatalogReadRange {
            start,
            end,
            direction: RangeDirection::Forward,
            limit: usize::MAX,
        };
        [
            range(
                start.map_or_else(
                    || inline_table_prefix(catalog, table, schema),
                    payloads_through,
                ),
                payloads_through(snapshot),
            ),
            range(
                start.map_or_else(
                    || inline_row_deletion_prefix(catalog, table, schema),
                    deletions_through,
                ),
                deletions_through(snapshot),
            ),
        ]
    }

    /// Applies the commits in their order. A commit's deletions come before
    /// its insertions, because an update deletes a row and inserts it again.
    pub(super) fn fold(
        &self,
        payloads: &[RangeItem],
        deletions: &[RangeItem],
        accumulator: &mut InlineCurrentAccumulator,
    ) -> CatalogResult<()> {
        let chunks = payloads
            .iter()
            .map(|item| decode_inline_table_item(self.catalog, &item.key, &item.value))
            .collect::<CatalogResult<Vec<InlineTableChunkRow>>>()?;
        let prefix = inline_row_deletion_prefix(self.catalog, self.table, self.schema);
        let mut deletions = deletions
            .iter()
            .map(|item| InlineRowDeletion::decode(&prefix, item, self.snapshot.kind()))
            .collect::<CatalogResult<Vec<_>>>()?
            .into_iter()
            .peekable();
        for commit in
            chunks.chunk_by(|left, right| left.validity.begin_order == right.validity.begin_order)
        {
            let order = commit[0].validity.begin_order;
            while let Some(deletion) = deletions.next_if(|deletion| deletion.order <= order) {
                remove_deleted_rows(deletion, accumulator);
            }
            insert_payload_chunks(commit, accumulator)?;
        }
        for deletion in deletions {
            remove_deleted_rows(deletion, accumulator);
        }
        Ok(())
    }
}

fn remove_deleted_rows(deletion: InlineRowDeletion, accumulator: &mut InlineCurrentAccumulator) {
    for row_id in deletion.runs.into_iter().flatten() {
        accumulator.remove_deleted(row_id, deletion.order);
    }
}

pub(crate) fn inline_flush_watermark_table_prefix(catalog: CatalogId, table: TableId) -> Vec<u8> {
    let mut prefix = family_prefix(catalog, KeyFamily::InlineFlushWatermark);
    prefix.extend_from_slice(&table.0.to_be_bytes());
    prefix.push(b'/');
    prefix
}

/// The newest commit of each inline table whose rows a flush up to `snapshot`
/// moved to data files, together with the rows of all commits before it.
pub(super) fn load_flush_frontiers(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table: TableId,
    snapshot: CatalogOrderId,
) -> CatalogResult<BTreeMap<SchemaId, CatalogOrderId>> {
    let family = family_prefix(catalog, KeyFamily::InlineFlushWatermark);
    let prefix = inline_flush_watermark_table_prefix(catalog, table);
    let mut through_snapshot = prefix.clone();
    through_snapshot.extend_from_slice(&snapshot.as_bytes());
    let mut frontiers = BTreeMap::new();
    for item in kv.scan_range(
        &prefix,
        &prefix_end(&through_snapshot),
        RangeDirection::Forward,
        usize::MAX,
    )? {
        if let Some((_, _, schema, max_begin_order)) =
            decode_inline_flush_watermark(&family, &item.key, snapshot)?
        {
            frontiers
                .entry(schema)
                .and_modify(|frontier: &mut CatalogOrderId| {
                    *frontier = (*frontier).max(max_begin_order);
                })
                .or_insert(max_begin_order);
        }
    }
    Ok(frontiers)
}
