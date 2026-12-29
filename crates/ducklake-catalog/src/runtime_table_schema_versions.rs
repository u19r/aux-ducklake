use std::collections::BTreeMap;

use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, DuckLakeSnapshotId, OrderedCatalogKv,
    TableId, schema_version_state::load_schema_version_at, table_store::list_table_rows_for_table,
};

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct TableSchemaVersions {
    pub(super) creation: Option<u64>,
    pub(super) last_change: Option<u64>,
}

impl TableSchemaVersions {
    pub(super) fn load(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        table_id: TableId,
        snapshot_id: DuckLakeSnapshotId,
    ) -> CatalogResult<Self> {
        let snapshot = crate::snapshot_by_raw_sequence(
            kv,
            catalog,
            crate::RawSnapshotSequence(snapshot_id.0),
        )?
        .ok_or(CatalogError::NotFound("table schema snapshot"))?;
        let mut rows = list_table_rows_for_table(kv, catalog, table_id)?;
        if !rows
            .iter()
            .any(|row| row.validity.is_visible_at(snapshot.order))
        {
            return Ok(Self::default());
        }
        rows.retain(|row| row.validity.begin_order <= snapshot.order);
        rows.sort_by_key(|row| row.validity.begin_order);
        let Some(first) = rows.first() else {
            return Ok(Self::default());
        };
        let last_change = rows
            .windows(2)
            .rev()
            .find(|pair| has_schema_change(&pair[0], &pair[1]))
            .map_or(first.validity.begin_order, |pair| {
                pair[1].validity.begin_order
            });
        Ok(Self {
            creation: Some(load_schema_version_at(
                kv,
                catalog,
                first.validity.begin_order,
            )?),
            last_change: Some(load_schema_version_at(kv, catalog, last_change)?),
        })
    }
}

/// The last schema version of a table that has each of its partition specs.
pub(crate) fn partition_schema_versions(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    table_id: TableId,
) -> CatalogResult<BTreeMap<u64, u64>> {
    let mut last_orders = BTreeMap::<u64, CatalogOrderId>::new();
    for row in list_table_rows_for_table(kv, catalog, table_id)? {
        if let Some(partition) = &row.partition {
            let order = last_orders
                .entry(partition.partition_id)
                .or_insert(row.validity.begin_order);
            *order = row.validity.begin_order.max(*order);
        }
    }
    last_orders
        .into_iter()
        .map(|(partition_id, order)| {
            Ok((partition_id, load_schema_version_at(kv, catalog, order)?))
        })
        .collect()
}

pub(crate) fn has_schema_change(previous: &crate::TableRow, current: &crate::TableRow) -> bool {
    previous.partition != current.partition
        || previous.columns.len() != current.columns.len()
        || previous
            .columns
            .iter()
            .zip(&current.columns)
            .any(|(left, right)| {
                left.column_id != right.column_id
                    || left.name != right.name
                    || left.column_type != right.column_type
                    || left.nulls_allowed != right.nulls_allowed
                    || left.parent_id != right.parent_id
                    || left.initial_default != right.initial_default
                    || left.default_value != right.default_value
                    || left.default_value_type != right.default_value_type
            })
}
