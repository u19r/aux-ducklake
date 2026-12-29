//! Bounds of files that were written before a column changed its type.
//!
//! A file keeps the bounds that its writer stored, so that every process can
//! cache them. The versions of the table tell which type the writer used.

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    CatalogId, CatalogOrderId, CatalogResult, ColumnId, DataFileId, DataFileRow,
    FileColumnStatsRow, OrderedCatalogKv, TableId, TableRow, keys::data_file_key,
    table_store::list_table_rows_for_table,
};

const FLOAT: &str = "float32";
const DOUBLE: &str = "float64";
const TIMESTAMPS: [&str; 4] = ["timestamp_s", "timestamp_ms", "timestamp", "timestamp_ns"];

/// The versions of a table that gave a column a new type, oldest first.
struct ColumnTypes(Vec<(CatalogOrderId, String)>);

enum Adjustment {
    /// The text of a FLOAT bound names a slightly different DOUBLE.
    WidenFloat,
    /// An added file can hold finer timestamps than its bounds tell. A file of
    /// a column that became FLOAT later can hold values of the earlier type or
    /// of the default, which read as DOUBLE without the FLOAT rounding.
    Unknown,
}

impl ColumnTypes {
    fn adjustment(&self, file: &DataFileRow) -> Option<Adjustment> {
        let (changed_at, latest) = self.0.last()?;
        let written_at = file.published_order.unwrap_or(file.validity.begin_order);
        if TIMESTAMPS.contains(&latest.as_str()) {
            return (file.mapping_id.is_some() && written_at <= *changed_at)
                .then_some(Adjustment::Unknown);
        }
        let (written_since, written) = self
            .0
            .iter()
            .rev()
            .find(|(order, _)| *order <= written_at)?;
        if latest != DOUBLE || written != FLOAT {
            return None;
        }
        // A flush or a merge writes older rows with the type that they had, and
        // the file does not tell which type that was.
        let had_other_type = self
            .0
            .iter()
            .any(|(_, name)| name != FLOAT && name != DOUBLE);
        Some(if had_other_type || *written_since == written_at {
            Adjustment::Unknown
        } else {
            Adjustment::WidenFloat
        })
    }

    fn needs_adjustment(&self) -> bool {
        let Some(((_, latest), earlier)) = self.0.split_last() else {
            return false;
        };
        let was = |types: &[&str]| {
            earlier
                .iter()
                .any(|(_, name)| types.contains(&name.as_str()))
        };
        (latest == DOUBLE && was(&[FLOAT]))
            || (TIMESTAMPS.contains(&latest.as_str()) && was(&TIMESTAMPS))
    }
}

/// The bounds of the listed files that need to be restated for the current
/// types of the columns.
pub(crate) struct RetypedFileBounds {
    columns: BTreeMap<(TableId, ColumnId), ColumnTypes>,
    files: BTreeMap<DataFileId, DataFileRow>,
}

impl RetypedFileBounds {
    pub(crate) fn load<'a>(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        table_ids: &BTreeSet<TableId>,
        file_ids: impl Iterator<Item = &'a DataFileId>,
    ) -> CatalogResult<Self> {
        let mut columns = BTreeMap::new();
        for table_id in table_ids {
            let versions = list_table_rows_for_table(kv, catalog, *table_id)?;
            columns.extend(
                retyped_columns(&versions)
                    .into_iter()
                    .map(|(column_id, types)| ((*table_id, column_id), types)),
            );
        }
        Self::with_columns(kv, catalog, columns, file_ids)
    }

    /// The same for the table with these `versions`.
    pub(crate) fn for_table<'a>(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        table_id: TableId,
        versions: &[TableRow],
        file_ids: impl Iterator<Item = &'a DataFileId>,
    ) -> CatalogResult<Self> {
        let columns = retyped_columns(versions)
            .into_iter()
            .map(|(column_id, types)| ((table_id, column_id), types))
            .collect();
        Self::with_columns(kv, catalog, columns, file_ids)
    }

    fn with_columns<'a>(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        columns: BTreeMap<(TableId, ColumnId), ColumnTypes>,
        file_ids: impl Iterator<Item = &'a DataFileId>,
    ) -> CatalogResult<Self> {
        let files = if columns.is_empty() {
            BTreeMap::new()
        } else {
            load_files(kv, catalog, file_ids)?
        };
        Ok(Self { columns, files })
    }

    pub(crate) fn affect(&self, table_id: TableId, column_id: ColumnId) -> bool {
        self.columns.contains_key(&(table_id, column_id))
    }

    pub(crate) fn restate(&self, row: &mut FileColumnStatsRow) {
        let adjustment = self
            .columns
            .get(&(row.table_id, row.column_id))
            .zip(self.files.get(&row.data_file_id))
            .and_then(|(types, file)| types.adjustment(file));
        match adjustment {
            None => {}
            Some(Adjustment::WidenFloat) => {
                row.min_value = row.min_value.take().and_then(|bound| widen_float(&bound));
                row.max_value = row.max_value.take().and_then(|bound| widen_float(&bound));
            }
            Some(Adjustment::Unknown) => {
                row.min_value = None;
                row.max_value = None;
                row.exact_bounds = crate::ExactBounds::default();
            }
        }
    }
}

/// Restates stored bounds for the current types of the table's columns.
pub(crate) fn restate_retyped_file_bounds(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    rows: &mut [FileColumnStatsRow],
) -> CatalogResult<()> {
    let table_ids = rows.iter().map(|row| row.table_id).collect();
    let file_ids = rows
        .iter()
        .map(|row| row.data_file_id)
        .collect::<BTreeSet<_>>();
    let retyped = RetypedFileBounds::load(kv, catalog, &table_ids, file_ids.iter())?;
    for row in rows {
        retyped.restate(row);
    }
    Ok(())
}

fn retyped_columns(versions: &[TableRow]) -> BTreeMap<ColumnId, ColumnTypes> {
    let mut columns = BTreeMap::<ColumnId, ColumnTypes>::new();
    for version in versions {
        for column in &version.columns {
            let types = &mut columns
                .entry(column.column_id)
                .or_insert_with(|| ColumnTypes(Vec::new()))
                .0;
            if types
                .last()
                .is_none_or(|(_, name)| *name != column.column_type)
            {
                types.push((version.validity.begin_order, column.column_type.clone()));
            }
        }
    }
    columns.retain(|_, types| types.needs_adjustment());
    columns
}

fn load_files<'a>(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    file_ids: impl Iterator<Item = &'a DataFileId>,
) -> CatalogResult<BTreeMap<DataFileId, DataFileRow>> {
    let keys = file_ids
        .map(|id| data_file_key(catalog, *id))
        .collect::<Vec<_>>();
    kv.batch_get(&keys)?
        .into_iter()
        .flatten()
        .map(|value| DataFileRow::decode(&value).map(|row| (row.data_file_id, row)))
        .collect()
}

/// A bound that no FLOAT can hold is left out rather than guessed.
pub(crate) fn widen_float(bound: &str) -> Option<String> {
    let value = bound.trim().parse::<f32>().ok()?;
    Some(f64::from(value).to_string())
}

#[cfg(test)]
#[path = "retyped_file_bounds_tests.rs"]
mod tests;
