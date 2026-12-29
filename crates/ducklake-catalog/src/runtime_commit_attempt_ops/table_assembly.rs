use std::collections::{BTreeMap, BTreeSet};

use crate::{
    CatalogError, CatalogId, CatalogResult, ColumnId, OrderedCatalogKv, TableColumnRow, TableId,
    TableRow, TableVersionReplacement, conflict_watermarks::load_max_catalog_id_watermark,
    load_table_at, runtime_commit_attempt_ops::*,
};
pub(super) struct TableIntentAssembler<'a, K>
where K: OrderedCatalogKv
{
    kv: &'a K,
    catalog: CatalogId,
    base_order: crate::CatalogOrderId,
    tables: BTreeMap<TableId, TableIntentTable>,
    created_tables: BTreeMap<TableId, TableRow>,
    created_table_ids: BTreeMap<TableId, TableId>,
}

impl<'a, K> TableIntentAssembler<'a, K>
where K: OrderedCatalogKv
{
    pub(super) fn new(
        kv: &'a K,
        catalog: CatalogId,
        base_order: crate::CatalogOrderId,
    ) -> CatalogResult<Self> {
        Ok(Self {
            kv,
            catalog,
            base_order,
            tables: BTreeMap::new(),
            created_tables: BTreeMap::new(),
            created_table_ids: BTreeMap::new(),
        })
    }

    pub(super) fn table_mut(&mut self, table_id: TableId) -> CatalogResult<&mut TableRow> {
        if self.created_tables.contains_key(&table_id) {
            return self
                .created_tables
                .get_mut(&table_id)
                .ok_or(CatalogError::NotFound("table"));
        }
        if !self.tables.contains_key(&table_id) {
            let table = load_table_at(self.kv, self.catalog, table_id, self.base_order)?
                .ok_or(CatalogError::NotFound("table"))?;
            self.tables.insert(
                table_id,
                TableIntentTable {
                    previous: table.clone(),
                    next: table,
                },
            );
        }
        self.tables
            .get_mut(&table_id)
            .map(|table| &mut table.next)
            .ok_or(CatalogError::NotFound("table"))
    }

    pub(super) fn apply_create_table_fact(&mut self, table: TableRow) -> CatalogResult<()> {
        if self.created_tables.contains_key(&table.table_id)
            || self.tables.contains_key(&table.table_id)
        {
            return Err(CatalogError::InvalidMutation(format!(
                "table id {} appears more than once in CommitAttempt",
                table.table_id.0
            )));
        }
        let requested_table_id = table.table_id;
        let persisted_table_id = self.persisted_table_id_for_create(requested_table_id)?;
        let mut persisted = table;
        persisted.table_id = persisted_table_id;
        self.created_tables.insert(requested_table_id, persisted);
        self.created_table_ids
            .insert(requested_table_id, persisted_table_id);
        Ok(())
    }

    pub(super) fn apply_rename_table_fact(
        &mut self,
        table_id: TableId,
        new_name: String,
    ) -> CatalogResult<()> {
        self.table_mut(table_id)?.name = new_name;
        Ok(())
    }

    /// Adds a column, or replaces the one with this id. A replaced column keeps
    /// its comment.
    pub(super) fn apply_write_column_fact(
        &mut self,
        table_id: TableId,
        mut column: TableColumnRow,
    ) -> CatalogResult<()> {
        let table = self.table_mut(table_id)?;
        match table
            .columns
            .iter_mut()
            .find(|existing| existing.column_id == column.column_id)
        {
            Some(existing) => {
                column.comment = existing.comment.take();
                *existing = column;
            }
            None => table.columns.push(column),
        }
        Ok(())
    }

    /// Drops columns together with the columns nested in them.
    pub(super) fn apply_drop_columns_fact(
        &mut self,
        table_id: TableId,
        mut column_ids: BTreeSet<ColumnId>,
    ) -> CatalogResult<()> {
        let table = self.table_mut(table_id)?;
        let existing = table
            .columns
            .iter()
            .map(|column| column.column_id)
            .collect::<BTreeSet<_>>();
        if !column_ids.is_subset(&existing) {
            return Err(CatalogError::NotFound("column"));
        }
        loop {
            let nested = table
                .columns
                .iter()
                .filter(|column| {
                    column
                        .parent_id
                        .is_some_and(|parent_id| column_ids.contains(&parent_id))
                })
                .map(|column| column.column_id)
                .collect::<BTreeSet<_>>();
            if nested.is_subset(&column_ids) {
                break;
            }
            column_ids.extend(nested);
        }
        table
            .columns
            .retain(|column| !column_ids.contains(&column.column_id));
        Ok(())
    }

    pub(super) fn apply_table_comment_fact(
        &mut self,
        table_id: TableId,
        comment: Option<String>,
    ) -> CatalogResult<()> {
        self.table_mut(table_id)?.comment = comment;
        Ok(())
    }

    pub(super) fn apply_column_comment_fact(
        &mut self,
        table_id: TableId,
        column_id: crate::ColumnId,
        comment: Option<String>,
    ) -> CatalogResult<()> {
        let table = self.table_mut(table_id)?;
        let Some(column) = table
            .columns
            .iter_mut()
            .find(|column| column.column_id == column_id)
        else {
            return Err(CatalogError::NotFound("column"));
        };
        column.comment = comment;
        Ok(())
    }

    pub(super) fn into_commit_parts(self) -> CatalogResult<TableCommitParts> {
        let replacements = self
            .tables
            .into_iter()
            .filter(|(_, table)| table.previous != table.next)
            .map(|(table_id, table)| -> CatalogResult<_> {
                reject_duplicate_column_names(&table.next, table_id)?;
                Ok(TableVersionReplacement::new(
                    table_id,
                    table.previous,
                    table.next,
                ))
            })
            .collect::<CatalogResult<Vec<_>>>()?;
        let mut created_tables = Vec::with_capacity(self.created_tables.len());
        let mut created = Vec::with_capacity(self.created_tables.len());
        for (requested_table_id, table) in self.created_tables {
            reject_duplicate_column_names(&table, table.table_id)?;
            created_tables.push(CreatedTable::new(requested_table_id, &table));
            created.push(table);
        }
        Ok(TableCommitParts {
            created,
            replacements,
            created_tables,
        })
    }

    /// Keeps the requested id unless some relation, live or dropped, had it.
    fn persisted_table_id_for_create(&self, requested_table_id: TableId) -> CatalogResult<TableId> {
        let last_used = load_max_catalog_id_watermark(self.kv, self.catalog)?;
        let last_created = self
            .created_tables
            .values()
            .map(|table| table.table_id.0)
            .max();
        let is_used = last_used.is_some_and(|last| requested_table_id.0 <= last)
            || self
                .created_tables
                .values()
                .any(|table| table.table_id == requested_table_id);
        if !is_used {
            return Ok(requested_table_id);
        }
        last_used
            .max(last_created)
            .unwrap_or(0)
            .checked_add(1)
            .map(TableId)
            .ok_or_else(|| CatalogError::InvalidMutation("catalog ID range overflow".to_owned()))
    }
}
