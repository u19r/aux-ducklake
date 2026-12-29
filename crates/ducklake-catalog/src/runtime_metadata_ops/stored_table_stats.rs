//! The statistics of each table's rows, kept up to date by its commits.
//!
//! A new table starts with an empty entry. A commit that adds rows merges
//! their statistics. A commit that removes files or inline rows lowers the
//! count and leaves the bounds, which may then be too wide, unless no rows
//! remain. The count includes the rows that delete files remove. A merge or an
//! inline flush only stores the same rows in other files. A rewrite that drops
//! deleted rows removes the entry, as the bounds can be narrower, and the next
//! commit computes it again.

use std::collections::{BTreeMap, BTreeSet};

use foundationdb::options::MutationType;

use super::{
    GlobalStatsFileRow, GlobalTableStats, StoredRows, compute_current_table_stats,
    file_stats_aggregate::StatsTableInputs,
};
use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, DataFileRow, FdbOrderedCatalogKv,
    FileColumnStatsRow, TableId, TableRow,
    fdb_commit_unit::FdbCommitUnit,
    fdb_data_mutation_staging::stage_table_version,
    fdb_versionstamp::{incomplete_order, versionstamped_value},
    keys::{current_table_row_key, table_stats_key},
    rows::{STORED_ORDER_LEN, decode_stored_order, encode_stored_order},
    runtime_inline_rows::inline_rows_stats_payload,
};

/// A larger entry is not stored, and readers compute the statistics instead.
const MAX_STORED_BYTES: usize = 64 * 1024;

/// The stored statistics of `table`, if they hold for its columns and contain
/// no commit after `latest`. A later commit can have narrower bounds.
pub(super) fn decode_stored_stats(
    table: &TableRow,
    latest: Option<CatalogOrderId>,
    value: &[u8],
) -> CatalogResult<Option<GlobalTableStats>> {
    let Some((order, stats)) = value.split_at_checked(STORED_ORDER_LEN) else {
        return Err(CatalogError::Decode(
            "stored table statistics are too short".to_owned(),
        ));
    };
    let order = decode_stored_order(order, "table statistics")?;
    if latest.is_some_and(|latest| order > latest) {
        return Ok(None);
    }
    GlobalTableStats::decode(table, stats)
}

/// What a commit does to the rows of one table.
#[derive(Default)]
struct RowChange<'a> {
    files: Vec<GlobalStatsFileRow>,
    file_columns: Vec<&'a FileColumnStatsRow>,
    inline_rows: Vec<&'a BTreeMap<u64, Vec<u8>>>,
    removed_files: StoredRows,
    removed_inline_rows: u64,
    flushed_inline_rows: u64,
    moved_from: StoredRows,
    moved_to: StoredRows,
}

impl RowChange<'_> {
    fn apply(self, table: &TableRow, stats: &mut GlobalTableStats) -> CatalogResult<()> {
        stats.remove_rows(StoredRows {
            count: self.removed_files.count + self.removed_inline_rows,
            ..self.removed_files
        });
        // A flush moves rows that its own commit deletes as well. A count that
        // is too high is safe, and one that is too low is not.
        let flushed = self
            .flushed_inline_rows
            .saturating_sub(self.removed_inline_rows);
        let moved_from = StoredRows {
            count: self.moved_from.count + flushed,
            ..self.moved_from
        };
        stats.move_rows(moved_from, self.moved_to);
        for file in &self.files {
            stats.accumulate_file(file);
        }
        for column in self.file_columns {
            stats.accumulate_file_column_stats(column);
        }
        stats.finish_file_coverage();
        for rows in self.inline_rows {
            stats.accumulate_inline_payload(inline_rows_stats_payload(table, rows)?.as_bytes())?;
        }
        Ok(())
    }
}

/// What a commit does to the rows of its tables.
#[derive(Default)]
pub(crate) struct TableStatsChange<'a> {
    changes: BTreeMap<TableId, RowChange<'a>>,
    rewritten: BTreeSet<TableId>,
}

impl<'a> TableStatsChange<'a> {
    /// Records that the commit drops deleted rows of `table`, after which the
    /// statistics can be narrower.
    pub(crate) fn rewrite_rows(&mut self, table: TableId) {
        self.rewritten.insert(table);
    }

    /// Records that the commit stores the rows of `file` in another file.
    pub(crate) fn move_file(&mut self, file: &DataFileRow) {
        self.changes
            .entry(file.table_id)
            .or_default()
            .moved_from
            .add_file(file);
    }

    /// Records that the commit stores inline rows of `table` in a file.
    pub(crate) fn flush_inline_rows(&mut self, table: TableId, count: u64) {
        self.changes.entry(table).or_default().flushed_inline_rows += count;
    }

    pub(crate) fn add_inline_rows(&mut self, table: TableId, rows: &'a BTreeMap<u64, Vec<u8>>) {
        self.changes
            .entry(table)
            .or_default()
            .inline_rows
            .push(rows);
    }

    pub(crate) fn remove_inline_rows(&mut self, table: TableId, count: u64) {
        self.changes.entry(table).or_default().removed_inline_rows += count;
    }

    pub(crate) fn remove_file(&mut self, file: &DataFileRow) {
        self.changes
            .entry(file.table_id)
            .or_default()
            .removed_files
            .add_file(file);
    }

    pub(crate) fn add_files(&mut self, files: &[DataFileRow], columns: &'a [FileColumnStatsRow]) {
        for file in files {
            let change = self.changes.entry(file.table_id).or_default();
            // Such a file stores earlier rows again, unless some of its rows
            // are of this commit.
            if file.published_order.is_some() && file.max_partial_order != Some(incomplete_order())
            {
                change.moved_to.add_file(file);
                continue;
            }
            change.files.push(GlobalStatsFileRow {
                data_file_id: file.data_file_id,
                record_count: file.record_count,
                file_size_bytes: file.file_size_bytes,
                // A file that stores earlier rows allocates no row ids.
                row_id_start: (file.row_id_start_known && file.published_order.is_none())
                    .then_some(file.row_id_start),
                has_deletions: false,
                written_at: file.newest_rows_order(),
            });
        }
        for column in columns {
            if let Some(change) = self.changes.get_mut(&column.table_id)
                && change
                    .files
                    .iter()
                    .any(|file| file.data_file_id == column.data_file_id)
            {
                change.file_columns.push(column);
            }
        }
    }

    pub(crate) fn stage(mut self, unit: &FdbCommitUnit) -> CatalogResult<()> {
        for table in &self.rewritten {
            clear_table_stats(&unit.kv, &unit.trx, unit.catalog, *table)?;
            self.changes.remove(table);
        }
        if self.changes.is_empty() {
            return Ok(());
        }
        for table in self.changes.keys() {
            stage_table_version(&unit.kv, &unit.trx, unit.catalog, *table)?;
        }
        let latest = unit.require_latest()?;
        let ids = self.changes.keys().copied().collect::<BTreeSet<_>>();
        let inputs = StatsTableInputs::fetch(&unit.kv, unit.catalog, latest.order, &ids)?;
        for table in &inputs.tables {
            let Some(change) = self.changes.remove(&table.table_id) else {
                continue;
            };
            let updated = match inputs.stored_stats(table, None)? {
                Some(stats) => Ok(stats),
                // Only a later commit reads the versions of the columns.
                None if unit
                    .kv
                    .has_staged_row(&current_table_row_key(unit.catalog, table.table_id)) =>
                {
                    clear_table_stats(&unit.kv, &unit.trx, unit.catalog, table.table_id)?;
                    continue;
                }
                None => compute_current_table_stats(&unit.kv, unit.catalog, latest, table),
            }
            .and_then(|mut stats| {
                change.apply(table, &mut stats)?;
                Ok(stats)
            });
            // Readers compute what the entry cannot describe.
            match updated {
                Ok(stats) => stage_table_stats(unit, table, &stats)?,
                Err(CatalogError::Decode(_)) => {
                    clear_table_stats(&unit.kv, &unit.trx, unit.catalog, table.table_id)?;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

pub(crate) fn stage_new_table_stats(unit: &FdbCommitUnit, table: &TableRow) -> CatalogResult<()> {
    stage_table_stats(unit, table, &GlobalTableStats::new(table, 0))
}

pub(crate) fn clear_table_stats(
    kv: &FdbOrderedCatalogKv,
    trx: &foundationdb::Transaction,
    catalog: CatalogId,
    table: TableId,
) -> CatalogResult<()> {
    let key = table_stats_key(catalog, table);
    trx.clear(&kv.namespaced_key(&key));
    kv.remember_staged_row(key, None);
    stage_table_version(kv, trx, catalog, table)
}

fn stage_table_stats(
    unit: &FdbCommitUnit,
    table: &TableRow,
    stats: &GlobalTableStats,
) -> CatalogResult<()> {
    let FdbCommitUnit {
        kv, trx, catalog, ..
    } = unit;
    let mut value = Vec::new();
    encode_stored_order(&mut value, incomplete_order());
    stats.encode(table, &mut value);
    if value.len() > MAX_STORED_BYTES {
        return clear_table_stats(kv, trx, *catalog, table.table_id);
    }
    let key = table_stats_key(*catalog, table.table_id);
    // The order's kind takes the first byte.
    trx.atomic_op(
        &kv.namespaced_key(&key),
        &versionstamped_value(&value, 1)?,
        MutationType::SetVersionstampedValue,
    );
    kv.remember_staged_row(key, Some(value));
    Ok(())
}
