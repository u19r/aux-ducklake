use std::{borrow::Cow, collections::BTreeSet};
#[cfg(feature = "foundationdb")]
use std::{collections::BTreeMap, sync::Arc};

#[cfg(feature = "foundationdb")]
use crate::{
    CatalogOrderId, CatalogResult, ColumnId, DataFileId, TableId,
    runtime_tabular_payload::{decode_text, encode_optional_text, encode_text},
    typed_scalar::normalize_catalog_scalar_type,
};
use crate::{
    ExactBounds,
    runtime_metadata_ops::*,
    typed_scalar::{CatalogScalarType, compare_typed_scalars, typed_extrema_are_invalid},
};

#[cfg(feature = "foundationdb")]
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct GlobalStatsFileRow {
    pub(super) data_file_id: DataFileId,
    pub(super) record_count: u64,
    pub(super) file_size_bytes: u64,
    pub(super) row_id_start: Option<u64>,
    pub(super) has_deletions: bool,
    /// The commit that wrote the newest rows of the file.
    pub(super) written_at: CatalogOrderId,
}

/// Rows of files or inline tables, with the size of the files.
#[cfg(feature = "foundationdb")]
#[derive(Clone, Copy, Default)]
pub(super) struct StoredRows {
    pub(super) count: u64,
    pub(super) bytes: u64,
}

#[cfg(feature = "foundationdb")]
impl StoredRows {
    pub(super) fn add_file(&mut self, file: &crate::DataFileRow) {
        self.count += file.record_count;
        self.bytes += file.file_size_bytes;
    }
}

#[derive(Clone, Default)]
pub(super) struct GlobalColumnStats {
    pub(super) scalar_type: CatalogScalarType,
    pub(super) has_contains_null: bool,
    pub(super) contains_null: bool,
    pub(super) has_min: bool,
    pub(super) min_value: String,
    pub(super) has_max: bool,
    pub(super) max_value: String,
    pub(super) has_extra_stats: bool,
    /// Whether some rows have values that `extra_stats` does not cover.
    pub(super) extra_stats_unknown: bool,
    pub(super) extra_stats: String,
    pub(super) invalid_extrema: bool,
    pub(super) exact_bounds: ExactBounds,
    /// Some rows may or may not be NULL.
    pub(super) nulls_unknown: bool,
    pub(super) contains_nan: bool,
    /// Some rows may or may not be NaN.
    pub(super) nan_unknown: bool,
    pub(super) variant_stats: VariantFileStats,
}

/// The statistics that each file has of the fields in a VARIANT column. The
/// caller merges them, which needs the types of the fields.
#[derive(Clone, Default)]
pub(super) enum VariantFileStats {
    #[default]
    Empty,
    Known(BTreeSet<String>),
    /// Rows without such statistics, or too many files to merge.
    Unknown,
}

const MAX_VARIANT_FILE_STATS: usize = 64;

impl VariantFileStats {
    fn add(&mut self, stats: Option<&str>) {
        let known = match (std::mem::replace(self, Self::Unknown), stats) {
            (Self::Unknown, _) | (_, None) => return,
            (Self::Empty, Some(stats)) => BTreeSet::from([stats.to_owned()]),
            (Self::Known(mut known), Some(stats)) => {
                known.insert(stats.to_owned());
                known
            }
        };
        if known.len() <= MAX_VARIANT_FILE_STATS {
            *self = Self::Known(known);
        }
    }

    fn known(&self) -> impl Iterator<Item = &str> {
        match self {
            Self::Known(known) => Some(known),
            Self::Empty | Self::Unknown => None,
        }
        .into_iter()
        .flatten()
        .map(String::as_str)
    }
}

pub(super) struct InlineStatsMerge<'a> {
    pub(super) has_contains_null: bool,
    pub(super) contains_null: bool,
    pub(super) has_non_null_values: bool,
    pub(super) min_value: Option<Cow<'a, str>>,
    pub(super) max_value: Option<Cow<'a, str>>,
    pub(super) contains_nan: bool,
}

#[cfg(feature = "foundationdb")]
struct GlobalStatsSchema {
    leaf_column_ids: BTreeSet<ColumnId>,
    column_types: BTreeMap<ColumnId, CatalogScalarType>,
    column_defaults: BTreeMap<ColumnId, (Option<String>, bool)>,
}

#[cfg(feature = "foundationdb")]
#[derive(Clone)]
pub(super) struct GlobalTableStats {
    table_id: TableId,
    schema: Arc<GlobalStatsSchema>,
    file_columns: BTreeMap<DataFileId, BTreeSet<ColumnId>>,
    /// The files whose columns are still being added, and when their newest
    /// rows were written.
    live_files: BTreeMap<DataFileId, CatalogOrderId>,
    missing_file_columns: Arc<BTreeSet<ColumnId>>,
    record_count: u64,
    next_row_id: u64,
    table_size_bytes: u64,
    /// Whether rows were removed that the bounds still cover.
    covers_removed_rows: bool,
    columns: BTreeMap<ColumnId, GlobalColumnStats>,
}

#[cfg(feature = "foundationdb")]
impl GlobalTableStats {
    pub(super) fn new(table: &crate::TableRow, allocated_next_row_id: u64) -> Self {
        let leaf_column_ids = leaf_column_ids(table);
        let column_types = table
            .columns
            .iter()
            .filter(|column| leaf_column_ids.contains(&column.column_id))
            .map(|column| {
                (
                    column.column_id,
                    normalize_catalog_scalar_type(&column.column_type),
                )
            })
            .collect();
        Self {
            table_id: table.table_id,
            schema: Arc::new(GlobalStatsSchema {
                leaf_column_ids,
                column_types,
                column_defaults: table
                    .columns
                    .iter()
                    .map(|column| {
                        (
                            column.column_id,
                            (
                                column
                                    .initial_default
                                    .as_deref()
                                    .map(|value| decode_text(value).into_owned()),
                                // Such a default can be written in many ways,
                                // and only one of them has the order of its
                                // value.
                                column.parent_id.is_some()
                                    || column.created_with_table
                                    || normalize_catalog_scalar_type(&column.column_type)
                                        == CatalogScalarType::OrderedText,
                            ),
                        )
                    })
                    .collect(),
            }),
            missing_file_columns: Arc::default(),
            file_columns: BTreeMap::new(),
            live_files: BTreeMap::new(),
            record_count: 0,
            next_row_id: allocated_next_row_id,
            table_size_bytes: 0,
            covers_removed_rows: false,
            columns: BTreeMap::new(),
        }
    }

    /// Removes rows that no snapshot after the commit reads.
    pub(super) fn remove_rows(&mut self, removed: StoredRows) {
        if removed.count == 0 {
            return;
        }
        self.record_count = self.record_count.saturating_sub(removed.count);
        self.table_size_bytes = self.table_size_bytes.saturating_sub(removed.bytes);
        // The count includes deleted rows of the files, so zero means no rows.
        self.covers_removed_rows = self.record_count > 0;
        if !self.covers_removed_rows {
            self.columns.clear();
            self.missing_file_columns = Arc::default();
        }
    }

    /// Records that other files store the same rows.
    pub(super) fn move_rows(&mut self, from: StoredRows, to: StoredRows) {
        let moved = |total: u64, from: u64, to: u64| total.saturating_add(to).saturating_sub(from);
        self.record_count = moved(self.record_count, from.count, to.count);
        self.table_size_bytes = moved(self.table_size_bytes, from.bytes, to.bytes);
    }

    pub(super) fn include_allocated_rows(&mut self, allocated: u64) {
        self.next_row_id = self.next_row_id.max(allocated);
    }

    fn stats_for_column(&mut self, column_id: ColumnId) -> &mut GlobalColumnStats {
        let scalar_type = self
            .schema
            .column_types
            .get(&column_id)
            .copied()
            .unwrap_or_default();
        self.columns
            .entry(column_id)
            .or_insert_with(|| GlobalColumnStats::with_type(scalar_type))
    }

    pub(super) fn accumulate_file(&mut self, row: &GlobalStatsFileRow) {
        self.live_files.insert(row.data_file_id, row.written_at);
        self.record_count = self.record_count.saturating_add(row.record_count);
        if let Some(row_id_start) = row.row_id_start {
            self.next_row_id = self
                .next_row_id
                .max(row_id_start.saturating_add(row.record_count));
        }
        // Only a compaction writes a file without a row id start. The file
        // stores the row ids that its sources already used.
        self.table_size_bytes = self.table_size_bytes.saturating_add(row.file_size_bytes);
    }

    pub(super) fn accumulate_file_column_stats(&mut self, row: &crate::FileColumnStatsRow) {
        self.accumulate_file_column_stats_ref(row.into());
    }

    pub(super) fn accumulate_file_column_stats_ref(
        &mut self,
        row: crate::file_stats::FileColumnStatsRef<'_>,
    ) {
        if !self.live_files.contains_key(&row.data_file_id) {
            return;
        }
        self.file_columns
            .entry(row.data_file_id)
            .or_default()
            .insert(row.column_id);
        self.stats_for_column(row.column_id).merge_file(row);
    }

    pub(super) fn accumulate_inline_payload(&mut self, payload: &[u8]) -> CatalogResult<()> {
        let payload = std::str::from_utf8(payload).map_err(|error| {
            crate::CatalogError::Decode(format!(
                "global inline stats payload is not utf-8: {error}"
            ))
        })?;
        let mut current_inline_record_count = 0;
        let mut observed_columns = BTreeSet::new();
        for line in payload.lines() {
            let fields = crate::runtime_tabular_payload::TabularFields::new(line);
            match fields.as_slice() {
                ["inline_table_stats", record_count, next_row_id] => {
                    current_inline_record_count =
                        parse_global_stats_u64(record_count, "inline record count")?;
                    self.record_count = self.record_count.saturating_add(parse_global_stats_u64(
                        record_count,
                        "inline record count",
                    )?);
                    self.next_row_id = self
                        .next_row_id
                        .max(parse_global_stats_u64(next_row_id, "inline next row id")?);
                }
                ["inline_aggregate_stats", record_count] => {
                    current_inline_record_count =
                        parse_global_stats_u64(record_count, "inline aggregate record count")?;
                    self.record_count = self
                        .record_count
                        .saturating_add(current_inline_record_count);
                }
                ["inline_aggregate_next_row_id", next_row_id] => {
                    self.next_row_id = self.next_row_id.max(parse_global_stats_u64(
                        next_row_id,
                        "inline aggregate next row id",
                    )?);
                }
                [
                    "inline_column_stats",
                    column_id,
                    has_contains_null,
                    contains_null,
                    has_min,
                    min_value,
                    has_max,
                    max_value,
                    contains_nan,
                    has_non_null_values,
                ] => {
                    let column_id = ColumnId(parse_global_stats_u64(
                        column_id,
                        "inline column stats column id",
                    )?);
                    let has_contains_null = parse_global_stats_bool(
                        has_contains_null,
                        "inline column stats has_contains_null",
                    )?;
                    let contains_null = parse_global_stats_bool(
                        contains_null,
                        "inline column stats contains_null",
                    )?;
                    observed_columns.insert(column_id);
                    self.stats_for_column(column_id)
                        .merge_inline(InlineStatsMerge {
                            has_contains_null,
                            contains_null,
                            has_non_null_values: parse_global_stats_bool(
                                has_non_null_values,
                                "inline column stats has_non_null_values",
                            )?,
                            min_value: parse_global_stats_bool(
                                has_min,
                                "inline column stats has_min",
                            )?
                            .then(|| decode_text(min_value)),
                            max_value: parse_global_stats_bool(
                                has_max,
                                "inline column stats has_max",
                            )?
                            .then(|| decode_text(max_value)),
                            contains_nan: parse_global_stats_bool(
                                contains_nan,
                                "inline column stats contains_nan",
                            )?,
                        });
                }
                [
                    "inline_aggregate_column_stats",
                    column_id,
                    non_null_count,
                    has_min,
                    min_value,
                    has_max,
                    max_value,
                    contains_nan,
                ] => {
                    let column_id = ColumnId(parse_global_stats_u64(
                        column_id,
                        "inline aggregate column stats column id",
                    )?);
                    let non_null_count = parse_global_stats_u64(
                        non_null_count,
                        "inline aggregate column stats non-null count",
                    )?;
                    observed_columns.insert(column_id);
                    self.stats_for_column(column_id)
                        .merge_inline(InlineStatsMerge {
                            has_contains_null: true,
                            contains_null: non_null_count < current_inline_record_count,
                            has_non_null_values: non_null_count > 0,
                            min_value: parse_global_stats_bool(
                                has_min,
                                "inline aggregate column stats has_min",
                            )?
                            .then(|| decode_text(min_value)),
                            max_value: parse_global_stats_bool(
                                has_max,
                                "inline aggregate column stats has_max",
                            )?
                            .then(|| decode_text(max_value)),
                            contains_nan: parse_global_stats_bool(
                                contains_nan,
                                "inline column stats contains_nan",
                            )?,
                        });
                }
                ["inline_column_extra_stats", column_id, extra_stats] => {
                    let column_id = ColumnId(parse_global_stats_u64(
                        column_id,
                        "inline column extra stats column id",
                    )?);
                    self.stats_for_column(column_id)
                        .merge_extra_stats(&decode_text(extra_stats));
                }
                _ => {}
            }
        }
        if current_inline_record_count > 0 {
            self.merge_missing_inline_defaults(&observed_columns);
        }
        Ok(())
    }

    fn merge_missing_inline_defaults(&mut self, observed: &BTreeSet<ColumnId>) {
        for column in self.schema.leaf_column_ids.difference(observed) {
            let (default, is_unknown) = self
                .schema
                .column_defaults
                .get(column)
                .map_or((None, false), |(value, unknown)| {
                    (value.as_deref(), *unknown)
                });
            let scalar_type = self
                .schema
                .column_types
                .get(column)
                .copied()
                .unwrap_or_default();
            self.columns
                .entry(*column)
                .or_insert_with(|| GlobalColumnStats::with_type(scalar_type))
                .merge_inline(InlineStatsMerge {
                    has_contains_null: true,
                    contains_null: is_unknown || default.is_none(),
                    has_non_null_values: is_unknown || default.is_some(),
                    min_value: default.filter(|_| !is_unknown).map(Cow::Borrowed),
                    max_value: default.filter(|_| !is_unknown).map(Cow::Borrowed),
                    contains_nan: false,
                });
        }
    }

    /// Ends the files that were added. The bounds of a column that one of them
    /// has no statistics for are unknown.
    pub(super) fn finish_file_coverage(&mut self) {
        self.finish_files_with_added_columns(&BTreeMap::new());
    }

    /// Ends the files that were added. `null_before` tells since when a column
    /// has existed that reads as NULL in the files that are older.
    pub(super) fn finish_files_with_added_columns(
        &mut self,
        null_before: &BTreeMap<ColumnId, CatalogOrderId>,
    ) {
        let files = std::mem::take(&mut self.live_files);
        let file_columns = std::mem::take(&mut self.file_columns);
        if files.is_empty() {
            return;
        }
        let schema = Arc::clone(&self.schema);
        let mut unknown = self.missing_file_columns.as_ref().clone();
        for column in &schema.leaf_column_ids {
            for (file, written_at) in &files {
                if file_columns
                    .get(file)
                    .is_some_and(|columns| columns.contains(column))
                {
                    continue;
                }
                if null_before
                    .get(column)
                    .is_some_and(|added_at| written_at < added_at)
                {
                    self.stats_for_column(*column).merge_nulls();
                } else {
                    unknown.insert(*column);
                }
            }
        }
        self.missing_file_columns = Arc::new(unknown);
    }

    pub(super) fn append_to(mut self, out: &mut String) -> CatalogResult<()> {
        use std::fmt::Write as _;

        writeln!(
            out,
            "global_table_stats\t{}\t{}\t{}\t{}\t{}",
            self.table_id.0,
            self.record_count,
            self.next_row_id,
            self.table_size_bytes,
            self.covers_removed_rows
        )
        .map_err(|error| {
            crate::CatalogError::Decode(format!("failed to render global table stats: {error}"))
        })?;

        self.finish_file_coverage();
        for (column_id, mut stats) in self.columns {
            if self.missing_file_columns.contains(&column_id) {
                stats.mark_unknown();
            }
            if !self.schema.leaf_column_ids.contains(&column_id) {
                continue;
            }
            writeln!(
                out,
                "global_table_column_stats\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                self.table_id.0,
                column_id.0,
                // One known NULL settles it.
                stats.has_contains_null && (stats.contains_null || !stats.nulls_unknown),
                stats.contains_null,
                stats.contains_nan || !stats.nan_unknown,
                stats.contains_nan,
                stats.has_min,
                encode_optional_text(stats.has_min.then_some(stats.min_value.as_str())),
                stats.has_max,
                encode_optional_text(stats.has_max.then_some(stats.max_value.as_str())),
                stats.has_extra_stats,
                encode_optional_text(stats.has_extra_stats.then_some(stats.extra_stats.as_str())),
                stats.has_min && stats.exact_bounds.min,
                stats.has_max && stats.exact_bounds.max
            )
            .map_err(|error| {
                crate::CatalogError::Decode(format!(
                    "failed to render global table column stats: {error}"
                ))
            })?;
            for variant_stats in stats.variant_stats.known() {
                writeln!(
                    out,
                    "global_table_variant_stats\t{}\t{}\t{}",
                    self.table_id.0,
                    column_id.0,
                    encode_text(variant_stats)
                )
                .expect("writing to String cannot fail");
            }
        }
        Ok(())
    }
}

#[cfg(feature = "foundationdb")]
pub(super) fn leaf_column_ids(table: &crate::TableRow) -> BTreeSet<ColumnId> {
    let parent_column_ids = table
        .columns
        .iter()
        .filter_map(|column| column.parent_id)
        .collect::<BTreeSet<_>>();
    table
        .columns
        .iter()
        .filter(|column| !parent_column_ids.contains(&column.column_id))
        .map(|column| column.column_id)
        .collect()
}

impl GlobalColumnStats {
    pub(super) fn with_type(scalar_type: CatalogScalarType) -> Self {
        Self {
            scalar_type,
            ..Self::default()
        }
    }

    /// Adds rows that are all NULL.
    fn merge_nulls(&mut self) {
        self.has_contains_null = true;
        self.contains_null = true;
    }

    fn merge_file(&mut self, row: crate::file_stats::FileColumnStatsRef<'_>) {
        self.has_contains_null = true;
        match crate::file_stats::known_null_count(row.value_count, row.null_count) {
            Some(null_count) => self.contains_null |= null_count > 0,
            None => self.nulls_unknown = true,
        }
        match row.contains_nan {
            Some(contains_nan) => self.contains_nan |= contains_nan,
            None => self.nan_unknown = true,
        }
        if typed_extrema_are_invalid(
            self.scalar_type,
            row.value_count,
            row.null_count,
            row.min_value,
            row.max_value,
        ) {
            self.clear_extrema();
            self.invalid_extrema = true;
        } else if !self.invalid_extrema {
            self.merge_bounds(row.min_value, row.max_value, row.exact_bounds);
        }
        if self.scalar_type == CatalogScalarType::Variant {
            self.variant_stats.add(row.extra_stats);
        } else if let Some(extra_stats) = row.extra_stats {
            self.merge_extra_stats(extra_stats);
        }
    }

    /// Widens the bounds. A bound that several rows share is exact if it is
    /// exact in all of them.
    fn merge_bounds(&mut self, min: Option<&str>, max: Option<&str>, exact: ExactBounds) {
        let scalar_type = self.scalar_type;
        let widen = |stored: &mut String,
                     has_stored: &mut bool,
                     is_exact: &mut bool,
                     new: &str,
                     new_is_exact,
                     wider| {
            let ordering = if *has_stored {
                compare_typed_scalars(scalar_type, new, stored)
            } else {
                Some(wider)
            };
            if ordering == Some(wider) {
                *has_stored = true;
                *is_exact = new_is_exact;
                new.clone_into(stored);
            } else if ordering.is_none_or(std::cmp::Ordering::is_eq) {
                *is_exact &= new_is_exact;
            }
        };
        if let Some(min) = min {
            widen(
                &mut self.min_value,
                &mut self.has_min,
                &mut self.exact_bounds.min,
                min,
                exact.min,
                std::cmp::Ordering::Less,
            );
        }
        if let Some(max) = max {
            widen(
                &mut self.max_value,
                &mut self.has_max,
                &mut self.exact_bounds.max,
                max,
                exact.max,
                std::cmp::Ordering::Greater,
            );
        }
    }

    fn merge_extra_stats(&mut self, extra_stats: &str) {
        if extra_stats.is_empty() || self.extra_stats_unknown {
            return;
        }
        self.has_extra_stats = true;
        self.extra_stats = merge_global_extra_stats(&self.extra_stats, extra_stats);
    }

    pub(super) fn merge_inline(&mut self, inline: InlineStatsMerge<'_>) {
        if inline.has_contains_null {
            self.has_contains_null = true;
            self.contains_null = self.contains_null || inline.contains_null;
        }
        if inline.has_non_null_values {
            self.variant_stats.add(None);
            self.contains_nan |= inline.contains_nan;
            self.nan_unknown |= inline.min_value.is_none() && !inline.contains_nan;
        }
        let bounds = match (inline.min_value.as_deref(), inline.max_value.as_deref()) {
            (Some(min_value), Some(max_value)) => Some((min_value, max_value)),
            (None, None) => None,
            _ => {
                self.clear_extrema();
                self.invalid_extrema = true;
                return;
            }
        };
        let bounds_are_invalid = bounds.is_some_and(|(minimum, maximum)| {
            compare_typed_scalars(self.scalar_type, minimum, maximum)
                .is_none_or(|ordering| ordering.is_gt())
        });
        if !self.invalid_extrema && bounds_are_invalid {
            self.clear_extrema();
            self.invalid_extrema = true;
        } else if let Some((min_value, max_value)) = bounds
            && !self.invalid_extrema
        {
            // Inlined values are stored whole.
            let exact = ExactBounds {
                min: true,
                max: true,
            };
            self.merge_bounds(Some(min_value), Some(max_value), exact);
        } else if bounds.is_none() && inline.has_non_null_values {
            self.clear_extrema();
            self.invalid_extrema = true;
        }
    }

    fn mark_unknown(&mut self) {
        self.has_contains_null = true;
        self.contains_null = true;
        self.nan_unknown = true;
        self.variant_stats.add(None);
        self.has_extra_stats = false;
        self.extra_stats.clear();
        self.extra_stats_unknown = true;
        self.clear_extrema();
        self.invalid_extrema = true;
    }

    fn clear_extrema(&mut self) {
        self.has_min = false;
        self.min_value.clear();
        self.has_max = false;
        self.max_value.clear();
    }
}

#[cfg(feature = "foundationdb")]
const FLAG_COUNT: usize = 12;

#[cfg(feature = "foundationdb")]
impl GlobalTableStats {
    /// Appends the statistics and what they assume of the columns of `table`.
    pub(super) fn encode(&self, table: &crate::TableRow, out: &mut Vec<u8>) {
        out.extend_from_slice(&column_fingerprint(table));
        for value in [self.record_count, self.next_row_id, self.table_size_bytes] {
            encode_u64(out, value);
        }
        out.push(u8::from(self.covers_removed_rows));
        encode_u64(out, self.missing_file_columns.len() as u64);
        for column in self.missing_file_columns.iter() {
            encode_u64(out, column.0);
        }
        encode_u64(out, self.columns.len() as u64);
        for (column, stats) in &self.columns {
            encode_u64(out, column.0);
            stats.encode(out);
        }
    }

    /// The statistics that [`Self::encode`] wrote, or nothing when the columns
    /// of `table` changed since.
    pub(super) fn decode(table: &crate::TableRow, bytes: &[u8]) -> CatalogResult<Option<Self>> {
        let mut reader = StatsReader { bytes };
        if reader.take(32)? != column_fingerprint(table) {
            return Ok(None);
        }
        let mut stats = Self::new(table, 0);
        stats.record_count = reader.u64()?;
        stats.next_row_id = reader.u64()?;
        stats.table_size_bytes = reader.u64()?;
        stats.covers_removed_rows = reader.take(1)? != [0];
        let missing = (0..reader.u64()?)
            .map(|_| reader.u64().map(ColumnId))
            .collect::<CatalogResult<_>>()?;
        stats.missing_file_columns = Arc::new(missing);
        for _ in 0..reader.u64()? {
            let column = ColumnId(reader.u64()?);
            let scalar_type = stats.stats_for_column(column).scalar_type;
            stats
                .columns
                .insert(column, GlobalColumnStats::decode(scalar_type, &mut reader)?);
        }
        if !reader.bytes.is_empty() {
            return Err(truncated_stats());
        }
        Ok(Some(stats))
    }
}

/// Identifies what the statistics of a table assume of its columns.
#[cfg(feature = "foundationdb")]
fn column_fingerprint(table: &crate::TableRow) -> [u8; 32] {
    use sha2::{Digest, Sha256};

    let mut identity = Vec::new();
    for column in &table.columns {
        encode_u64(&mut identity, column.column_id.0);
        encode_u64(&mut identity, column.parent_id.map_or(u64::MAX, |id| id.0));
        encode_string(&mut identity, &column.column_type);
        identity.push(u8::from(column.created_with_table));
        identity.push(u8::from(column.initial_default.is_some()));
        encode_string(
            &mut identity,
            column.initial_default.as_deref().unwrap_or_default(),
        );
    }
    Sha256::digest(&identity).into()
}

#[cfg(feature = "foundationdb")]
fn encode_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
}

#[cfg(feature = "foundationdb")]
fn encode_string(out: &mut Vec<u8>, value: &str) {
    encode_u64(out, value.len() as u64);
    out.extend_from_slice(value.as_bytes());
}

#[cfg(feature = "foundationdb")]
fn truncated_stats() -> crate::CatalogError {
    crate::CatalogError::Decode("stored table statistics are malformed".to_owned())
}

#[cfg(feature = "foundationdb")]
struct StatsReader<'a> {
    bytes: &'a [u8],
}

#[cfg(feature = "foundationdb")]
impl<'a> StatsReader<'a> {
    fn take(&mut self, len: usize) -> CatalogResult<&'a [u8]> {
        let (value, rest) = self
            .bytes
            .split_at_checked(len)
            .ok_or_else(truncated_stats)?;
        self.bytes = rest;
        Ok(value)
    }

    fn u64(&mut self) -> CatalogResult<u64> {
        let bytes = self.take(8)?.try_into().map_err(|_| truncated_stats())?;
        Ok(u64::from_be_bytes(bytes))
    }

    fn string(&mut self) -> CatalogResult<String> {
        let len = usize::try_from(self.u64()?).map_err(|_| truncated_stats())?;
        String::from_utf8(self.take(len)?.to_vec()).map_err(|_| truncated_stats())
    }
}

#[cfg(feature = "foundationdb")]
impl GlobalColumnStats {
    fn encode(&self, out: &mut Vec<u8>) {
        let flags: [bool; FLAG_COUNT] = [
            self.has_contains_null,
            self.contains_null,
            self.has_min,
            self.has_max,
            self.has_extra_stats,
            self.extra_stats_unknown,
            self.invalid_extrema,
            self.nulls_unknown,
            self.contains_nan,
            self.nan_unknown,
            self.exact_bounds.min,
            self.exact_bounds.max,
        ];
        out.extend(flags.map(u8::from));
        encode_string(out, &self.min_value);
        encode_string(out, &self.max_value);
        encode_string(out, &self.extra_stats);
        match &self.variant_stats {
            VariantFileStats::Empty => out.push(0),
            VariantFileStats::Unknown => out.push(1),
            VariantFileStats::Known(known) => {
                out.push(2);
                encode_u64(out, known.len() as u64);
                for stats in known {
                    encode_string(out, stats);
                }
            }
        }
    }

    fn decode(scalar_type: CatalogScalarType, reader: &mut StatsReader<'_>) -> CatalogResult<Self> {
        let flags: [u8; FLAG_COUNT] = reader
            .take(FLAG_COUNT)?
            .try_into()
            .map_err(|_| truncated_stats())?;
        let [
            has_contains_null,
            contains_null,
            has_min,
            has_max,
            has_extra_stats,
            extra_stats_unknown,
            invalid_extrema,
            nulls_unknown,
            contains_nan,
            nan_unknown,
            min_is_exact,
            max_is_exact,
        ] = flags.map(|flag| flag != 0);
        Ok(Self {
            scalar_type,
            has_contains_null,
            contains_null,
            has_min,
            min_value: reader.string()?,
            has_max,
            max_value: reader.string()?,
            has_extra_stats,
            extra_stats_unknown,
            extra_stats: reader.string()?,
            invalid_extrema,
            exact_bounds: ExactBounds {
                min: min_is_exact,
                max: max_is_exact,
            },
            nulls_unknown,
            contains_nan,
            nan_unknown,
            variant_stats: match reader.take(1)? {
                [0] => VariantFileStats::Empty,
                [1] => VariantFileStats::Unknown,
                [2] => VariantFileStats::Known(
                    (0..reader.u64()?)
                        .map(|_| reader.string())
                        .collect::<CatalogResult<_>>()?,
                ),
                _ => return Err(truncated_stats()),
            },
        })
    }
}

#[cfg(all(test, feature = "foundationdb"))]
#[path = "global_stats_model_tests.rs"]
mod global_stats_model_tests;
