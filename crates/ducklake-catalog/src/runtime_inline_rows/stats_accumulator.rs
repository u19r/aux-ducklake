use std::{collections::BTreeMap, fmt::Write};

use crate::{
    CatalogResult, TableRow,
    retyped_file_bounds::widen_float,
    runtime_inline_rows::*,
    runtime_tabular_payload::encode_optional_text,
    typed_scalar::{CatalogScalarType, compare_typed_scalars, normalize_catalog_scalar_type},
};

pub(super) struct InlineCatalogStats {
    columns: Vec<InlineStatsColumn>,
    record_count: u64,
    next_row_id: u64,
    stats: BTreeMap<u64, LiveColumnStats>,
}

pub(super) struct InlineStatsColumn {
    pub(super) column_id: u64,
    pub(super) name: String,
    pub(super) column_type: String,
    pub(super) scalar_type: CatalogScalarType,
    pub(super) children: Vec<InlineStatsColumn>,
}

impl InlineStatsColumn {
    /// The columns of one parent, each with its nested fields.
    fn children_of(schema_table: &TableRow, parent_id: Option<crate::ColumnId>) -> Vec<Self> {
        schema_table
            .columns
            .iter()
            .filter(|column| column.parent_id == parent_id)
            .map(|column| Self {
                column_id: column.column_id.0,
                name: column.name.clone(),
                column_type: column.column_type.clone(),
                scalar_type: normalize_catalog_scalar_type(&column.column_type),
                children: Self::children_of(schema_table, Some(column.column_id)),
            })
            .collect()
    }
}

impl InlineCatalogStats {
    pub(super) fn for_inline_schema(schema_table: &TableRow) -> Self {
        Self {
            columns: InlineStatsColumn::children_of(schema_table, None),
            record_count: 0,
            next_row_id: 0,
            stats: BTreeMap::new(),
        }
    }

    pub(super) fn observe_row_id(&mut self, row_id: u64) {
        self.next_row_id = self.next_row_id.max(row_id + 1);
    }

    pub(super) fn observe_next_row_id(&mut self, next_row_id: u64) {
        self.next_row_id = self.next_row_id.max(next_row_id);
    }

    pub(super) fn accumulate_current_row_payload(
        &mut self,
        expected_row_id: u64,
        payload: &[u8],
    ) -> CatalogResult<()> {
        let line = std::str::from_utf8(payload).map_err(|error| {
            crate::CatalogError::Decode(format!("inline current-row payload is not utf8: {error}"))
        })?;
        let fields = inline_row_fields(line)?;
        let row_id = fields[1].parse::<u64>().map_err(|error| {
            crate::CatalogError::Decode(format!(
                "inline current-row id {} is invalid: {error}",
                fields[1]
            ))
        })?;
        if row_id != expected_row_id {
            return Err(crate::CatalogError::Decode(format!(
                "inline current-row key id {expected_row_id} does not match payload id {row_id}"
            )));
        }
        self.accumulate_visible_row(row_id, &fields[2..])
    }

    pub(super) fn accumulate_visible_row(
        &mut self,
        row_id: u64,
        encoded_values: &[&str],
    ) -> CatalogResult<()> {
        if encoded_values.len() != self.columns.len() {
            return Err(crate::CatalogError::Decode(format!(
                "inline row has {} values for {} columns",
                encoded_values.len(),
                self.columns.len()
            )));
        }
        self.record_count += 1;
        self.observe_row_id(row_id);
        for (column, encoded_value) in self.columns.iter().zip(encoded_values.iter()) {
            self.stats
                .entry(column.column_id)
                .or_insert_with(|| LiveColumnStats::new(column.scalar_type))
                .accumulate_encoded(encoded_value, &column.column_type)?;
            accumulate_child_inline_stats(&mut self.stats, column, encoded_value)?;
        }
        Ok(())
    }

    pub(super) fn clear_min_max(&mut self) {
        for stats in self.stats.values_mut() {
            stats.clear_min_max();
        }
    }

    pub(super) fn append_to(&self, out: &mut String) -> CatalogResult<()> {
        writeln!(
            out,
            "inline_table_stats\t{}\t{}",
            self.record_count, self.next_row_id
        )
        .map_err(|error| {
            crate::CatalogError::Decode(format!("failed to render inline table stats: {error}"))
        })?;
        for (column_id, stats) in &self.stats {
            writeln!(
                out,
                "inline_column_stats\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                column_id,
                stats.has_contains_null,
                stats.contains_null,
                stats.min_value.is_some(),
                encode_optional_text(stats.min_value.as_deref()),
                stats.max_value.is_some(),
                encode_optional_text(stats.max_value.as_deref()),
                stats.contains_nan,
                stats.non_null_count > 0
            )
            .map_err(|error| {
                crate::CatalogError::Decode(format!("failed to render inline stats: {error}"))
            })?;
            if let Some(extra_stats) = &stats.extra_stats {
                writeln!(
                    out,
                    "inline_column_extra_stats\t{}\t{}",
                    column_id, extra_stats
                )
                .map_err(|error| {
                    crate::CatalogError::Decode(format!(
                        "failed to render inline extra stats: {error}"
                    ))
                })?;
            }
        }
        Ok(())
    }

    pub(super) fn append_aggregate_to(&self, out: &mut String) -> CatalogResult<()> {
        writeln!(out, "inline_aggregate_stats\t{}", self.record_count).map_err(|error| {
            crate::CatalogError::Decode(format!("failed to render inline aggregate stats: {error}"))
        })?;
        writeln!(out, "inline_aggregate_next_row_id\t{}", self.next_row_id).map_err(|error| {
            crate::CatalogError::Decode(format!(
                "failed to render inline aggregate next row id: {error}"
            ))
        })?;
        for column in &self.columns {
            let stats = self.stats.get(&column.column_id);
            writeln!(
                out,
                "inline_aggregate_column_stats\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                column.column_id,
                stats.map(|stats| stats.non_null_count).unwrap_or(0),
                stats.and_then(|stats| stats.min_value.as_deref()).is_some(),
                encode_optional_text(stats.and_then(|stats| stats.min_value.as_deref())),
                stats.and_then(|stats| stats.max_value.as_deref()).is_some(),
                encode_optional_text(stats.and_then(|stats| stats.max_value.as_deref())),
                stats.is_some_and(|stats| stats.contains_nan)
            )
            .map_err(|error| {
                crate::CatalogError::Decode(format!(
                    "failed to render inline aggregate column stats: {error}"
                ))
            })?;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct LiveColumnStats {
    scalar_type: CatalogScalarType,
    non_null_count: u64,
    pub(super) has_contains_null: bool,
    pub(super) contains_null: bool,
    pub(super) min_value: Option<String>,
    pub(super) max_value: Option<String>,
    pub(super) extra_stats: Option<InlineGeometryStats>,
    pub(super) contains_nan: bool,
    invalid_extrema: bool,
}

impl LiveColumnStats {
    pub(super) fn new(scalar_type: CatalogScalarType) -> Self {
        Self {
            scalar_type,
            ..Self::default()
        }
    }

    pub(super) fn accumulate_encoded(
        &mut self,
        encoded: &str,
        column_type: &str,
    ) -> CatalogResult<()> {
        self.has_contains_null = true;
        let value = match decode_inline_stats_value(encoded)? {
            InlineStatsValue::Null => {
                self.accumulate_null();
                return Ok(());
            }
            InlineStatsValue::Opaque => {
                self.accumulate_opaque();
                return Ok(());
            }
            InlineStatsValue::Comparable(value) => value,
        };
        if column_type.eq_ignore_ascii_case("geometry") {
            self.accumulate_geometry(value);
            return Ok(());
        }
        self.accumulate_comparable(value);
        Ok(())
    }

    pub(super) fn accumulate_null(&mut self) {
        self.has_contains_null = true;
        self.contains_null = true;
    }

    pub(super) fn accumulate_opaque(&mut self) {
        self.has_contains_null = true;
        self.non_null_count += 1;
        self.invalidate_extrema();
    }

    pub(super) fn accumulate_unknown(&mut self) {
        self.has_contains_null = true;
        self.contains_null = true;
        self.non_null_count += 1;
        self.invalidate_extrema();
    }

    pub(super) fn accumulate_comparable(&mut self, value: String) {
        self.has_contains_null = true;
        self.non_null_count += 1;
        if self.scalar_type.is_float() && value.trim().eq_ignore_ascii_case("nan") {
            self.contains_nan = true;
            return;
        }
        // The column can be a DOUBLE by now, and the text of a FLOAT names
        // another DOUBLE.
        let value = match self.scalar_type {
            CatalogScalarType::Float32 => widen_float(&value).unwrap_or(value),
            _ => value,
        };
        if self.invalid_extrema || compare_typed_scalars(self.scalar_type, &value, &value).is_none()
        {
            self.invalidate_extrema();
            return;
        }
        if self.min_value.as_deref().is_none_or(|current| {
            compare_typed_scalars(self.scalar_type, &value, current)
                .is_some_and(|ordering| ordering.is_lt())
        }) {
            self.min_value = Some(value.clone());
        }
        if self.max_value.as_deref().is_none_or(|current| {
            compare_typed_scalars(self.scalar_type, &value, current)
                .is_some_and(|ordering| ordering.is_gt())
        }) {
            self.max_value = Some(value);
        }
    }

    fn accumulate_geometry(&mut self, value: String) {
        self.has_contains_null = true;
        self.non_null_count += 1;
        if let Some(stats) = InlineGeometryStats::parse_wkt(&value) {
            match &mut self.extra_stats {
                Some(current) => current.merge(stats),
                None => self.extra_stats = Some(stats),
            }
        }
    }

    fn clear_min_max(&mut self) {
        self.min_value = None;
        self.max_value = None;
    }

    fn invalidate_extrema(&mut self) {
        self.clear_min_max();
        self.invalid_extrema = true;
    }
}
