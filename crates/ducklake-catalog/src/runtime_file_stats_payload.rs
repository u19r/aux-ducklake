//! The payload row that carries the statistics of one column of a data file.

use std::fmt::Write as _;

use crate::{
    CatalogError, CatalogResult, ColumnId, DataFileId, ExactBounds, FileColumnStatsRow, TableId,
    runtime_tabular_payload::{
        decode_optional_text, encode_optional_text, optional_u64_field, parse_u64_field,
    },
};

pub(crate) const FILE_COLUMN_STATS: &str = "file_column_stats";

/// Parses the fields that follow the row name.
pub(crate) fn parse_file_column_stats(
    operation: &'static str,
    fields: &[&str; 11],
) -> CatalogResult<FileColumnStatsRow> {
    let [
        data_file_id,
        table_id,
        column_id,
        value_count,
        null_count,
        min_value,
        max_value,
        extra_stats,
        contains_nan,
        min_is_exact,
        max_is_exact,
    ] = fields;
    let flag = |value: &str, name: &str| {
        parse_flag(value)
            .ok_or_else(|| CatalogError::Decode(format!("{operation} has invalid {name} {value}")))
    };
    Ok(FileColumnStatsRow::new(
        DataFileId(parse_u64_field(
            operation,
            data_file_id,
            "file column stats data file id",
        )?),
        TableId(parse_u64_field(
            operation,
            table_id,
            "file column stats table id",
        )?),
        ColumnId(parse_u64_field(
            operation,
            column_id,
            "file column stats column id",
        )?),
        optional_u64_field(operation, null_count, "file column stats null count")?
            .unwrap_or_default(),
        decode_optional_text(min_value),
        decode_optional_text(max_value),
    )
    .with_value_count(optional_u64_field(
        operation,
        value_count,
        "file column stats value count",
    )?)
    .with_extra_stats(decode_optional_text(extra_stats))
    .with_contains_nan(flag(contains_nan, "contains_nan")?)
    .with_exact_bounds(ExactBounds {
        min: flag(min_is_exact, "min_is_exact")?.unwrap_or_default(),
        max: flag(max_is_exact, "max_is_exact")?.unwrap_or_default(),
    }))
}

/// An empty flag is unknown.
fn parse_flag(value: &str) -> Option<Option<bool>> {
    match value {
        "" => Some(None),
        "true" => Some(Some(true)),
        "false" => Some(Some(false)),
        _ => None,
    }
}

pub(crate) fn append_file_column_stats(out: &mut String, row: &FileColumnStatsRow) {
    let count = |count: Option<u64>| count.map(|count| count.to_string()).unwrap_or_default();
    writeln!(
        out,
        "{FILE_COLUMN_STATS}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
        row.data_file_id.0,
        row.table_id.0,
        row.column_id.0,
        count(row.value_count),
        count(row.known_null_count()),
        encode_optional_text(row.min_value.as_deref()),
        encode_optional_text(row.max_value.as_deref()),
        encode_optional_text(row.extra_stats.as_deref()),
        row.contains_nan
            .map(|value| value.to_string())
            .unwrap_or_default(),
        row.exact_bounds.min,
        row.exact_bounds.max,
    )
    .expect("writing to String cannot fail");
}
