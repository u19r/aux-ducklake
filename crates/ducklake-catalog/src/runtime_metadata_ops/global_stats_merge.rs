use std::collections::BTreeSet;

#[cfg(feature = "foundationdb")]
use crate::{CatalogResult, runtime_metadata_ops::*};

#[cfg(feature = "foundationdb")]
pub(super) fn can_recompute_exact_inline_stats(
    is_rewrite_snapshot: bool,
    rows: &[GlobalStatsFileRow],
) -> bool {
    is_rewrite_snapshot && rows.iter().all(|row| !row.has_deletions)
}

#[cfg(feature = "foundationdb")]
pub(super) fn parse_global_stats_u64(value: &str, field_name: &str) -> CatalogResult<u64> {
    value.parse::<u64>().map_err(|error| {
        crate::CatalogError::Decode(format!(
            "invalid global stats {field_name} '{value}': {error}"
        ))
    })
}

#[cfg(feature = "foundationdb")]
pub(super) fn parse_global_stats_bool(value: &str, field_name: &str) -> CatalogResult<bool> {
    match value {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(crate::CatalogError::Decode(format!(
            "invalid global stats {field_name} '{value}'"
        ))),
    }
}

pub(super) fn merge_global_extra_stats(current: &str, incoming: &str) -> String {
    if current.is_empty() {
        return strip_sql_string_quotes(incoming).to_owned();
    }
    if current.contains("\"bbox\"")
        && incoming.contains("\"bbox\"")
        && let (Some(current_geo), Some(incoming_geo)) = (
            GeoExtraStats::parse(current),
            GeoExtraStats::parse(incoming),
        )
    {
        return current_geo.merged(&incoming_geo).to_json();
    }
    strip_sql_string_quotes(incoming).to_owned()
}

pub(super) fn strip_sql_string_quotes(value: &str) -> &str {
    value
        .strip_prefix('\'')
        .and_then(|value| value.strip_suffix('\''))
        .unwrap_or(value)
}

#[derive(Default)]
pub(super) struct GeoExtraStats {
    xmin: Option<f64>,
    xmax: Option<f64>,
    ymin: Option<f64>,
    ymax: Option<f64>,
    zmin: Option<f64>,
    zmax: Option<f64>,
    mmin: Option<f64>,
    mmax: Option<f64>,
    types: BTreeSet<String>,
}

impl GeoExtraStats {
    fn parse(value: &str) -> Option<Self> {
        let value = strip_sql_string_quotes(value);
        Some(Self {
            xmin: parse_json_number_field(value, "xmin"),
            xmax: parse_json_number_field(value, "xmax"),
            ymin: parse_json_number_field(value, "ymin"),
            ymax: parse_json_number_field(value, "ymax"),
            zmin: parse_json_number_field(value, "zmin"),
            zmax: parse_json_number_field(value, "zmax"),
            mmin: parse_json_number_field(value, "mmin"),
            mmax: parse_json_number_field(value, "mmax"),
            types: parse_json_string_array_field(value, "types")?,
        })
    }

    fn merged(&self, incoming: &Self) -> Self {
        let mut types = self.types.clone();
        types.extend(incoming.types.iter().cloned());
        Self {
            xmin: merge_optional_f64_min(self.xmin, incoming.xmin),
            xmax: merge_optional_f64_max(self.xmax, incoming.xmax),
            ymin: merge_optional_f64_min(self.ymin, incoming.ymin),
            ymax: merge_optional_f64_max(self.ymax, incoming.ymax),
            zmin: merge_optional_f64_min(self.zmin, incoming.zmin),
            zmax: merge_optional_f64_max(self.zmax, incoming.zmax),
            mmin: merge_optional_f64_min(self.mmin, incoming.mmin),
            mmax: merge_optional_f64_max(self.mmax, incoming.mmax),
            types,
        }
    }

    fn to_json(&self) -> String {
        format!(
            "{{\"bbox\": {{\"xmin\": {}, \"xmax\": {}, \"ymin\": {}, \"ymax\": {}, \"zmin\": {}, \"zmax\": {}, \"mmin\": {}, \"mmax\": {}}}, \"types\": [{}]}}",
            json_number_or_null(self.xmin),
            json_number_or_null(self.xmax),
            json_number_or_null(self.ymin),
            json_number_or_null(self.ymax),
            json_number_or_null(self.zmin),
            json_number_or_null(self.zmax),
            json_number_or_null(self.mmin),
            json_number_or_null(self.mmax),
            self.types
                .iter()
                .map(|value| format!("\"{}\"", value.replace('"', "\\\"")))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

pub(super) fn parse_json_number_field(value: &str, field: &str) -> Option<f64> {
    let field_marker = format!("\"{field}\"");
    let start = value.find(&field_marker)?;
    let after_colon =
        value[start + field_marker.len()..].find(':')? + start + field_marker.len() + 1;
    let rest = value[after_colon..].trim_start();
    // DuckDB writes infinite bounds as `inf`, which `f64` parses as well.
    let end = rest
        .find(|ch: char| ch == ',' || ch == '}' || ch.is_whitespace())
        .unwrap_or(rest.len());
    rest[..end].parse::<f64>().ok()
}

pub(super) fn parse_json_string_array_field(value: &str, field: &str) -> Option<BTreeSet<String>> {
    let field_marker = format!("\"{field}\"");
    let start = value.find(&field_marker)?;
    let after_colon =
        value[start + field_marker.len()..].find(':')? + start + field_marker.len() + 1;
    let array_start = value[after_colon..].find('[')? + after_colon + 1;
    let array_end = value[array_start..].find(']')? + array_start;
    let mut result = BTreeSet::new();
    let mut rest = &value[array_start..array_end];
    while let Some(start_quote) = rest.find('"') {
        rest = &rest[start_quote + 1..];
        let end_quote = rest.find('"')?;
        result.insert(rest[..end_quote].to_owned());
        rest = &rest[end_quote + 1..];
    }
    Some(result)
}

pub(super) fn merge_optional_f64_min(left: Option<f64>, right: Option<f64>) -> Option<f64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (Some(value), None) | (None, Some(value)) => Some(value),
        (None, None) => None,
    }
}

pub(super) fn merge_optional_f64_max(left: Option<f64>, right: Option<f64>) -> Option<f64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (Some(value), None) | (None, Some(value)) => Some(value),
        (None, None) => None,
    }
}

pub(super) fn json_number_or_null(value: Option<f64>) -> String {
    value
        .map(|value| format!("{value:?}"))
        .unwrap_or_else(|| "null".to_owned())
}
