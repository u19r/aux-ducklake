use std::collections::BTreeMap;

use crate::{CatalogResult, runtime_inline_rows::*};

pub(super) fn accumulate_child_inline_stats(
    stats: &mut BTreeMap<u64, LiveColumnStats>,
    column: &InlineStatsColumn,
    encoded: &str,
) -> CatalogResult<()> {
    if column.children.is_empty() {
        return Ok(());
    }
    match decode_inline_stats_value(encoded)? {
        InlineStatsValue::Null => {
            accumulate_nested(stats, column, &LiveColumnStats::accumulate_null)
        }
        InlineStatsValue::Opaque => {
            accumulate_nested(stats, column, &LiveColumnStats::accumulate_unknown);
        }
        InlineStatsValue::Comparable(value) => accumulate_nested_text(stats, column, &value),
    }
    Ok(())
}

/// Applies one observation to every field below a column.
fn accumulate_nested(
    stats: &mut BTreeMap<u64, LiveColumnStats>,
    column: &InlineStatsColumn,
    observe: &impl Fn(&mut LiveColumnStats),
) {
    for child in &column.children {
        observe(column_stats(stats, child));
        accumulate_nested(stats, child, observe);
    }
}

fn column_stats<'a>(
    stats: &'a mut BTreeMap<u64, LiveColumnStats>,
    column: &InlineStatsColumn,
) -> &'a mut LiveColumnStats {
    stats
        .entry(column.column_id)
        .or_insert_with(|| LiveColumnStats::new(column.scalar_type))
}

/// Observes the fields of a nested value from DuckDB's text of it. Text that
/// does not have the expected form leaves the fields without bounds.
fn accumulate_nested_text(
    stats: &mut BTreeMap<u64, LiveColumnStats>,
    column: &InlineStatsColumn,
    value: &str,
) {
    let type_name = column.column_type.to_ascii_lowercase();
    let is_observed = if type_name == "list" || type_name.ends_with(']') {
        accumulate_list_text(stats, column, value)
    } else if type_name == "map" || type_name.starts_with("map(") {
        accumulate_map_text(stats, column, value)
    } else if type_name == "struct" || type_name.starts_with("struct(") {
        accumulate_struct_text(stats, column, value)
    } else {
        None
    };
    if is_observed.is_none() {
        accumulate_nested(stats, column, &LiveColumnStats::accumulate_unknown);
    }
}

fn accumulate_list_text(
    stats: &mut BTreeMap<u64, LiveColumnStats>,
    column: &InlineStatsColumn,
    value: &str,
) -> Option<()> {
    let [child] = column.children.as_slice() else {
        return None;
    };
    for item in parse_inline_list_values(value)? {
        accumulate_inline_text_value(stats, child, item);
    }
    Some(())
}

fn accumulate_map_text(
    stats: &mut BTreeMap<u64, LiveColumnStats>,
    column: &InlineStatsColumn,
    value: &str,
) -> Option<()> {
    let [key_column, value_column] = column.children.as_slice() else {
        return None;
    };
    for (key, value) in parse_inline_entries(value, '=')? {
        accumulate_inline_text_value(stats, key_column, key);
        accumulate_inline_text_value(stats, value_column, value);
    }
    Some(())
}

fn accumulate_struct_text(
    stats: &mut BTreeMap<u64, LiveColumnStats>,
    column: &InlineStatsColumn,
    value: &str,
) -> Option<()> {
    let fields = parse_inline_entries(value, ':')?
        .into_iter()
        .map(|(name, value)| (unquote_inline_scalar(name), value))
        .collect::<Vec<_>>();
    for child in &column.children {
        let text = fields
            .iter()
            .find(|(name, _)| name == &child.name)
            .map_or("NULL", |(_, value)| *value);
        accumulate_inline_text_value(stats, child, text);
    }
    Some(())
}

fn accumulate_inline_text_value(
    stats: &mut BTreeMap<u64, LiveColumnStats>,
    column: &InlineStatsColumn,
    value: &str,
) {
    if value.eq_ignore_ascii_case("NULL") {
        column_stats(stats, column).accumulate_null();
        accumulate_nested(stats, column, &LiveColumnStats::accumulate_null);
        return;
    }
    let text = unquote_inline_scalar(value);
    if column.children.is_empty() {
        column_stats(stats, column).accumulate_comparable(text);
    } else {
        column_stats(stats, column).accumulate_opaque();
        accumulate_nested_text(stats, column, &text);
    }
}

fn parse_inline_list_values(value: &str) -> Option<Vec<&str>> {
    let inner = value.trim().strip_prefix('[')?.strip_suffix(']')?;
    Some(split_inline_top_level(inner, ','))
}

/// The names and values of a STRUCT, or the keys and values of a MAP.
fn parse_inline_entries(value: &str, separator: char) -> Option<Vec<(&str, &str)>> {
    let inner = value.trim().strip_prefix('{')?.strip_suffix('}')?;
    split_inline_top_level(inner, ',')
        .into_iter()
        .map(|entry| {
            let name = split_inline_top_level(entry, separator).first().copied()?;
            let value = entry[name.len()..].trim_start().strip_prefix(separator)?;
            Some((name, value.trim()))
        })
        .collect()
}

/// Splits DuckDB's text of a nested value at the separators outside of quotes
/// and brackets. Inside quotes a backslash escapes the next character.
fn split_inline_top_level(value: &str, separator: char) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut quote = false;
    let mut depth = 0u32;
    let mut characters = value.char_indices();
    while let Some((index, ch)) = characters.next() {
        match ch {
            '\\' if quote => {
                characters.next();
            }
            '\'' => quote = !quote,
            '[' | '{' if !quote => depth += 1,
            ']' | '}' if !quote && depth > 0 => depth -= 1,
            _ if ch == separator && !quote && depth == 0 => {
                parts.push(value[start..index].trim());
                start = index + ch.len_utf8();
            }
            _ => {}
        }
    }
    let tail = value[start..].trim();
    if !tail.is_empty() {
        parts.push(tail);
    }
    parts
}

fn unquote_inline_scalar(value: &str) -> String {
    let trimmed = value.trim();
    if trimmed.len() >= 2 && trimmed.starts_with('\'') && trimmed.ends_with('\'') {
        let mut text = String::with_capacity(trimmed.len());
        let mut characters = trimmed[1..trimmed.len() - 1].chars();
        while let Some(ch) = characters.next() {
            match ch {
                '\\' => text.extend(characters.next()),
                _ => text.push(ch),
            }
        }
        text
    } else {
        trimmed.to_owned()
    }
}

pub(super) enum InlineStatsValue {
    Null,
    Opaque,
    Comparable(String),
}

pub(super) fn decode_inline_stats_value(encoded: &str) -> CatalogResult<InlineStatsValue> {
    if encoded == "n:" {
        return Ok(InlineStatsValue::Null);
    }
    if let Some(value) = encoded.strip_prefix("i:") {
        return Ok(InlineStatsValue::Comparable(value.to_owned()));
    }
    if let Some(value) = encoded.strip_prefix("s:") {
        return Ok(InlineStatsValue::Comparable(hex_decode(value)?));
    }
    if let Some(value) = encoded.strip_prefix("v:") {
        return Ok(InlineStatsValue::Comparable(hex_decode(value)?));
    }
    if encoded.starts_with("x:") || encoded.starts_with("d:") {
        return Ok(InlineStatsValue::Opaque);
    }
    match encoded {
        "b:0" => Ok(InlineStatsValue::Comparable("false".to_owned())),
        "b:1" => Ok(InlineStatsValue::Comparable("true".to_owned())),
        _ => Err(crate::CatalogError::Decode(format!(
            "inline stats payload has invalid value: {encoded}"
        ))),
    }
}

pub(super) fn hex_decode(value: &str) -> CatalogResult<String> {
    if !value.len().is_multiple_of(2) {
        return Err(crate::CatalogError::Decode(
            "inline stats payload has odd-length hex".to_owned(),
        ));
    }
    let mut bytes = Vec::with_capacity(value.len() / 2);
    for chunk in value.as_bytes().as_chunks::<2>().0 {
        let high = hex_nibble(chunk[0])?;
        let low = hex_nibble(chunk[1])?;
        bytes.push((high << 4) | low);
    }
    String::from_utf8(bytes).map_err(|error| {
        crate::CatalogError::Decode(format!("inline stats payload is not utf8: {error}"))
    })
}

pub(super) fn hex_nibble(byte: u8) -> CatalogResult<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(crate::CatalogError::Decode(
            "inline stats payload has invalid hex".to_owned(),
        )),
    }
}
