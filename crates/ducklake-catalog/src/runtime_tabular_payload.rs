use std::borrow::Cow;

use crate::{CatalogError, CatalogResult};

const INLINE_FIELD_CAPACITY: usize = 16;

pub(crate) struct TabularPayload<'a> {
    operation: &'static str,
    lines: std::str::Lines<'a>,
}

impl<'a> TabularPayload<'a> {
    pub(crate) fn new(operation: &'static str, payload: &'a [u8]) -> CatalogResult<Self> {
        let text = std::str::from_utf8(payload).map_err(|error| {
            CatalogError::Decode(format!("{operation} payload is not valid utf-8: {error}"))
        })?;
        Ok(Self {
            operation,
            lines: text.lines(),
        })
    }
}

impl<'a> Iterator for TabularPayload<'a> {
    type Item = CatalogResult<TabularRow<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        for line in self.lines.by_ref() {
            if line.is_empty() {
                continue;
            }
            return Some(Ok(TabularRow {
                operation: self.operation,
                line,
            }));
        }
        None
    }
}

pub(crate) struct TabularRow<'a> {
    operation: &'static str,
    line: &'a str,
}

impl<'a> TabularRow<'a> {
    pub(crate) fn line(&self) -> &'a str {
        self.line
    }

    pub(crate) fn fields(&self) -> TabularFields<'a> {
        TabularFields::new(self.line)
    }

    pub(crate) fn has_fields(&self, first: &str, second_present: bool) -> bool {
        let mut fields = self.line.split('\t');
        if fields.next() != Some(first) {
            return false;
        }
        if second_present && fields.next().is_none() {
            return false;
        }
        fields.next().is_none()
    }

    pub(crate) fn invalid(&self) -> CatalogError {
        CatalogError::Decode(format!(
            "{} payload has invalid row: {}",
            self.operation, self.line
        ))
    }
}

pub(crate) struct TabularFields<'a> {
    inline: [&'a str; INLINE_FIELD_CAPACITY],
    len: usize,
    overflow: Option<Vec<&'a str>>,
}

impl<'a> TabularFields<'a> {
    pub(crate) fn new(line: &'a str) -> Self {
        let mut inline = [""; INLINE_FIELD_CAPACITY];
        let mut len = 0;
        let mut fields = line.split('\t');
        while len < INLINE_FIELD_CAPACITY {
            let Some(field) = fields.next() else {
                return Self {
                    inline,
                    len,
                    overflow: None,
                };
            };
            inline[len] = field;
            len += 1;
        }
        let Some(first_overflow) = fields.next() else {
            return Self {
                inline,
                len,
                overflow: None,
            };
        };
        let mut overflow = Vec::with_capacity(INLINE_FIELD_CAPACITY + 1);
        overflow.extend(inline);
        overflow.push(first_overflow);
        overflow.extend(fields);
        Self {
            inline,
            len,
            overflow: Some(overflow),
        }
    }

    pub(crate) fn as_slice(&self) -> &[&'a str] {
        match &self.overflow {
            Some(fields) => fields,
            None => &self.inline[..self.len],
        }
    }
}

/// Starts an escape in a text field. The C++ side of the format is
/// `aux_catalog_tabular_payload.hpp`.
const ESCAPE: char = '\x1a';

/// Text for a field where an empty field means that there is no value.
pub(crate) fn encode_text(value: &str) -> Cow<'_, str> {
    if value.is_empty() {
        return Cow::Borrowed("\x1ae");
    }
    if !value.contains(['\t', '\n', '\r', '\x1f', ESCAPE]) {
        return Cow::Borrowed(value);
    }
    let mut encoded = String::with_capacity(value.len() + 2);
    for character in value.chars() {
        let escaped = match character {
            '\t' => 't',
            '\n' => 'n',
            '\r' => 'r',
            '\x1f' => 'u',
            ESCAPE => ESCAPE,
            _ => {
                encoded.push(character);
                continue;
            }
        };
        encoded.push(ESCAPE);
        encoded.push(escaped);
    }
    Cow::Owned(encoded)
}

pub(crate) fn encode_optional_text(value: Option<&str>) -> Cow<'_, str> {
    value.map_or(Cow::Borrowed(""), encode_text)
}

pub(crate) fn decode_text(field: &str) -> Cow<'_, str> {
    if !field.contains(ESCAPE) {
        return Cow::Borrowed(field);
    }
    let mut decoded = String::with_capacity(field.len());
    let mut characters = field.chars();
    while let Some(character) = characters.next() {
        if character != ESCAPE {
            decoded.push(character);
            continue;
        }
        match characters.next() {
            Some('t') => decoded.push('\t'),
            Some('n') => decoded.push('\n'),
            Some('r') => decoded.push('\r'),
            Some('u') => decoded.push('\x1f'),
            Some('e') => {}
            Some(other) => decoded.push(other),
            None => decoded.push(ESCAPE),
        }
    }
    Cow::Owned(decoded)
}

pub(crate) fn decode_optional_text(field: &str) -> Option<String> {
    (!field.is_empty()).then(|| decode_text(field).into_owned())
}

pub(crate) fn optional_u64_field(
    operation: &'static str,
    value: &str,
    field: &str,
) -> CatalogResult<Option<u64>> {
    if value.is_empty() {
        return Ok(None);
    }
    Ok(Some(parse_u64_field(operation, value, field)?))
}

pub(crate) fn parse_u64_field(
    operation: &'static str,
    value: &str,
    field: &str,
) -> CatalogResult<u64> {
    value.parse::<u64>().map_err(|error| {
        CatalogError::Decode(format!(
            "{operation} payload has invalid {field} {value}: {error}"
        ))
    })
}

pub(crate) fn parse_uuid_u128_field(
    operation: &'static str,
    value: &str,
    field: &str,
) -> CatalogResult<u128> {
    let compact = value.replace('-', "");
    if compact.len() != 32 || !compact.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(CatalogError::Decode(format!(
            "{operation} payload has invalid {field} {value}"
        )));
    }
    u128::from_str_radix(&compact, 16).map_err(|error| {
        CatalogError::Decode(format!(
            "{operation} payload has invalid {field} {value}: {error}"
        ))
    })
}

pub(crate) fn parse_u32_field(
    operation: &'static str,
    value: &str,
    field: &str,
) -> CatalogResult<u32> {
    value.parse::<u32>().map_err(|error| {
        CatalogError::Decode(format!(
            "{operation} payload has invalid {field} {value}: {error}"
        ))
    })
}

pub(crate) fn parse_bool_field(
    operation: &'static str,
    value: &str,
    field: &str,
) -> CatalogResult<bool> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(CatalogError::Decode(format!(
            "{operation} payload has invalid {field} {value}"
        ))),
    }
}

pub(crate) fn empty_to_none(value: &str) -> Option<String> {
    if value.is_empty() {
        None
    } else {
        Some(value.to_owned())
    }
}

pub(crate) fn default_value_to_option(value: &str, default_value_type: &str) -> Option<String> {
    if default_value_type == "literal" && value == "NULL" {
        None
    } else {
        Some(value.to_owned())
    }
}

#[cfg(test)]
#[path = "runtime_tabular_payload_tests.rs"]
mod runtime_tabular_payload_tests;
