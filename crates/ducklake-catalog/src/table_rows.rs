use std::collections::BTreeMap;

use crate::{
    CatalogError, CatalogResult, ValidityWindow,
    ids::{CatalogOrderId, ColumnId, SchemaId, TableId},
    rows::{STORED_ORDER_LEN, decode_stored_order, encode_stored_order},
    table_partition_rows::{TablePartitionFieldRow, TablePartitionRow},
    table_sort_rows::{TableSortFieldRow, TableSortRow},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableColumnRow {
    pub column_id: ColumnId,
    pub name: String,
    pub column_type: String,
    pub nulls_allowed: bool,
    pub parent_id: Option<ColumnId>,
    pub comment: Option<String>,
    pub initial_default: Option<String>,
    pub default_value: Option<String>,
    pub default_value_type: String,
    pub created_with_table: bool,
}

impl TableColumnRow {
    #[must_use]
    pub fn new(
        column_id: ColumnId,
        name: impl Into<String>,
        column_type: impl Into<String>,
        nulls_allowed: bool,
        parent_id: Option<ColumnId>,
    ) -> Self {
        Self {
            column_id,
            name: name.into(),
            column_type: column_type.into(),
            nulls_allowed,
            parent_id,
            comment: None,
            initial_default: None,
            default_value: None,
            default_value_type: "literal".to_owned(),
            created_with_table: true,
        }
    }

    #[must_use]
    pub fn with_comment(mut self, comment: Option<impl Into<String>>) -> Self {
        self.comment = comment.map(Into::into);
        self
    }

    #[must_use]
    pub fn with_default_metadata(
        mut self,
        initial_default: Option<impl Into<String>>,
        default_value: Option<impl Into<String>>,
        default_value_type: impl Into<String>,
    ) -> Self {
        self.initial_default = initial_default.map(Into::into);
        self.default_value = default_value.map(Into::into);
        self.default_value_type = default_value_type.into();
        self
    }

    #[must_use]
    pub fn with_created_with_table(mut self, created_with_table: bool) -> Self {
        self.created_with_table = created_with_table;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlinedTableRow {
    pub table_name: String,
    pub schema_version: u64,
}

impl InlinedTableRow {
    #[must_use]
    pub fn new(table_name: impl Into<String>, schema_version: u64) -> Self {
        Self {
            table_name: table_name.into(),
            schema_version,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRow {
    pub table_id: TableId,
    pub schema_id: SchemaId,
    pub uuid: String,
    pub name: String,
    pub path: String,
    pub comment: Option<String>,
    pub columns: Vec<TableColumnRow>,
    pub inlined_data_tables: Vec<InlinedTableRow>,
    pub partition: Option<TablePartitionRow>,
    pub sort: Option<TableSortRow>,
    pub validity: ValidityWindow,
}

impl TableRow {
    const VERSION: u8 = 9;
    #[cfg(feature = "foundationdb")]
    pub(crate) const BEGIN_ORDER_BYTES_OFFSET: usize = 1 + 8 + 8 + 1;
    #[cfg(feature = "foundationdb")]
    pub(crate) const END_ORDER_BYTES_OFFSET: usize =
        Self::BEGIN_ORDER_BYTES_OFFSET + STORED_ORDER_LEN + 1;

    #[must_use]
    pub fn new(table_id: TableId, name: impl Into<String>, begin_order: CatalogOrderId) -> Self {
        Self {
            table_id,
            schema_id: SchemaId(0),
            uuid: String::new(),
            name: name.into(),
            path: String::new(),
            comment: None,
            columns: Vec::new(),
            inlined_data_tables: Vec::new(),
            partition: None,
            sort: None,
            validity: ValidityWindow::new(begin_order, None),
        }
    }

    #[must_use]
    pub fn with_catalog_metadata(
        table_id: TableId,
        schema_id: SchemaId,
        uuid: impl Into<String>,
        name: impl Into<String>,
        path: impl Into<String>,
        columns: Vec<TableColumnRow>,
        begin_order: CatalogOrderId,
    ) -> Self {
        Self {
            table_id,
            schema_id,
            uuid: uuid.into(),
            name: name.into(),
            path: path.into(),
            comment: None,
            columns,
            inlined_data_tables: Vec::new(),
            partition: None,
            sort: None,
            validity: ValidityWindow::new(begin_order, None),
        }
    }

    #[must_use]
    pub(crate) fn same_user_visible_schema_as(&self, other: &Self) -> bool {
        let mut left = self.clone();
        let mut right = other.clone();
        left.validity = right.validity;
        left.inlined_data_tables.clear();
        right.inlined_data_tables.clear();
        left == right
    }

    /// Whether the columns that both rows have are of the same types.
    pub(crate) fn has_same_column_types_as(&self, other: &Self) -> bool {
        self.columns.iter().all(|column| {
            other
                .columns
                .iter()
                .find(|other| other.column_id == column.column_id)
                .is_none_or(|other| other.column_type == column.column_type)
        })
    }

    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(
            1 + 8
                + 8
                + STORED_ORDER_LEN * 2
                + 1
                + self.uuid.len()
                + self.name.len()
                + self.path.len(),
        );
        out.push(Self::VERSION);
        out.extend_from_slice(&self.table_id.0.to_be_bytes());
        out.extend_from_slice(&self.schema_id.0.to_be_bytes());
        encode_stored_order(&mut out, self.validity.begin_order);
        match self.validity.end_order {
            Some(end_order) => {
                out.push(1);
                encode_stored_order(&mut out, end_order);
            }
            None => {
                out.push(0);
                encode_stored_order(&mut out, CatalogOrderId::uuid_v7(0));
            }
        }
        encode_string(&mut out, &self.uuid);
        encode_string(&mut out, &self.name);
        encode_string(&mut out, &self.path);
        encode_optional_string(&mut out, self.comment.as_deref());
        encode_columns(&mut out, &self.columns);
        out.extend_from_slice(&(self.inlined_data_tables.len() as u32).to_be_bytes());
        for inlined_table in &self.inlined_data_tables {
            encode_string(&mut out, &inlined_table.table_name);
            out.extend_from_slice(&inlined_table.schema_version.to_be_bytes());
        }
        match &self.partition {
            Some(partition) => {
                out.push(1);
                out.extend_from_slice(&partition.partition_id.to_be_bytes());
                out.extend_from_slice(&(partition.fields.len() as u32).to_be_bytes());
                for field in &partition.fields {
                    out.extend_from_slice(&field.partition_key_index.to_be_bytes());
                    out.extend_from_slice(&field.column_id.0.to_be_bytes());
                    encode_string(&mut out, &field.transform);
                }
            }
            None => out.push(0),
        }
        match &self.sort {
            Some(sort) => {
                out.push(1);
                out.extend_from_slice(&sort.sort_id.to_be_bytes());
                out.extend_from_slice(&(sort.fields.len() as u32).to_be_bytes());
                for field in &sort.fields {
                    out.extend_from_slice(&field.sort_key_index.to_be_bytes());
                    encode_string(&mut out, &field.expression);
                    encode_string(&mut out, &field.dialect);
                    encode_string(&mut out, &field.sort_direction);
                    encode_string(&mut out, &field.null_order);
                }
            }
            None => out.push(0),
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> CatalogResult<Self> {
        match bytes.first().copied() {
            Some(Self::VERSION) => {}
            Some(other) => {
                return Err(CatalogError::Decode(format!(
                    "unsupported table row version {other}"
                )));
            }
            None => {
                return Err(CatalogError::Decode(
                    "table row is too short: 0 bytes".to_owned(),
                ));
            }
        }
        let minimum_len = 1 + 8 + 8 + STORED_ORDER_LEN + 1 + STORED_ORDER_LEN;
        if bytes.len() < minimum_len {
            return Err(CatalogError::Decode(format!(
                "table row is too short: {} bytes",
                bytes.len()
            )));
        }
        let table_start = 1;
        let schema_start = table_start + 8;
        let begin_start = schema_start + 8;
        let end_present_index = begin_start + STORED_ORDER_LEN;
        let end_start = end_present_index + 1;
        let mut offset = end_start + STORED_ORDER_LEN;
        let table_id = TableId(u64::from_be_bytes(
            bytes[table_start..schema_start]
                .try_into()
                .map_err(|_| CatalogError::Decode("table id is truncated".to_owned()))?,
        ));
        let schema_id = SchemaId(u64::from_be_bytes(
            bytes[schema_start..begin_start]
                .try_into()
                .map_err(|_| CatalogError::Decode("schema id is truncated".to_owned()))?,
        ));
        let begin_order =
            decode_stored_order(&bytes[begin_start..end_present_index], "begin_order")?;
        let end_order = match bytes[end_present_index] {
            0 => None,
            1 => Some(decode_stored_order(&bytes[end_start..offset], "end_order")?),
            other => {
                return Err(CatalogError::Decode(format!(
                    "invalid table end-order marker {other}"
                )));
            }
        };
        let uuid = decode_string(bytes, &mut offset, "table uuid")?;
        let name = decode_string(bytes, &mut offset, "table name")?;
        let path = decode_string(bytes, &mut offset, "table path")?;
        let comment = decode_optional_string(bytes, &mut offset, "table comment")?;
        let columns = decode_columns(bytes, &mut offset)?;
        let inlined_table_count = decode_u32(bytes, &mut offset, "inlined table count")? as usize;
        let mut inlined_data_tables = Vec::with_capacity(inlined_table_count);
        for _ in 0..inlined_table_count {
            let table_name = decode_string(bytes, &mut offset, "inlined table name")?;
            let schema_version = decode_u64(bytes, &mut offset, "inlined table schema version")?;
            inlined_data_tables.push(InlinedTableRow::new(table_name, schema_version));
        }
        let partition = if decode_bool(bytes, &mut offset, "table partition marker")? {
            let partition_id = decode_u64(bytes, &mut offset, "table partition id")?;
            let field_count =
                decode_u32(bytes, &mut offset, "table partition field count")? as usize;
            let mut fields = Vec::with_capacity(field_count);
            for _ in 0..field_count {
                fields.push(TablePartitionFieldRow::new(
                    decode_u64(bytes, &mut offset, "table partition key index")?,
                    ColumnId(decode_u64(bytes, &mut offset, "table partition column id")?),
                    decode_string(bytes, &mut offset, "table partition transform")?,
                ));
            }
            Some(TablePartitionRow::new(partition_id, fields))
        } else {
            None
        };
        let sort = if decode_bool(bytes, &mut offset, "table sort marker")? {
            let sort_id = decode_u64(bytes, &mut offset, "table sort id")?;
            let field_count = decode_u32(bytes, &mut offset, "table sort field count")? as usize;
            let mut fields = Vec::with_capacity(field_count);
            for _ in 0..field_count {
                fields.push(TableSortFieldRow::new(
                    decode_u64(bytes, &mut offset, "table sort key index")?,
                    decode_string(bytes, &mut offset, "table sort expression")?,
                    decode_string(bytes, &mut offset, "table sort dialect")?,
                    decode_string(bytes, &mut offset, "table sort direction")?,
                    decode_string(bytes, &mut offset, "table sort null order")?,
                ));
            }
            Some(TableSortRow::new(sort_id, fields))
        } else {
            None
        };
        Ok(Self {
            table_id,
            schema_id,
            uuid,
            name,
            path,
            comment,
            columns,
            inlined_data_tables,
            partition,
            sort,
            validity: ValidityWindow::new(begin_order, end_order),
        })
    }
}

const COLUMN_NULLS_ALLOWED: u8 = 1;
const COLUMN_CREATED_WITH_TABLE: u8 = 1 << 1;
const COLUMN_HAS_PARENT: u8 = 1 << 2;
const COLUMN_HAS_COMMENT: u8 = 1 << 3;
const COLUMN_HAS_INITIAL_DEFAULT: u8 = 1 << 4;
const COLUMN_HAS_DEFAULT: u8 = 1 << 5;
const COLUMN_FLAGS: u8 = (1 << 6) - 1;

/// Columns repeat few names and types, so each distinct text is stored once and
/// numbers take only the bytes they need. A row has to fit one FoundationDB
/// value even for a table of thousands of nested columns.
fn encode_columns(out: &mut Vec<u8>, columns: &[TableColumnRow]) {
    let mut texts = BTreeMap::new();
    encode_varint(out, columns.len() as u64);
    for column in columns {
        let optional = [
            (COLUMN_HAS_COMMENT, column.comment.as_deref()),
            (
                COLUMN_HAS_INITIAL_DEFAULT,
                column.initial_default.as_deref(),
            ),
            (COLUMN_HAS_DEFAULT, column.default_value.as_deref()),
        ];
        let mut flags = 0;
        if column.nulls_allowed {
            flags |= COLUMN_NULLS_ALLOWED;
        }
        if column.created_with_table {
            flags |= COLUMN_CREATED_WITH_TABLE;
        }
        if column.parent_id.is_some() {
            flags |= COLUMN_HAS_PARENT;
        }
        for (flag, value) in optional {
            if value.is_some() {
                flags |= flag;
            }
        }
        out.push(flags);
        encode_varint(out, column.column_id.0);
        if let Some(parent_id) = column.parent_id {
            encode_varint(out, parent_id.0);
        }
        encode_repeated_text(out, &mut texts, &column.name);
        encode_repeated_text(out, &mut texts, &column.column_type);
        encode_repeated_text(out, &mut texts, &column.default_value_type);
        for value in optional.into_iter().filter_map(|(_, value)| value) {
            encode_repeated_text(out, &mut texts, value);
        }
    }
}

fn decode_columns(bytes: &[u8], offset: &mut usize) -> CatalogResult<Vec<TableColumnRow>> {
    let mut texts = Vec::new();
    let column_count = decode_varint(bytes, offset, "column count")?;
    let mut columns = Vec::new();
    for _ in 0..column_count {
        let flags = *bytes
            .get(*offset)
            .filter(|flags| **flags & !COLUMN_FLAGS == 0)
            .ok_or_else(|| CatalogError::Decode("column flags are invalid".to_owned()))?;
        *offset += 1;
        let column_id = ColumnId(decode_varint(bytes, offset, "column id")?);
        let parent_id = (flags & COLUMN_HAS_PARENT != 0)
            .then(|| decode_varint(bytes, offset, "column parent id").map(ColumnId))
            .transpose()?;
        let name = decode_repeated_text(bytes, offset, &mut texts, "column name")?;
        let column_type = decode_repeated_text(bytes, offset, &mut texts, "column type")?;
        let default_value_type =
            decode_repeated_text(bytes, offset, &mut texts, "column default value type")?;
        let mut optional_text = |flag, label| {
            (flags & flag != 0)
                .then(|| decode_repeated_text(bytes, offset, &mut texts, label))
                .transpose()
        };
        let comment = optional_text(COLUMN_HAS_COMMENT, "column comment")?;
        let initial_default = optional_text(COLUMN_HAS_INITIAL_DEFAULT, "column initial default")?;
        let default_value = optional_text(COLUMN_HAS_DEFAULT, "column default value")?;
        columns.push(
            TableColumnRow::new(
                column_id,
                name,
                column_type,
                flags & COLUMN_NULLS_ALLOWED != 0,
                parent_id,
            )
            .with_default_metadata(initial_default, default_value, default_value_type)
            .with_comment(comment)
            .with_created_with_table(flags & COLUMN_CREATED_WITH_TABLE != 0),
        );
    }
    Ok(columns)
}

/// Writes the number of the text among the distinct ones so far, and the text
/// itself the first time.
fn encode_repeated_text<'a>(out: &mut Vec<u8>, texts: &mut BTreeMap<&'a str, u64>, text: &'a str) {
    let next = texts.len() as u64;
    let index = *texts.entry(text).or_insert(next);
    encode_varint(out, index);
    if index == next {
        encode_varint(out, text.len() as u64);
        out.extend_from_slice(text.as_bytes());
    }
}

fn decode_repeated_text(
    bytes: &[u8],
    offset: &mut usize,
    texts: &mut Vec<String>,
    label: &str,
) -> CatalogResult<String> {
    let invalid = || CatalogError::Decode(format!("{label} is invalid"));
    let index = usize::try_from(decode_varint(bytes, offset, label)?).map_err(|_| invalid())?;
    if index == texts.len() {
        let len = usize::try_from(decode_varint(bytes, offset, label)?).map_err(|_| invalid())?;
        let end = offset.checked_add(len).ok_or_else(invalid)?;
        let text = bytes.get(*offset..end).ok_or_else(invalid)?;
        texts.push(String::from_utf8(text.to_vec()).map_err(|_| invalid())?);
        *offset = end;
    }
    texts.get(index).cloned().ok_or_else(invalid)
}

/// Seven bits per byte, lowest first; the top bit marks that more follow.
pub(crate) fn encode_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value & 0x7f) as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

pub(crate) fn decode_varint(bytes: &[u8], offset: &mut usize, label: &str) -> CatalogResult<u64> {
    let mut value = 0_u64;
    for shift in (0..u64::BITS).step_by(7) {
        let byte = *bytes
            .get(*offset)
            .ok_or_else(|| CatalogError::Decode(format!("{label} is truncated")))?;
        *offset += 1;
        let bits = u64::from(byte & 0x7f);
        if (bits << shift) >> shift != bits {
            break;
        }
        value |= bits << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(CatalogError::Decode(format!("{label} exceeds 64 bits")))
}

fn encode_string(out: &mut Vec<u8>, value: &str) {
    out.extend_from_slice(&(value.len() as u32).to_be_bytes());
    out.extend_from_slice(value.as_bytes());
}

fn encode_optional_string(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        Some(value) => {
            out.push(1);
            encode_string(out, value);
        }
        None => out.push(0),
    }
}

fn decode_string(bytes: &[u8], offset: &mut usize, field: &str) -> CatalogResult<String> {
    let len = decode_u32(bytes, offset, field)? as usize;
    let end = offset.saturating_add(len);
    if end > bytes.len() {
        return Err(CatalogError::Decode(format!("{field} is truncated")));
    }
    let value = std::str::from_utf8(&bytes[*offset..end])
        .map_err(|err| CatalogError::Decode(format!("{field} is not utf8: {err}")))?
        .to_owned();
    *offset = end;
    Ok(value)
}

fn decode_optional_string(
    bytes: &[u8],
    offset: &mut usize,
    field: &str,
) -> CatalogResult<Option<String>> {
    let present = decode_bool(bytes, offset, field)?;
    if present {
        decode_string(bytes, offset, field).map(Some)
    } else {
        Ok(None)
    }
}

fn decode_u32(bytes: &[u8], offset: &mut usize, field: &str) -> CatalogResult<u32> {
    let end = offset.saturating_add(4);
    if end > bytes.len() {
        return Err(CatalogError::Decode(format!("{field} is truncated")));
    }
    let value = u32::from_be_bytes(
        bytes[*offset..end]
            .try_into()
            .map_err(|_| CatalogError::Decode(format!("{field} is truncated")))?,
    );
    *offset = end;
    Ok(value)
}

fn decode_u64(bytes: &[u8], offset: &mut usize, field: &str) -> CatalogResult<u64> {
    let end = offset.saturating_add(8);
    if end > bytes.len() {
        return Err(CatalogError::Decode(format!("{field} is truncated")));
    }
    let value = u64::from_be_bytes(
        bytes[*offset..end]
            .try_into()
            .map_err(|_| CatalogError::Decode(format!("{field} is truncated")))?,
    );
    *offset = end;
    Ok(value)
}

fn decode_bool(bytes: &[u8], offset: &mut usize, field: &str) -> CatalogResult<bool> {
    if *offset >= bytes.len() {
        return Err(CatalogError::Decode(format!("{field} is truncated")));
    }
    let value = match bytes[*offset] {
        0 => false,
        1 => true,
        other => {
            return Err(CatalogError::Decode(format!(
                "{field} has invalid bool marker {other}"
            )));
        }
    };
    *offset += 1;
    Ok(value)
}

#[cfg(test)]
#[path = "table_rows_tests.rs"]
mod tests;
