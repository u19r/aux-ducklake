use std::time::{SystemTime, UNIX_EPOCH};

use crate::{
    CatalogError, CatalogResult,
    ids::{
        CatalogOrderId, CatalogOrderKind, DataFileId, DeleteFileId, RawSnapshotSequence, TableId,
    },
    row_codec::{RowReader, RowWriter},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRow {
    pub order: CatalogOrderId,
    pub sequence: RawSnapshotSequence,
    pub created_at_micros: i64,
    pub created_by: String,
    pub commit_message: Option<String>,
    pub commit_extra_info: Option<String>,
    /// What DuckLake reports that the commit changed. A commit through the Rust
    /// API leaves it out.
    pub changes_made: Option<String>,
    /// Whether `changes_made` is too long for this row, see `snapshot_changes`.
    pub changes_stored_apart: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SnapshotCommitMetadata {
    pub author: Option<String>,
    pub commit_message: Option<String>,
    pub commit_extra_info: Option<String>,
    pub changes_made: Option<String>,
}

impl SnapshotRow {
    const VERSION: u8 = 5;

    #[must_use]
    pub fn initial(order: CatalogOrderId) -> Self {
        Self {
            changes_made: Some("created_schema:\"main\"".to_owned()),
            ..Self::new(order, RawSnapshotSequence::initial())
        }
    }

    #[must_use]
    pub fn new(order: CatalogOrderId, sequence: RawSnapshotSequence) -> Self {
        Self::with_created_at_micros(order, sequence, current_timestamp_micros())
    }

    #[must_use]
    pub fn with_created_at_micros(
        order: CatalogOrderId,
        sequence: RawSnapshotSequence,
        created_at_micros: i64,
    ) -> Self {
        Self {
            order,
            sequence,
            created_at_micros,
            created_by: "aux-ducklake".to_owned(),
            commit_message: None,
            commit_extra_info: None,
            changes_made: None,
            changes_stored_apart: false,
        }
    }

    #[must_use]
    pub fn with_commit_metadata(
        mut self,
        author: impl Into<String>,
        commit_message: Option<String>,
        commit_extra_info: Option<String>,
    ) -> Self {
        self.created_by = author.into();
        self.commit_message = commit_message;
        self.commit_extra_info = commit_extra_info;
        self
    }

    #[must_use]
    pub fn with_optional_commit_metadata(
        mut self,
        metadata: Option<&SnapshotCommitMetadata>,
    ) -> Self {
        let Some(metadata) = metadata else {
            return self;
        };
        if let Some(author) = metadata.author.as_ref() {
            self.created_by = author.clone();
        }
        self.commit_message = metadata.commit_message.clone();
        self.commit_extra_info = metadata.commit_extra_info.clone();
        self.changes_made = metadata.changes_made.clone();
        self
    }

    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.push(Self::VERSION);
        out.extend_from_slice(&self.order.as_bytes());
        out.extend_from_slice(&self.sequence.to_be_bytes());
        out.extend_from_slice(&self.created_at_micros.to_be_bytes());
        encode_optional_snapshot_string(&mut out, Some(self.created_by.as_str()));
        encode_optional_snapshot_string(&mut out, self.commit_message.as_deref());
        encode_optional_snapshot_string(&mut out, self.commit_extra_info.as_deref());
        encode_optional_snapshot_string(&mut out, self.changes_made.as_deref());
        out.push(u8::from(self.changes_stored_apart));
        out
    }

    pub fn decode(bytes: &[u8]) -> CatalogResult<Self> {
        let minimum_len = 1 + CatalogOrderId::LEN + 8;
        if bytes.len() < minimum_len {
            return Err(CatalogError::Decode(format!(
                "snapshot row is too short: {} bytes",
                bytes.len()
            )));
        }
        if bytes[0] != Self::VERSION {
            return Err(CatalogError::Decode(format!(
                "unsupported snapshot row version {}",
                bytes[0]
            )));
        }
        let order_start = 1;
        let sequence_start = order_start + CatalogOrderId::LEN;
        let timestamp_start = sequence_start + 8;
        let created_by_start = timestamp_start + 8;
        if bytes.len() < created_by_start {
            return Err(CatalogError::Decode(format!(
                "snapshot row is too short: {} bytes",
                bytes.len(),
            )));
        }
        let order = CatalogOrderId::uuid_v7(u128::from_be_bytes(
            bytes[order_start..sequence_start]
                .try_into()
                .map_err(|_| CatalogError::Decode("snapshot order is truncated".to_owned()))?,
        ));
        let sequence = RawSnapshotSequence(u64::from_be_bytes(
            bytes[sequence_start..timestamp_start]
                .try_into()
                .map_err(|_| CatalogError::Decode("snapshot sequence is truncated".to_owned()))?,
        ));
        let created_at_micros = i64::from_be_bytes(
            bytes[timestamp_start..created_by_start]
                .try_into()
                .map_err(|_| CatalogError::Decode("snapshot timestamp is truncated".to_owned()))?,
        );
        let (created_by, offset) =
            decode_optional_snapshot_string(bytes, created_by_start, "created_by")?;
        let (commit_message, offset) =
            decode_optional_snapshot_string(bytes, offset, "commit_message")?;
        let (commit_extra_info, offset) =
            decode_optional_snapshot_string(bytes, offset, "commit_extra_info")?;
        let (changes_made, offset) =
            decode_optional_snapshot_string(bytes, offset, "changes_made")?;
        let changes_stored_apart = match bytes[offset..] {
            [0] => false,
            [1] => true,
            _ => {
                return Err(CatalogError::Decode(
                    "snapshot row has an invalid end".to_owned(),
                ));
            }
        };
        Ok(Self {
            order,
            sequence,
            created_at_micros,
            created_by: created_by.unwrap_or_else(|| "aux-ducklake".to_owned()),
            commit_message,
            commit_extra_info,
            changes_made,
            changes_stored_apart,
        })
    }
}

fn encode_optional_snapshot_string(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        Some(value) => {
            out.push(1);
            let bytes = value.as_bytes();
            out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            out.extend_from_slice(bytes);
        }
        None => {
            out.push(0);
            out.extend_from_slice(&0_u32.to_be_bytes());
        }
    }
}

fn decode_optional_snapshot_string(
    bytes: &[u8],
    offset: usize,
    field: &str,
) -> CatalogResult<(Option<String>, usize)> {
    if bytes.len() < offset + 5 {
        return Err(CatalogError::Decode(format!("{field} is truncated")));
    }
    let present = bytes[offset];
    let len_start = offset + 1;
    let value_start = len_start + 4;
    let len = u32::from_be_bytes(
        bytes[len_start..value_start]
            .try_into()
            .map_err(|_| CatalogError::Decode(format!("{field} length is truncated")))?,
    ) as usize;
    let value_end = value_start + len;
    if bytes.len() < value_end {
        return Err(CatalogError::Decode(format!("{field} bytes are truncated")));
    }
    let value = match present {
        0 if len == 0 => None,
        0 => {
            return Err(CatalogError::Decode(format!(
                "{field} absent marker has nonzero length"
            )));
        }
        1 => Some(
            std::str::from_utf8(&bytes[value_start..value_end])
                .map_err(|err| CatalogError::Decode(format!("{field} is not utf8: {err}")))?
                .to_owned(),
        ),
        other => {
            return Err(CatalogError::Decode(format!(
                "{field} has unsupported marker {other}"
            )));
        }
    };
    Ok((value, value_end))
}

pub(crate) fn current_timestamp_micros() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => clamp_i128_to_i64(
            i128::from(duration.as_secs())
                .saturating_mul(1_000_000)
                .saturating_add(i128::from(duration.subsec_micros())),
        ),
        Err(error) => {
            let duration = error.duration();
            -clamp_i128_to_i64(
                i128::from(duration.as_secs())
                    .saturating_mul(1_000_000)
                    .saturating_add(i128::from(duration.subsec_micros())),
            )
        }
    }
}

fn clamp_i128_to_i64(value: i128) -> i64 {
    value.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValidityWindow {
    pub begin_order: CatalogOrderId,
    pub end_order: Option<CatalogOrderId>,
}

impl ValidityWindow {
    #[must_use]
    pub const fn new(begin_order: CatalogOrderId, end_order: Option<CatalogOrderId>) -> Self {
        Self {
            begin_order,
            end_order,
        }
    }

    #[must_use]
    pub fn is_visible_at(self, snapshot_order: CatalogOrderId) -> bool {
        self.begin_order <= snapshot_order
            && self
                .end_order
                .is_none_or(|end_order| snapshot_order < end_order)
    }
}

pub(crate) const STORED_ORDER_LEN: usize = 1 + CatalogOrderId::LEN;

pub(crate) fn encode_stored_order(out: &mut Vec<u8>, order: CatalogOrderId) {
    out.push(match order.kind() {
        CatalogOrderKind::FdbVersionstamp => 1,
        CatalogOrderKind::UuidV7 => 2,
    });
    out.extend_from_slice(&order.as_bytes());
}

pub(crate) fn decode_stored_order(bytes: &[u8], field: &str) -> CatalogResult<CatalogOrderId> {
    if bytes.len() != STORED_ORDER_LEN {
        return Err(CatalogError::Decode(format!("{field} is truncated")));
    }
    let kind = match bytes[0] {
        1 => CatalogOrderKind::FdbVersionstamp,
        2 => CatalogOrderKind::UuidV7,
        other => {
            return Err(CatalogError::Decode(format!(
                "unsupported {field} order kind {other}"
            )));
        }
    };
    let order_bytes = bytes[1..]
        .try_into()
        .map_err(|_| CatalogError::Decode(format!("{field} is truncated")))?;
    Ok(CatalogOrderId::from_bytes(kind, order_bytes))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataFileRow {
    pub data_file_id: DataFileId,
    pub table_id: TableId,
    pub path: String,
    pub record_count: u64,
    pub file_size_bytes: u64,
    pub footer_size: Option<u64>,
    pub encryption_key: String,
    pub row_id_start: u64,
    pub row_id_start_known: bool,
    pub mapping_id: Option<u64>,
    pub max_partial_order: Option<CatalogOrderId>,
    pub validity: ValidityWindow,
    /// The partition spec that the file's partition values belong to.
    pub partition_id: Option<u64>,
    /// The commit that wrote the file, if the file also stores the rows of
    /// earlier snapshots.
    pub published_order: Option<CatalogOrderId>,
    /// The commit in `validity.end_order` merged the rows into another file.
    pub replaced: bool,
}

impl DataFileRow {
    /// The commit that wrote the newest rows of the file.
    #[must_use]
    pub(crate) fn newest_rows_order(&self) -> CatalogOrderId {
        self.max_partial_order
            .map_or(self.validity.begin_order, |order| {
                order.max(self.validity.begin_order)
            })
    }

    const VERSION: u8 = 10;
    const HAS_END_ORDER: u8 = 1;
    const HAS_MAX_PARTIAL_ORDER: u8 = 1 << 1;
    const HAS_PUBLISHED_ORDER: u8 = 1 << 2;
    /// One value can hold a single versionstamp, so a file that also holds rows
    /// of its own commit takes both orders from `max_partial_order`.
    const PUBLISHED_WITH_LAST_ROW: u8 = 1 << 3;
    const REPLACED: u8 = 1 << 4;
    const ROW_ID_START_KNOWN: u8 = 1 << 5;
    const HAS_MAPPING: u8 = 1 << 6;
    const HAS_FOOTER_SIZE: u8 = 1 << 7;
    const HAS_PARTITION: u8 = 1;
    const HAS_ENCRYPTION_KEY: u8 = 1 << 1;
    /// The version, two bytes of flags and the kind of the order.
    #[cfg_attr(not(feature = "foundationdb"), allow(dead_code))]
    pub(crate) const BEGIN_ORDER_BYTES_OFFSET: usize = 1 + 2 + 1;
    #[cfg_attr(not(feature = "foundationdb"), allow(dead_code))]
    pub(crate) const END_ORDER_BYTES_OFFSET: usize =
        Self::BEGIN_ORDER_BYTES_OFFSET + STORED_ORDER_LEN;

    #[cfg_attr(not(feature = "foundationdb"), allow(dead_code))]
    pub(crate) fn max_partial_order_bytes_offset(&self) -> usize {
        Self::END_ORDER_BYTES_OFFSET + self.validity.end_order.map_or(0, |_| STORED_ORDER_LEN)
    }

    #[cfg_attr(not(feature = "foundationdb"), allow(dead_code))]
    pub(crate) fn published_order_bytes_offset(&self) -> usize {
        self.max_partial_order_bytes_offset()
            + self.max_partial_order.map_or(0, |_| STORED_ORDER_LEN)
    }

    #[must_use]
    pub fn new(
        data_file_id: DataFileId,
        table_id: TableId,
        path: impl Into<String>,
        record_count: u64,
        file_size_bytes: u64,
        begin_order: CatalogOrderId,
    ) -> Self {
        Self {
            data_file_id,
            table_id,
            path: path.into(),
            record_count,
            file_size_bytes,
            footer_size: None,
            encryption_key: String::new(),
            row_id_start: 0,
            row_id_start_known: false,
            mapping_id: None,
            max_partial_order: None,
            validity: ValidityWindow::new(begin_order, None),
            partition_id: None,
            published_order: None,
            replaced: false,
        }
    }

    #[must_use]
    pub fn with_row_id_start(mut self, row_id_start: u64) -> Self {
        self.row_id_start = row_id_start;
        self.row_id_start_known = true;
        self
    }

    #[must_use]
    pub fn with_mapping_id(mut self, mapping_id: Option<u64>) -> Self {
        self.mapping_id = mapping_id;
        self
    }

    #[must_use]
    pub fn with_partition_id(mut self, partition_id: Option<u64>) -> Self {
        self.partition_id = partition_id;
        self
    }

    #[must_use]
    pub fn with_footer_size(mut self, footer_size: Option<u64>) -> Self {
        self.footer_size = footer_size;
        self
    }

    #[must_use]
    pub fn with_encryption_key(mut self, encryption_key: impl Into<String>) -> Self {
        self.encryption_key = encryption_key.into();
        self
    }

    #[must_use]
    pub fn with_begin_order(mut self, begin_order: CatalogOrderId) -> Self {
        self.validity.begin_order = begin_order;
        self
    }

    #[must_use]
    pub fn with_max_partial_order(mut self, max_partial_order: Option<CatalogOrderId>) -> Self {
        self.max_partial_order = max_partial_order;
        self
    }

    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let published_with_last_row =
            self.published_order.is_some() && self.published_order == self.max_partial_order;
        let own_published_order = self.published_order.filter(|_| !published_with_last_row);
        let flag = |is_set: bool, flag: u8| if is_set { flag } else { 0 };
        let mut out = RowWriter::new(
            Self::VERSION,
            3 + STORED_ORDER_LEN * 4 + 32 + self.encryption_key.len() + self.path.len(),
        );
        out.flags([
            flag(self.validity.end_order.is_some(), Self::HAS_END_ORDER)
                | flag(
                    self.max_partial_order.is_some(),
                    Self::HAS_MAX_PARTIAL_ORDER,
                )
                | flag(own_published_order.is_some(), Self::HAS_PUBLISHED_ORDER)
                | flag(published_with_last_row, Self::PUBLISHED_WITH_LAST_ROW)
                | flag(self.replaced, Self::REPLACED)
                | flag(self.row_id_start_known, Self::ROW_ID_START_KNOWN)
                | flag(self.mapping_id.is_some(), Self::HAS_MAPPING)
                | flag(self.footer_size.is_some(), Self::HAS_FOOTER_SIZE),
            flag(self.partition_id.is_some(), Self::HAS_PARTITION)
                | flag(!self.encryption_key.is_empty(), Self::HAS_ENCRYPTION_KEY),
        ]);
        out.order(self.validity.begin_order);
        for order in [
            self.validity.end_order,
            self.max_partial_order,
            own_published_order,
        ]
        .into_iter()
        .flatten()
        {
            out.order(order);
        }
        out.number(self.data_file_id.0);
        out.number(self.table_id.0);
        out.number(self.record_count);
        out.number(self.file_size_bytes);
        out.number(self.row_id_start);
        for value in [self.mapping_id, self.footer_size, self.partition_id]
            .into_iter()
            .flatten()
        {
            out.number(value);
        }
        if !self.encryption_key.is_empty() {
            out.text(&self.encryption_key);
        }
        out.finish_with_text(&self.path)
    }

    pub fn decode(bytes: &[u8]) -> CatalogResult<Self> {
        let mut row = RowReader::new(bytes, Self::VERSION, "data file")?;
        let [orders, details] = row.flags()?;
        let begin_order = row.order("begin order")?;
        let end_order = (orders & Self::HAS_END_ORDER != 0)
            .then(|| row.order("end order"))
            .transpose()?;
        let max_partial_order = (orders & Self::HAS_MAX_PARTIAL_ORDER != 0)
            .then(|| row.order("max partial order"))
            .transpose()?;
        let own_published_order = (orders & Self::HAS_PUBLISHED_ORDER != 0)
            .then(|| row.order("published order"))
            .transpose()?;
        Ok(Self {
            validity: ValidityWindow::new(begin_order, end_order),
            max_partial_order,
            published_order: if orders & Self::PUBLISHED_WITH_LAST_ROW != 0 {
                max_partial_order
            } else {
                own_published_order
            },
            replaced: orders & Self::REPLACED != 0,
            row_id_start_known: orders & Self::ROW_ID_START_KNOWN != 0,
            data_file_id: DataFileId(row.number("id")?),
            table_id: TableId(row.number("table id")?),
            record_count: row.number("record count")?,
            file_size_bytes: row.number("size")?,
            row_id_start: row.number("row id start")?,
            mapping_id: (orders & Self::HAS_MAPPING != 0)
                .then(|| row.number("mapping id"))
                .transpose()?,
            footer_size: (orders & Self::HAS_FOOTER_SIZE != 0)
                .then(|| row.number("footer size"))
                .transpose()?,
            partition_id: (details & Self::HAS_PARTITION != 0)
                .then(|| row.number("partition id"))
                .transpose()?,
            encryption_key: if details & Self::HAS_ENCRYPTION_KEY != 0 {
                row.text("encryption key")?.to_owned()
            } else {
                String::new()
            },
            path: row.finish_with_text("path")?.to_owned(),
        })
    }
}

/// How a delete file stores the deleted row positions.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DeleteFileFormat {
    /// A Parquet file of positions.
    #[default]
    Parquet,
    /// A deletion vector in a Puffin file.
    Puffin,
}

impl DeleteFileFormat {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Puffin => "puffin",
        }
    }

    pub fn parse(value: &str) -> CatalogResult<Self> {
        match value {
            "parquet" => Ok(Self::Parquet),
            "puffin" => Ok(Self::Puffin),
            other => Err(CatalogError::Decode(format!(
                "unsupported delete file format {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteFileRow {
    pub delete_file_id: DeleteFileId,
    pub data_file_id: DataFileId,
    pub path: String,
    pub record_count: u64,
    pub file_size_bytes: u64,
    pub footer_size: u64,
    pub format: DeleteFileFormat,
    pub encryption_key: String,
    pub validity: ValidityWindow,
    pub max_partial_order: Option<CatalogOrderId>,
}

impl DeleteFileRow {
    const VERSION: u8 = 6;
    const HAS_END_ORDER: u8 = 1;
    const HAS_MAX_PARTIAL_ORDER: u8 = 1 << 1;
    const IS_PUFFIN: u8 = 1 << 2;
    const HAS_ENCRYPTION_KEY: u8 = 1 << 3;
    /// The version, the flags and the kind of the order.
    #[cfg_attr(not(feature = "foundationdb"), allow(dead_code))]
    pub(crate) const BEGIN_ORDER_BYTES_OFFSET: usize = 1 + 1 + 1;
    #[cfg_attr(not(feature = "foundationdb"), allow(dead_code))]
    pub(crate) const END_ORDER_BYTES_OFFSET: usize =
        Self::BEGIN_ORDER_BYTES_OFFSET + STORED_ORDER_LEN;

    #[cfg_attr(not(feature = "foundationdb"), allow(dead_code))]
    pub(crate) fn max_partial_order_bytes_offset(&self) -> usize {
        Self::END_ORDER_BYTES_OFFSET + self.validity.end_order.map_or(0, |_| STORED_ORDER_LEN)
    }

    #[must_use]
    pub fn new(
        delete_file_id: DeleteFileId,
        data_file_id: DataFileId,
        path: impl Into<String>,
        record_count: u64,
        file_size_bytes: u64,
        begin_order: CatalogOrderId,
    ) -> Self {
        Self {
            delete_file_id,
            data_file_id,
            path: path.into(),
            record_count,
            file_size_bytes,
            footer_size: 0,
            format: DeleteFileFormat::default(),
            encryption_key: String::new(),
            validity: ValidityWindow::new(begin_order, None),
            max_partial_order: None,
        }
    }

    #[must_use]
    pub fn with_max_partial_order(mut self, max_partial_order: Option<CatalogOrderId>) -> Self {
        self.max_partial_order = max_partial_order;
        self
    }

    #[must_use]
    pub fn with_encryption_key(mut self, encryption_key: impl Into<String>) -> Self {
        self.encryption_key = encryption_key.into();
        self
    }

    #[must_use]
    pub fn with_format(mut self, format: DeleteFileFormat, footer_size: u64) -> Self {
        self.format = format;
        self.footer_size = footer_size;
        self
    }

    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let flag = |is_set: bool, flag: u8| if is_set { flag } else { 0 };
        let mut out = RowWriter::new(
            Self::VERSION,
            2 + STORED_ORDER_LEN * 3 + 32 + self.encryption_key.len() + self.path.len(),
        );
        out.flags(
            [flag(self.validity.end_order.is_some(), Self::HAS_END_ORDER)
                | flag(
                    self.max_partial_order.is_some(),
                    Self::HAS_MAX_PARTIAL_ORDER,
                )
                | flag(self.format == DeleteFileFormat::Puffin, Self::IS_PUFFIN)
                | flag(!self.encryption_key.is_empty(), Self::HAS_ENCRYPTION_KEY)],
        );
        out.order(self.validity.begin_order);
        for order in [self.validity.end_order, self.max_partial_order]
            .into_iter()
            .flatten()
        {
            out.order(order);
        }
        out.number(self.delete_file_id.0);
        out.number(self.data_file_id.0);
        out.number(self.record_count);
        out.number(self.file_size_bytes);
        out.number(self.footer_size);
        if !self.encryption_key.is_empty() {
            out.text(&self.encryption_key);
        }
        out.finish_with_text(&self.path)
    }

    pub fn decode(bytes: &[u8]) -> CatalogResult<Self> {
        let mut row = RowReader::new(bytes, Self::VERSION, "delete file")?;
        let [flags] = row.flags()?;
        let begin_order = row.order("begin order")?;
        let end_order = (flags & Self::HAS_END_ORDER != 0)
            .then(|| row.order("end order"))
            .transpose()?;
        Ok(Self {
            validity: ValidityWindow::new(begin_order, end_order),
            max_partial_order: (flags & Self::HAS_MAX_PARTIAL_ORDER != 0)
                .then(|| row.order("max partial order"))
                .transpose()?,
            format: if flags & Self::IS_PUFFIN != 0 {
                DeleteFileFormat::Puffin
            } else {
                DeleteFileFormat::Parquet
            },
            delete_file_id: DeleteFileId(row.number("id")?),
            data_file_id: DataFileId(row.number("data file id")?),
            record_count: row.number("record count")?,
            file_size_bytes: row.number("size")?,
            footer_size: row.number("footer size")?,
            encryption_key: if flags & Self::HAS_ENCRYPTION_KEY != 0 {
                row.text("encryption key")?.to_owned()
            } else {
                String::new()
            },
            path: row.finish_with_text("path")?.to_owned(),
        })
    }
}
