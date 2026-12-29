//! The compact encoding of rows that a catalog holds in large numbers.
//!
//! A row starts with its version and flags that say which optional fields
//! follow. Orders have a fixed width, because `FoundationDB` writes the order
//! of a commit into the row at a known offset. Other numbers take as few bytes
//! as they need.

use crate::{
    CatalogError, CatalogResult,
    ids::CatalogOrderId,
    rows::{STORED_ORDER_LEN, decode_stored_order, encode_stored_order},
    table_rows::{decode_varint, encode_varint},
};

pub(crate) struct RowWriter(Vec<u8>);

impl RowWriter {
    pub(crate) fn new(version: u8, capacity: usize) -> Self {
        let mut bytes = Vec::with_capacity(capacity);
        bytes.push(version);
        Self(bytes)
    }

    pub(crate) fn flags<const LEN: usize>(&mut self, flags: [u8; LEN]) {
        self.0.extend_from_slice(&flags);
    }

    pub(crate) fn order(&mut self, order: CatalogOrderId) {
        encode_stored_order(&mut self.0, order);
    }

    pub(crate) fn number(&mut self, value: u64) {
        encode_varint(&mut self.0, value);
    }

    pub(crate) fn text(&mut self, value: &str) {
        encode_varint(&mut self.0, value.len() as u64);
        self.0.extend_from_slice(value.as_bytes());
    }

    /// Ends the row with a text that takes the rest of it.
    pub(crate) fn finish_with_text(mut self, value: &str) -> Vec<u8> {
        self.0.extend_from_slice(value.as_bytes());
        self.0
    }

    pub(crate) fn finish(self) -> Vec<u8> {
        self.0
    }
}

pub(crate) struct RowReader<'a> {
    bytes: &'a [u8],
    offset: usize,
    row: &'static str,
}

impl<'a> RowReader<'a> {
    pub(crate) fn new(bytes: &'a [u8], version: u8, row: &'static str) -> CatalogResult<Self> {
        match bytes.first() {
            Some(found) if *found == version => Ok(Self {
                bytes,
                offset: 1,
                row,
            }),
            Some(found) => Err(CatalogError::Decode(format!(
                "unsupported {row} row version {found}"
            ))),
            None => Err(CatalogError::Decode(format!("{row} row is empty"))),
        }
    }

    pub(crate) fn flags<const LEN: usize>(&mut self) -> CatalogResult<[u8; LEN]> {
        let bytes = self.take(LEN, "flags")?;
        bytes.try_into().map_err(|_| self.truncated("flags"))
    }

    pub(crate) fn order(&mut self, field: &str) -> CatalogResult<CatalogOrderId> {
        decode_stored_order(self.take(STORED_ORDER_LEN, field)?, field)
    }

    pub(crate) fn number(&mut self, field: &str) -> CatalogResult<u64> {
        decode_varint(self.bytes, &mut self.offset, field)
    }

    pub(crate) fn text(&mut self, field: &str) -> CatalogResult<&'a str> {
        let length = usize::try_from(self.number(field)?).map_err(|_| self.truncated(field))?;
        let bytes = self.take(length, field)?;
        self.utf8(bytes, field)
    }

    /// Reads the text that takes the rest of the row.
    pub(crate) fn finish_with_text(self, field: &str) -> CatalogResult<&'a str> {
        self.utf8(&self.bytes[self.offset..], field)
    }

    pub(crate) fn finish(self) -> CatalogResult<()> {
        match self.bytes.len() - self.offset {
            0 => Ok(()),
            extra => Err(CatalogError::Decode(format!(
                "{} row has {extra} trailing bytes",
                self.row
            ))),
        }
    }

    fn take(&mut self, length: usize, field: &str) -> CatalogResult<&'a [u8]> {
        let end = self.offset.checked_add(length);
        let bytes = end
            .and_then(|end| self.bytes.get(self.offset..end))
            .ok_or_else(|| self.truncated(field))?;
        self.offset += length;
        Ok(bytes)
    }

    fn utf8(&self, bytes: &'a [u8], field: &str) -> CatalogResult<&'a str> {
        std::str::from_utf8(bytes)
            .map_err(|err| CatalogError::Decode(format!("{} {field} is not utf8: {err}", self.row)))
    }

    fn truncated(&self, field: &str) -> CatalogError {
        CatalogError::Decode(format!("{} {field} is truncated", self.row))
    }
}
