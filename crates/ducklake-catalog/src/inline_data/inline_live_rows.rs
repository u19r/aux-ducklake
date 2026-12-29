//! Which inline rows are live, as one bitmap per block of row ids. Commits
//! check their row ids against it; reads take the rows from the payloads.

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    CatalogError, CatalogId, CatalogResult, SchemaId, TableId, keys::inline_live_rows_prefix,
};

pub(crate) const LIVE_BLOCK_ROWS: u64 = 1024;
/// Every value has this length, because an atomic operation cuts a longer one.
pub(crate) const LIVE_BLOCK_BYTES: usize = 128;

type LiveBlock = [u8; LIVE_BLOCK_BYTES];

/// A set of row ids of one inline table.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct InlineLiveRows {
    blocks: BTreeMap<u64, LiveBlock>,
}

impl InlineLiveRows {
    pub(crate) fn from_row_ids(row_ids: impl IntoIterator<Item = u64>) -> Self {
        let mut rows = Self::default();
        for row_id in row_ids {
            let block = rows
                .blocks
                .entry(row_id / LIVE_BLOCK_ROWS)
                .or_insert([0; LIVE_BLOCK_BYTES]);
            let (byte, mask) = bit_of(row_id);
            block[byte] |= mask;
        }
        rows
    }

    pub(crate) fn insert_block(&mut self, block: u64, value: &[u8]) -> CatalogResult<()> {
        let value = value.try_into().map_err(|_| {
            CatalogError::Decode(format!(
                "inline live-row block has {} bytes instead of {LIVE_BLOCK_BYTES}",
                value.len()
            ))
        })?;
        self.blocks.insert(block, value);
        Ok(())
    }

    pub(crate) fn contains(&self, row_id: u64) -> bool {
        let (byte, mask) = bit_of(row_id);
        self.blocks
            .get(&(row_id / LIVE_BLOCK_ROWS))
            .is_some_and(|block| block[byte] & mask != 0)
    }

    pub(crate) fn blocks(&self) -> impl Iterator<Item = (u64, &LiveBlock)> {
        self.blocks.iter().map(|(block, value)| (*block, value))
    }
}

fn bit_of(row_id: u64) -> (usize, u8) {
    let offset = row_id % LIVE_BLOCK_ROWS;
    ((offset / 8) as usize, 1 << (offset % 8))
}

pub(crate) fn live_blocks_of(row_ids: impl IntoIterator<Item = u64>) -> BTreeSet<u64> {
    row_ids
        .into_iter()
        .map(|row_id| row_id / LIVE_BLOCK_ROWS)
        .collect()
}

pub(crate) fn inline_live_rows_key(
    catalog: CatalogId,
    table_id: TableId,
    schema_id: SchemaId,
    block: u64,
) -> Vec<u8> {
    let mut key = inline_live_rows_prefix(catalog, table_id, schema_id);
    key.extend_from_slice(&block.to_be_bytes());
    key
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_row_ids_across_blocks_when_collected_then_only_those_rows_are_contained() {
        let rows = InlineLiveRows::from_row_ids([0, 7, 1023, 1024, 5000]);
        let found = (0..6000).filter(|row_id| rows.contains(*row_id));
        assert_eq!(found.collect::<Vec<_>>(), [0, 7, 1023, 1024, 5000]);
        assert_eq!(rows.blocks().count(), 3);
    }

    #[test]
    fn given_a_block_of_another_length_when_loaded_then_it_is_rejected() {
        assert!(InlineLiveRows::default().insert_block(0, &[1]).is_err());
    }
}
