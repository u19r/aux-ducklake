use std::{collections::BTreeMap, sync::Arc};

use super::capture::{CapturedInlineRows, ensure_inline_capture_bound};
use crate::{
    CatalogError, CatalogOrderId, CatalogResult, RawSnapshotSequence,
    inline_data::{INLINE_PAYLOAD_LIMIT_BYTES, InlineTableChunkRow},
};

/// An inline row that is live at the snapshot of a fold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InlineCurrentRow {
    pub(crate) begin_order: CatalogOrderId,
    pub(crate) begin_sequence: RawSnapshotSequence,
    pub(crate) payload: Arc<str>,
}

/// The bounded state used while folding the append-only inline history. It is
/// intentionally keyed by row id rather than by history order: an overwrite
/// replaces the previous payload in place and a delete removes it, so history
/// churn does not grow the retained state.
pub(super) struct InlineCurrentAccumulator {
    current: BTreeMap<u64, InlineCurrentRow>,
    payload_bytes: usize,
    next_row_id: u64,
    max_rows: usize,
    max_payload_bytes: usize,
}

impl InlineCurrentAccumulator {
    /// Continues from the rows of an earlier snapshot.
    pub(super) fn from_rows(
        base: Option<&CapturedInlineRows>,
        max_rows: usize,
        max_payload_bytes: usize,
    ) -> Self {
        let current = base
            .map(|base| base.rows.iter().cloned().collect::<BTreeMap<_, _>>())
            .unwrap_or_default();
        Self {
            payload_bytes: current.values().map(|row| row.payload.len()).sum(),
            current,
            next_row_id: base.map_or(0, |base| base.next_row_id),
            max_rows,
            max_payload_bytes,
        }
    }

    pub(super) fn insert(&mut self, row_id: u64, row: InlineCurrentRow) -> CatalogResult<()> {
        self.payload_bytes = self.payload_bytes.saturating_add(row.payload.len());
        self.next_row_id = self.next_row_id.max(row_id.saturating_add(1));
        if let Some(previous) = self.current.insert(row_id, row) {
            self.payload_bytes = self.payload_bytes.saturating_sub(previous.payload.len());
        }
        ensure_inline_capture_bound(
            self.current.len(),
            self.payload_bytes,
            self.max_rows,
            self.max_payload_bytes,
        )
    }

    pub(super) fn remove_deleted(&mut self, row_id: u64, delete_order: CatalogOrderId) {
        if self
            .current
            .get(&row_id)
            .is_some_and(|row| row.begin_order < delete_order)
            && let Some(row) = self.current.remove(&row_id)
        {
            self.payload_bytes = self.payload_bytes.saturating_sub(row.payload.len());
        }
    }

    /// Removes the rows that a flush moved to data files.
    pub(super) fn remove_flushed(&mut self, max_begin_order: CatalogOrderId) {
        self.current
            .retain(|_, row| row.begin_order > max_begin_order);
        self.payload_bytes = self.current.values().map(|row| row.payload.len()).sum();
    }

    pub(super) fn finish(self) -> CapturedInlineRows {
        CapturedInlineRows {
            rows: self.current.into_iter().collect(),
            next_row_id: self.next_row_id,
            ..CapturedInlineRows::default()
        }
    }
}

/// Folds the rows that one commit inserted, given all chunks of its payload.
pub(super) fn insert_payload_chunks(
    chunks: &[InlineTableChunkRow],
    accumulator: &mut InlineCurrentAccumulator,
) -> CatalogResult<()> {
    let Some(first) = chunks.first() else {
        return Ok(());
    };
    let is_contiguous = first.chunk_count as usize == chunks.len()
        && chunks.iter().zip(0..).all(|(chunk, index)| {
            chunk.chunk_index == index && chunk.chunk_count == first.chunk_count
        });
    if !is_contiguous {
        return Err(CatalogError::Decode(
            "inline payload chunks are not contiguous".to_owned(),
        ));
    }
    let joined;
    let payload = if let [chunk] = chunks {
        chunk.payload.as_slice()
    } else {
        joined = chunks
            .iter()
            .flat_map(|chunk| chunk.payload.iter().copied())
            .collect::<Vec<_>>();
        joined.as_slice()
    };
    let text = std::str::from_utf8(payload)
        .map_err(|error| CatalogError::Decode(format!("inline payload is not utf-8: {error}")))?;
    for line in text.lines().filter(|line| !line.is_empty()) {
        if line.len() >= INLINE_PAYLOAD_LIMIT_BYTES {
            return Err(CatalogError::Backend(format!(
                "inline read snapshot row payload is {} bytes, over {INLINE_PAYLOAD_LIMIT_BYTES} byte limit",
                line.len() + 1
            )));
        }
        accumulator.insert(
            crate::inline_change_feed::inline_row_id(line)?,
            InlineCurrentRow {
                begin_order: first.validity.begin_order,
                begin_sequence: first.begin_sequence,
                payload: line.into(),
            },
        )?;
    }
    Ok(())
}
