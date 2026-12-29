//! Reads that an operation is known to need, fetched together before its steps
//! ask for them one after another.

use std::{collections::BTreeMap, sync::Arc};

use crate::{
    CatalogResult, FdbOrderedCatalogKv, OrderedCatalogKv, RangeDirection, RangeItem,
    kv::CatalogReadRange,
};

#[derive(Default)]
pub(crate) struct ReadAhead {
    rows: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    ranges: Vec<CompleteRange>,
}

struct CompleteRange {
    start: Vec<u8>,
    end: Vec<u8>,
    items: Vec<RangeItem>,
}

impl ReadAhead {
    pub(crate) fn find_row(&self, key: &[u8]) -> Option<&Option<Vec<u8>>> {
        self.rows.get(key)
    }

    /// The part of a fetched range that a scan asks for.
    pub(crate) fn find_range(
        &self,
        start: &[u8],
        end: &[u8],
        direction: RangeDirection,
        limit: usize,
    ) -> Option<Vec<RangeItem>> {
        let range = self
            .ranges
            .iter()
            .find(|range| range.start.as_slice() <= start && end <= range.end.as_slice())?;
        let first = range
            .items
            .partition_point(|item| item.key.as_slice() < start);
        let last = range
            .items
            .partition_point(|item| item.key.as_slice() < end);
        let items = range.items.get(first..last).unwrap_or_default();
        Some(match direction {
            RangeDirection::Forward => items.iter().take(limit).cloned().collect(),
            RangeDirection::Reverse => items.iter().rev().take(limit).cloned().collect(),
        })
    }
}

impl FdbOrderedCatalogKv {
    /// A view at one read version that serves `keys` and the whole of each
    /// range without further round trips.
    pub(crate) fn with_read_ahead(
        &self,
        keys: Vec<Vec<u8>>,
        ranges: Vec<CatalogReadRange>,
    ) -> CatalogResult<Self> {
        let mut kv = self.with_read_version()?;
        kv.read_ahead = None;
        let reads = kv.read_set(&keys, &ranges)?;
        kv.read_ahead = Some(Arc::new(ReadAhead {
            rows: keys.into_iter().zip(reads.values).collect(),
            ranges: ranges
                .into_iter()
                .zip(reads.ranges)
                .map(|(range, items)| CompleteRange {
                    start: range.start,
                    end: range.end,
                    items,
                })
                .collect(),
        }));
        Ok(kv)
    }
}

impl FdbOrderedCatalogKv {
    /// Answers what was read ahead and fetches only the rest.
    pub(crate) fn fetch_missing_read_set(
        &self,
        reads: &ReadAhead,
        keys: &[Vec<u8>],
        ranges: &[CatalogReadRange],
    ) -> CatalogResult<crate::kv::CatalogReadResult> {
        let values = keys
            .iter()
            .map(|key| reads.find_row(key).cloned())
            .collect::<Vec<_>>();
        let items = ranges
            .iter()
            .map(|range| reads.find_range(&range.start, &range.end, range.direction, range.limit))
            .collect::<Vec<_>>();
        let missing_keys = keys
            .iter()
            .zip(&values)
            .filter(|(_, value)| value.is_none())
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        let missing_ranges = ranges
            .iter()
            .zip(&items)
            .filter(|(_, items)| items.is_none())
            .map(|(range, _)| range.clone())
            .collect::<Vec<_>>();
        let fetched = if missing_keys.is_empty() && missing_ranges.is_empty() {
            crate::kv::CatalogReadResult {
                values: Vec::new(),
                ranges: Vec::new(),
            }
        } else {
            self.fetch_read_set(&missing_keys, &missing_ranges)?
        };
        let mut fetched_values = fetched.values.into_iter();
        let mut fetched_ranges = fetched.ranges.into_iter();
        Ok(crate::kv::CatalogReadResult {
            values: values
                .into_iter()
                .map(|value| value.unwrap_or_else(|| fetched_values.next().flatten()))
                .collect(),
            ranges: items
                .into_iter()
                .map(|items| items.unwrap_or_else(|| fetched_ranges.next().unwrap_or_default()))
                .collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_read_ahead() -> ReadAhead {
        ReadAhead {
            rows: BTreeMap::new(),
            ranges: vec![CompleteRange {
                start: vec![1],
                end: vec![2],
                items: (0..5)
                    .map(|index| RangeItem {
                        key: vec![1, index],
                        value: vec![index],
                    })
                    .collect(),
            }],
        }
    }

    fn values(items: Option<Vec<RangeItem>>) -> Option<Vec<u8>> {
        items.map(|items| items.into_iter().map(|item| item.value[0]).collect())
    }

    #[test]
    fn given_a_fetched_range_when_scanning_part_of_it_then_bounds_direction_and_limit_apply() {
        let reads = build_read_ahead();
        let scan = |direction, limit| values(reads.find_range(&[1, 1], &[1, 4], direction, limit));
        assert_eq!(
            scan(RangeDirection::Forward, usize::MAX),
            Some(vec![1, 2, 3])
        );
        assert_eq!(scan(RangeDirection::Reverse, 2), Some(vec![3, 2]));
    }

    #[test]
    fn given_a_fetched_range_when_scanning_past_it_then_the_scan_is_not_answered() {
        let reads = build_read_ahead();
        assert_eq!(
            values(reads.find_range(&[1, 1], &[3], RangeDirection::Forward, 9)),
            None
        );
    }
}
