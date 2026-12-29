use crate::CatalogResult;

pub(super) fn parse_id_payload(payload: &[u8], row_label: &str) -> CatalogResult<Vec<u64>> {
    let input = std::str::from_utf8(payload)
        .map_err(|error| crate::CatalogError::Decode(format!("invalid id payload: {error}")))?;
    let mut ids = Vec::new();
    for line in input.lines().filter(|line| !line.is_empty()) {
        let Some((label, value)) = line.split_once('\t') else {
            return Err(crate::CatalogError::Decode(format!(
                "invalid id payload row: {line}"
            )));
        };
        if label != row_label {
            return Err(crate::CatalogError::Decode(format!(
                "expected {row_label} row, found {label}"
            )));
        }
        ids.push(value.parse::<u64>().map_err(|error| {
            crate::CatalogError::Decode(format!("invalid {row_label} value {value}: {error}"))
        })?);
    }
    ids.sort_unstable();
    ids.dedup();
    Ok(ids)
}

pub(super) fn snapshot_sequence_for_order(
    snapshots: &[crate::SnapshotRow],
    order: crate::CatalogOrderId,
) -> Option<u64> {
    snapshots
        .iter()
        .find(|snapshot| snapshot.order == order)
        .map(|snapshot| snapshot.sequence.0)
}
