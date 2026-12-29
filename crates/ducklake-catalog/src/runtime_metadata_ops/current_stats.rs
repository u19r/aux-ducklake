use std::fmt::Write as _;

use crate::{
    CatalogResult, FileColumnStatsRow, FilePartitionValueRow,
    runtime_file_stats_payload::append_file_column_stats,
};

pub(super) fn file_partition_values_payload(
    rows: Vec<FilePartitionValueRow>,
) -> CatalogResult<Vec<u8>> {
    let mut out = format!("file_partition_value_count={}\n", rows.len());
    for row in rows {
        writeln!(
            out,
            "file_partition_value\t{}\t{}\t{}\t{}",
            row.data_file_id.0, row.table_id.0, row.partition_key_index.0, row.partition_value
        )
        .expect("writing to String cannot fail");
    }
    Ok(out.into_bytes())
}

pub(super) fn file_column_stats_payload(rows: &[FileColumnStatsRow]) -> CatalogResult<Vec<u8>> {
    let mut out = format!("file_column_stats_count={}\n", rows.len());
    for row in rows {
        append_file_column_stats(&mut out, row);
    }
    Ok(out.into_bytes())
}
