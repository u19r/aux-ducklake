use std::collections::BTreeMap;

use crate::{
    CatalogError, CatalogResult, DataFileId, DeleteFileId, FdbDataMutation,
    fdb_commit_unit::FdbCommitUnit, fdb_data_mutations::FdbAppendPartitionExpectation,
};

/// Gives every proposed file an id that no committed file and no other file of
/// this commit has.
pub(crate) fn claim_mutation_file_ids(
    unit: &FdbCommitUnit,
    mutation: &mut FdbDataMutation,
    append_partitions: &mut [FdbAppendPartitionExpectation],
) -> CatalogResult<()> {
    let proposed = proposed_file_ids(mutation)?;
    if proposed.is_empty() {
        return Ok(());
    }
    let remaps = unit.claim_file_ids(&proposed)?;
    remap_mutation_file_ids(mutation, &remaps);
    for expectation in append_partitions {
        expectation.data_file_id = DataFileId(remap_file_id(&remaps, expectation.data_file_id.0));
    }
    Ok(())
}

fn proposed_file_ids(mutation: &FdbDataMutation) -> CatalogResult<Vec<u64>> {
    let mut proposed = mutation
        .data_files
        .iter()
        .map(|row| row.data_file_id.0)
        .chain(mutation.delete_files.iter().map(|row| row.delete_file_id.0))
        .collect::<Vec<_>>();
    proposed.sort_unstable();
    if proposed.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(CatalogError::InvalidMutation(
            "data mutation proposes duplicate file IDs".to_owned(),
        ));
    }
    Ok(proposed)
}

fn remap_mutation_file_ids(mutation: &mut FdbDataMutation, remaps: &BTreeMap<u64, u64>) {
    for row in &mut mutation.data_files {
        row.data_file_id = DataFileId(remap_file_id(remaps, row.data_file_id.0));
    }
    for row in &mut mutation.delete_files {
        row.delete_file_id = DeleteFileId(remap_file_id(remaps, row.delete_file_id.0));
        row.data_file_id = DataFileId(remap_file_id(remaps, row.data_file_id.0));
    }
    for row in &mut mutation.partition_values {
        row.data_file_id = DataFileId(remap_file_id(remaps, row.data_file_id.0));
    }
    for row in &mut mutation.inline_file_deletions {
        row.data_file_id = DataFileId(remap_file_id(remaps, row.data_file_id.0));
    }
    for row in &mut mutation.file_column_stats {
        row.data_file_id = DataFileId(remap_file_id(remaps, row.data_file_id.0));
    }
}

fn remap_file_id(remaps: &BTreeMap<u64, u64>, file_id: u64) -> u64 {
    remaps.get(&file_id).copied().unwrap_or(file_id)
}

#[cfg(test)]
#[path = "fdb_file_ids_tests.rs"]
mod fdb_file_ids_tests;
