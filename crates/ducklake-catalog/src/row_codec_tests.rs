use crate::{
    CatalogOrderId, ColumnId, DataFileId, DataFileRow, DeleteFileFormat, DeleteFileId,
    DeleteFileRow, FileColumnStatsRow, FilePartitionValueRow, PartitionKeyIndex, TableId,
    file_stats::ExactBounds,
};

const LARGE: u64 = u64::MAX - 1;

fn order(value: u128) -> CatalogOrderId {
    CatalogOrderId::uuid_v7(value)
}

fn full_data_file() -> DataFileRow {
    let mut row = DataFileRow::new(
        DataFileId(LARGE),
        TableId(300),
        "d:main/t/é a\tb.parquet",
        LARGE,
        129,
        order(1),
    )
    .with_row_id_start(LARGE)
    .with_mapping_id(Some(0))
    .with_partition_id(Some(LARGE))
    .with_footer_size(Some(0))
    .with_encryption_key("key")
    .with_max_partial_order(Some(order(3)));
    row.validity.end_order = Some(order(2));
    row.published_order = Some(order(4));
    row.replaced = true;
    row
}

#[test]
fn given_data_file_with_any_optional_fields_when_encoded_then_it_round_trips() {
    let removals: [fn(&mut DataFileRow); 9] = [
        |row| row.validity.end_order = None,
        |row| row.max_partial_order = None,
        |row| row.published_order = None,
        |row| row.published_order = row.max_partial_order,
        |row| row.mapping_id = None,
        |row| row.footer_size = None,
        |row| row.partition_id = None,
        |row| row.encryption_key.clear(),
        |row| row.replaced = false,
    ];
    for removed in 0..1_u32 << removals.len() {
        let mut row = full_data_file();
        for (index, remove) in removals.iter().enumerate() {
            if removed & (1 << index) != 0 {
                remove(&mut row);
            }
        }

        assert_eq!(DataFileRow::decode(&row.encode()).unwrap(), row);
    }
}

#[test]
fn given_delete_file_with_any_optional_fields_when_encoded_then_it_round_trips() {
    for present in 0..16_u32 {
        let has = |bit: u32| present & (1 << bit) != 0;
        let format = if has(0) {
            DeleteFileFormat::Puffin
        } else {
            DeleteFileFormat::Parquet
        };
        let mut row = DeleteFileRow::new(
            DeleteFileId(LARGE),
            DataFileId(128),
            "f:/x/ü.puffin",
            7,
            LARGE,
            order(1),
        )
        .with_format(format, 300)
        .with_max_partial_order(has(1).then(|| order(3)))
        .with_encryption_key(if has(2) { "key" } else { "" });
        row.validity.end_order = has(3).then(|| order(2));

        assert_eq!(DeleteFileRow::decode(&row.encode()).unwrap(), row);
    }
}

#[test]
fn given_column_stats_with_any_optional_fields_when_encoded_then_they_round_trip() {
    for present in 0..128_u32 {
        let has = |bit: u32| present & (1 << bit) != 0;
        let row = FileColumnStatsRow::new(
            DataFileId(LARGE),
            TableId(1),
            ColumnId(200),
            5,
            has(0).then(String::new),
            has(1).then(|| "ü".repeat(100)),
        )
        .with_value_count(has(2).then_some(LARGE))
        .with_extra_stats(has(3).then(|| "{}".to_owned()))
        .with_contains_nan(has(4).then_some(has(5)))
        .with_exact_bounds(ExactBounds {
            min: has(6),
            max: !has(6),
        });

        assert_eq!(FileColumnStatsRow::decode(&row.encode()).unwrap(), row);
    }
}

#[test]
fn given_partition_value_when_encoded_then_it_round_trips() {
    for value in ["", "a b%c"] {
        let row = FilePartitionValueRow::new(
            DataFileId(LARGE),
            TableId(1),
            PartitionKeyIndex(u32::MAX),
            value,
        );

        assert_eq!(FilePartitionValueRow::decode(&row.encode()).unwrap(), row);
    }
}

#[test]
fn given_truncated_row_when_decoded_then_it_is_an_error() {
    let row = full_data_file();
    let bytes = row.encode();
    let path_start = bytes.len() - row.path.len();

    for length in 0..path_start {
        assert!(DataFileRow::decode(&bytes[..length]).is_err(), "{length}");
    }
}

#[test]
fn given_column_stats_with_trailing_bytes_when_decoded_then_it_is_an_error() {
    let mut bytes =
        FileColumnStatsRow::new(DataFileId(1), TableId(1), ColumnId(1), 0, None, None).encode();
    bytes.push(0);

    assert!(FileColumnStatsRow::decode(&bytes).is_err());
}

#[cfg(feature = "foundationdb")]
#[test]
fn given_file_with_every_order_when_encoded_then_the_offsets_point_at_each_order() {
    let row = full_data_file();
    let bytes = row.encode();
    let at = |offset: usize| &bytes[offset..offset + CatalogOrderId::LEN];

    assert_eq!(
        at(DataFileRow::BEGIN_ORDER_BYTES_OFFSET),
        order(1).as_bytes()
    );
    assert_eq!(at(DataFileRow::END_ORDER_BYTES_OFFSET), order(2).as_bytes());
    assert_eq!(
        at(row.max_partial_order_bytes_offset()),
        order(3).as_bytes()
    );
    assert_eq!(at(row.published_order_bytes_offset()), order(4).as_bytes());
}
