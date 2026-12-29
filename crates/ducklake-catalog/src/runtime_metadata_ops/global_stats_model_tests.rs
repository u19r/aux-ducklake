use super::{GlobalStatsFileRow, GlobalTableStats, StoredRows};
use crate::{
    CatalogOrderId, ColumnId, DataFileId, FileColumnStatsRow, SchemaId, TableColumnRow, TableId,
    TableRow,
};

fn table_of(column_type: &str) -> TableRow {
    TableRow::with_catalog_metadata(
        TableId(7),
        SchemaId(0),
        "uuid",
        "t",
        "t/",
        vec![TableColumnRow::new(
            ColumnId(1),
            "a",
            column_type,
            true,
            None,
        )],
        CatalogOrderId::uuid_v7(1),
    )
}

fn add_file(stats: &mut GlobalTableStats, id: u64, (min, max): (&str, &str)) {
    stats.accumulate_file(&GlobalStatsFileRow {
        data_file_id: DataFileId(id),
        record_count: 5,
        file_size_bytes: 100,
        row_id_start: Some(id * 5),
        has_deletions: false,
        written_at: CatalogOrderId::uuid_v7(1),
    });
    stats.accumulate_file_column_stats(
        &FileColumnStatsRow::new(
            DataFileId(id),
            TableId(7),
            ColumnId(1),
            0,
            Some(min.to_owned()),
            Some(max.to_owned()),
        )
        .with_value_count(Some(5)),
    );
    stats.finish_file_coverage();
}

fn render(stats: &GlobalTableStats) -> String {
    let mut out = String::new();
    stats.clone().append_to(&mut out).unwrap();
    out
}

const FIVE_ROWS: StoredRows = StoredRows {
    count: 5,
    bytes: 100,
};

#[test]
fn given_table_statistics_when_encoded_then_they_round_trip() {
    let table = table_of("INTEGER");
    let mut stats = GlobalTableStats::new(&table, 0);
    add_file(&mut stats, 0, ("1", "9"));
    add_file(&mut stats, 1, ("20", "30"));
    stats.remove_rows(FIVE_ROWS);
    let mut bytes = Vec::new();
    stats.encode(&table, &mut bytes);

    let decoded = GlobalTableStats::decode(&table, &bytes).unwrap().unwrap();

    assert_eq!(render(&decoded), render(&stats));
    let retyped = table_of("BIGINT");
    assert!(
        GlobalTableStats::decode(&retyped, &bytes)
            .unwrap()
            .is_none()
    );
    bytes.push(0);
    assert!(GlobalTableStats::decode(&table, &bytes).is_err());
}

#[test]
fn given_rows_remain_when_rows_are_removed_then_the_bounds_are_marked_as_wide() {
    let mut stats = GlobalTableStats::new(&table_of("INTEGER"), 0);
    add_file(&mut stats, 0, ("1", "9"));
    add_file(&mut stats, 1, ("20", "30"));

    stats.remove_rows(FIVE_ROWS);

    let rendered = render(&stats);
    assert!(
        rendered.starts_with("global_table_stats\t7\t5\t10\t100\ttrue\n"),
        "{rendered}"
    );
    assert!(rendered.contains("\ttrue\t1\ttrue\t30\t"), "{rendered}");
}

#[test]
fn given_no_rows_remain_when_rows_are_added_then_only_they_have_bounds() {
    let mut stats = GlobalTableStats::new(&table_of("INTEGER"), 0);
    add_file(&mut stats, 0, ("1", "9"));

    stats.remove_rows(FIVE_ROWS);
    add_file(&mut stats, 1, ("20", "30"));

    let rendered = render(&stats);
    assert!(
        rendered.starts_with("global_table_stats\t7\t5\t10\t100\tfalse\n"),
        "{rendered}"
    );
    assert!(rendered.contains("\ttrue\t20\ttrue\t30\t"), "{rendered}");
}

#[test]
fn given_rows_move_to_another_file_when_recorded_then_the_bounds_stay_exact() {
    let mut stats = GlobalTableStats::new(&table_of("INTEGER"), 0);
    add_file(&mut stats, 0, ("1", "9"));

    stats.move_rows(
        FIVE_ROWS,
        StoredRows {
            count: 5,
            bytes: 60,
        },
    );

    let rendered = render(&stats);
    assert!(
        rendered.starts_with("global_table_stats\t7\t5\t5\t60\tfalse\n"),
        "{rendered}"
    );
}
