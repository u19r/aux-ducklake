use super::*;
use crate::ValidityWindow;

fn order(value: u8) -> CatalogOrderId {
    CatalogOrderId::from_bytes(crate::ids::CatalogOrderKind::UuidV7, [value; 16])
}

fn file_written_at(written: CatalogOrderId) -> DataFileRow {
    let mut file = DataFileRow::new(DataFileId(1), TableId(1), "a.parquet", 1, 1, written);
    file.validity = ValidityWindow::new(written, None);
    file
}

fn float_to_double() -> ColumnTypes {
    ColumnTypes(vec![
        (order(1), FLOAT.to_owned()),
        (order(5), DOUBLE.to_owned()),
    ])
}

#[test]
fn given_float_bound_when_widened_then_it_names_the_stored_double() {
    assert_eq!(widen_float("22.1").as_deref(), Some("22.100000381469727"));
    assert_eq!(widen_float("not a number"), None);
}

#[test]
fn given_float_to_double_change_when_file_is_older_then_bounds_are_widened() {
    let types = float_to_double();
    assert!(types.needs_adjustment());
    assert!(matches!(
        types.adjustment(&file_written_at(order(2))),
        Some(Adjustment::WidenFloat)
    ));
    assert!(types.adjustment(&file_written_at(order(5))).is_none());
}

#[test]
fn given_merged_file_when_it_was_written_after_the_change_then_bounds_are_kept() {
    let mut file = file_written_at(order(2));
    file.published_order = Some(order(6));
    assert!(float_to_double().adjustment(&file).is_none());
}

#[test]
fn given_finer_timestamp_type_when_file_was_added_then_bounds_are_unknown() {
    let types = ColumnTypes(vec![
        (order(1), "timestamp".to_owned()),
        (order(5), "timestamp_ns".to_owned()),
    ]);
    let written = file_written_at(order(2));
    assert!(types.adjustment(&written).is_none());
    assert!(matches!(
        types.adjustment(&written.with_mapping_id(Some(3))),
        Some(Adjustment::Unknown)
    ));
}

#[test]
fn given_column_had_an_earlier_type_when_float_file_is_read_as_double_then_bounds_are_unknown() {
    let types = ColumnTypes(vec![
        (order(1), "int32".to_owned()),
        (order(5), FLOAT.to_owned()),
        (order(9), DOUBLE.to_owned()),
    ]);

    let mut flushed = file_written_at(order(2));
    flushed.published_order = Some(order(6));

    for file in [
        file_written_at(order(5)),
        file_written_at(order(6)),
        flushed,
    ] {
        assert!(matches!(types.adjustment(&file), Some(Adjustment::Unknown)));
    }
    assert!(types.adjustment(&file_written_at(order(9))).is_none());
}
