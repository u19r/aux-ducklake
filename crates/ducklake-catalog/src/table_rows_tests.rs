use super::*;

fn column(id: u64, parent: Option<u64>, name: &str, column_type: &str) -> TableColumnRow {
    TableColumnRow::new(ColumnId(id), name, column_type, true, parent.map(ColumnId))
        .with_created_with_table(true)
}

fn table(columns: Vec<TableColumnRow>) -> TableRow {
    TableRow {
        columns,
        ..TableRow::new(TableId(1), "wide", CatalogOrderId::uuid_v7(3))
    }
}

#[test]
fn given_columns_with_all_metadata_when_decoding_then_every_field_is_kept() {
    let wanted = table(vec![
        column(1, None, "a", "struct"),
        column(u64::MAX, Some(1), "", "int32")
            .with_comment(Some(""))
            .with_default_metadata(Some("1".to_owned()), None::<String>, "literal".to_owned()),
        column(300, Some(u64::MAX), "a", "a")
            .with_default_metadata(
                None::<String>,
                Some("a".to_owned()),
                "expression".to_owned(),
            )
            .with_created_with_table(false),
    ]);

    assert_eq!(TableRow::decode(&wanted.encode()).unwrap(), wanted);
}

#[test]
fn given_thousand_nested_columns_when_encoding_then_row_fits_one_value() {
    let columns = (0..1000)
        .flat_map(|index| {
            let id = 1 + index * 5;
            [
                column(id, None, &index.to_string(), "struct"),
                column(id + 1, Some(id), "a", "int64"),
                column(id + 2, Some(id), "b", "varchar"),
                column(id + 3, Some(id), "c", "list"),
                column(id + 4, Some(id + 3), "element", "int64"),
            ]
        })
        .collect();

    assert!(table(columns).encode().len() < 100_000);
}

#[test]
fn given_truncated_columns_when_decoding_then_row_is_rejected() {
    let mut encoded = Vec::new();
    encode_columns(&mut encoded, &[column(1, None, "a", "int32")]);

    for len in 0..encoded.len() {
        assert!(
            decode_columns(&encoded[..len], &mut 0).is_err(),
            "{len} bytes"
        );
    }
}
