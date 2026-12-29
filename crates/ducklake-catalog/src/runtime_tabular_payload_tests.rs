#[cfg(test)]
mod perf_tests {
    use std::time::Instant;

    use alloc_counter::{AllocationGuard, emit_report};

    use super::super::{TabularPayload, parse_u64_field};

    const ROWS: usize = 1_000;

    fn table_payload() -> Vec<u8> {
        let mut payload = Vec::new();
        for index in 0..ROWS {
            payload.extend_from_slice(
                format!("table\t{index}\t0\tuuid-{index}\ttable_{index}\tmain/table_{index}/\t\n")
                    .as_bytes(),
            );
            payload.extend_from_slice(
                format!("column\t{index}\t0\tid\tINTEGER\ttrue\t\t\tNULL\tliteral\n").as_bytes(),
            );
        }
        payload
    }

    #[test]
    fn perf_loop_tabular_payload_fields_reports_allocations() {
        let payload = table_payload();
        let guard = AllocationGuard::start(
            module_path!(),
            "perf_loop_tabular_payload_fields_reports_allocations",
            file!(),
            line!(),
            Some("tabular_payload_fields_2k_rows"),
        );
        let mut table_sum = 0_u64;
        let mut column_sum = 0_u64;
        for row in TabularPayload::new("PerfTabularPayload", &payload).unwrap() {
            let row = row.unwrap();
            let fields = row.fields();
            match fields.as_slice() {
                ["table", table_id, ..] => {
                    table_sum +=
                        parse_u64_field("PerfTabularPayload", table_id, "table_id").unwrap();
                }
                ["column", table_id, column_id, ..] => {
                    table_sum +=
                        parse_u64_field("PerfTabularPayload", table_id, "table_id").unwrap();
                    column_sum +=
                        parse_u64_field("PerfTabularPayload", column_id, "column_id").unwrap();
                }
                _ => panic!("unexpected row"),
            }
        }
        assert_eq!(table_sum, 999_000);
        assert_eq!(column_sum, 0);
        let report = guard.finish();
        emit_report(&report).expect("emit allocation report");
    }

    #[test]
    #[ignore]
    fn perf_loop_tabular_payload_fields_reports_cpu() {
        let payload = table_payload();
        let started = Instant::now();
        let mut table_sum = 0_u64;
        let mut column_sum = 0_u64;
        for row in TabularPayload::new("PerfTabularPayload", &payload).unwrap() {
            let row = row.unwrap();
            let fields = row.fields();
            match fields.as_slice() {
                ["table", table_id, ..] => {
                    table_sum +=
                        parse_u64_field("PerfTabularPayload", table_id, "table_id").unwrap();
                }
                ["column", table_id, column_id, ..] => {
                    table_sum +=
                        parse_u64_field("PerfTabularPayload", table_id, "table_id").unwrap();
                    column_sum +=
                        parse_u64_field("PerfTabularPayload", column_id, "column_id").unwrap();
                }
                _ => panic!("unexpected row"),
            }
        }
        assert_eq!(table_sum, 999_000);
        assert_eq!(column_sum, 0);
        println!(
            "tabular_payload_fields_2k_rows_ns={}",
            started.elapsed().as_nanos()
        );
    }
    #[test]
    fn given_inline_capacity_boundary_when_parsing_then_only_overflow_allocates() {
        for width in [15, 16, 17] {
            let line = (0..width).map(|_| "x").collect::<Vec<_>>().join("\t");
            let guard =
                AllocationGuard::start(module_path!(), "field_capacity", file!(), line!(), None);
            let fields = super::super::TabularFields::new(&line);
            let report = guard.finish();
            assert_eq!(fields.as_slice().len(), width);
            assert_eq!(report.allocation_count == 0, width <= 16);
        }
    }
}

#[test]
fn given_text_with_separators_when_encoded_then_it_fits_one_field_and_reads_back() {
    for text in [
        "",
        "plain",
        "a\tb\nc\rd",
        "\x1a",
        "\x1at",
        "\x1f",
        "NULL",
        "é\t",
    ] {
        let encoded = super::encode_text(text);

        assert!(!encoded.is_empty());
        assert!(!encoded.contains(['\t', '\n', '\r', '\x1f']));
        assert_eq!(super::decode_text(&encoded), text);
    }
}

#[test]
fn given_an_empty_field_when_decoded_then_it_differs_from_empty_text() {
    assert_eq!(super::decode_optional_text(""), None);
    assert_eq!(
        super::decode_optional_text(&super::encode_text("")),
        Some(String::new())
    );
}
