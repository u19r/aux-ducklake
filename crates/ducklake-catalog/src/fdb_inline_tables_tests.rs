use super::*;
use crate::{
    CatalogOrderId, INLINE_PAYLOAD_LIMIT_BYTES, inline_data::validate_inline_table_rows_fit_fdb,
};

#[test]
fn inline_row_limit_stays_under_foundationdb_item_limit() {
    assert_eq!(INLINE_PAYLOAD_LIMIT_BYTES, 90 * 1024);
    const { assert!(INLINE_PAYLOAD_LIMIT_BYTES < 100 * 1024) };
    assert!(
        validate_inline_table_rows_fit_fdb(&small_inline_rows_payload(
            INLINE_PAYLOAD_LIMIT_BYTES + 1
        ))
        .is_ok()
    );
    assert!(validate_inline_table_rows_fit_fdb(&oversized_inline_row_payload()).is_err());
}

#[test]
fn current_inline_index_rejects_payloads_without_row_identity() {
    let error = match prepare_inline_payload(
        &SnapshotRow::new(incomplete_order(), RawSnapshotSequence(1)),
        InlineTablePayload {
            table_id: TableId(2),
            schema_id: SchemaId(3),
            payload: b"not-a-row".to_vec(),
        },
    ) {
        Ok(_) => panic!("invalid inline row unexpectedly prepared"),
        Err(error) => error,
    };

    assert!(error.to_string().contains("invalid shape"), "{error}");
}

fn small_inline_rows_payload(min_len: usize) -> Vec<u8> {
    let mut payload = Vec::new();
    let mut row_id = 0_u64;
    while payload.len() <= min_len {
        payload.extend_from_slice(format!("row\t{row_id}\ti:{row_id}\n").as_bytes());
        row_id += 1;
    }
    payload
}

fn oversized_inline_row_payload() -> Vec<u8> {
    let mut payload = b"row\t1\ts:".to_vec();
    payload.extend(std::iter::repeat_n(b'x', INLINE_PAYLOAD_LIMIT_BYTES));
    payload.push(b'\n');
    payload
}

#[test]
fn inline_table_end_order_offset_points_to_raw_versionstamp_bytes() {
    let end_order = CatalogOrderId::fdb_versionstamp([7; CatalogOrderId::FDB_VERSIONSTAMP_LEN], 0);
    let row = InlineTableChunkRow::new(
        TableId(33),
        SchemaId(44),
        ValidityWindow::new(CatalogOrderId::uuid_v7(7), Some(end_order)),
        RawSnapshotSequence(7),
        0,
        1,
        b"row\t1\tvalue\n".to_vec(),
    );

    let encoded = row.encode();
    let offset = InlineTableChunkRow::END_ORDER_BYTES_OFFSET;

    assert_eq!(encoded[offset - 2], 1);
    assert_eq!(encoded[offset - 1], 1);
    assert_eq!(
        &encoded[offset..offset + CatalogOrderId::FDB_VERSIONSTAMP_LEN],
        &[7; CatalogOrderId::FDB_VERSIONSTAMP_LEN]
    );
}
