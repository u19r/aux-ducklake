#[cfg(test)]
mod tests {
    use super::super::*;

    #[test]
    fn request_round_trips_with_payload() {
        let request = RuntimeRequest::new(
            "req-1",
            RuntimeCatalogBackend::FoundationDb,
            "GetSnapshot",
            b"catalog=1".to_vec(),
        )
        .unwrap()
        .with_catalog_id(CatalogId(42))
        .unwrap();

        assert_eq!(
            RuntimeRequest::decode(&request.encode().unwrap()).unwrap(),
            request
        );
    }

    #[test]
    fn request_round_trips_with_commit_read_context() {
        let request = RuntimeRequest::new(
            "req-context",
            RuntimeCatalogBackend::FoundationDb,
            "GetSnapshot",
            Vec::new(),
        )
        .unwrap()
        .with_read_context_id(42)
        .unwrap();

        assert_eq!(
            RuntimeRequest::decode(&request.encode().unwrap()).unwrap(),
            request
        );
    }

    #[test]
    fn atomic_mutation_request_above_previous_one_mib_limit_round_trips() {
        let request = RuntimeRequest::new(
            "req-batched-mutation",
            RuntimeCatalogBackend::FoundationDb,
            "CommitAttempt",
            vec![b'x'; 1_200_000],
        )
        .unwrap();

        assert_eq!(
            RuntimeRequest::decode(&request.encode().unwrap()).unwrap(),
            request
        );
    }

    #[test]
    fn request_decode_defaults_legacy_frames_to_catalog_one() {
        let bytes = b"aux-ducklake-runtime/3\nrequest_id=req-1\nbackend=fdb\noperation=GetSnapshot\npayload_len=0\n\n";

        let request = RuntimeRequest::decode(bytes).unwrap();

        assert_eq!(request.catalog_id, CatalogId(1));
    }

    #[test]
    fn request_rejects_another_protocol_version() {
        let bytes = b"aux-ducklake-runtime/2\nrequest_id=req-1\nbackend=fdb\noperation=GetSnapshot\npayload_len=0\n\n";

        let error = RuntimeRequest::decode(bytes).unwrap_err();

        assert!(
            error
                .to_string()
                .contains("unsupported runtime protocol version 2")
        );
    }

    #[test]
    fn response_round_trips_with_status() {
        let response = RuntimeResponse::ok("req-1", b"snapshot=7".to_vec()).unwrap();

        assert_eq!(
            RuntimeResponse::decode(&response.encode().unwrap()).unwrap(),
            response
        );
    }

    #[test]
    fn given_a_payload_of_many_mebibytes_when_encoded_then_one_frame_holds_it() {
        let response = RuntimeResponse::ok("large", vec![b'x'; 9 << 20]).unwrap();

        assert_eq!(
            RuntimeResponse::decode(&response.encode().unwrap()).unwrap(),
            response
        );
    }

    #[test]
    fn request_rejects_oversized_payload() {
        let error = RuntimeRequest::new(
            "req-1",
            RuntimeCatalogBackend::FoundationDb,
            "CommitDataMutation",
            vec![b'x'; MAX_RUNTIME_PAYLOAD_BYTES + 1],
        )
        .unwrap_err();

        assert!(error.to_string().contains("runtime request payload"));
    }

    #[test]
    fn decode_rejects_payload_length_mismatch() {
        let bytes = b"aux-ducklake-runtime/3\nrequest_id=req-1\nbackend=fdb\noperation=GetSnapshot\npayload_len=10\n\nabc";

        let error = RuntimeRequest::decode(bytes).unwrap_err();

        assert!(error.to_string().contains("payload length mismatch"));
    }

    #[test]
    fn decode_rejects_unknown_header() {
        let bytes = b"aux-ducklake-runtime/3\nrequest_id=req-1\nbackend=fdb\noperation=GetSnapshot\npayload_len=0\nsurprise=true\n\n";

        let error = RuntimeRequest::decode(bytes).unwrap_err();

        assert!(error.to_string().contains("unknown runtime request header"));
    }

    #[test]
    fn request_rejects_shell_like_operation_tokens() {
        let error = RuntimeRequest::new(
            "req-1",
            RuntimeCatalogBackend::FoundationDb,
            "GetSnapshot;rm",
            Vec::new(),
        )
        .unwrap_err();

        assert!(error.to_string().contains("unsupported characters"));
    }
    #[test]
    fn given_borrowed_request_when_decoded_then_payload_points_into_frame() {
        let request = RuntimeRequest::new(
            "borrowed",
            RuntimeCatalogBackend::FoundationDb,
            "CheckSnapshotFence",
            vec![b'x'; 65536],
        )
        .unwrap();
        let frame = request.encode().unwrap();
        let guard = alloc_counter::AllocationGuard::start(
            module_path!(),
            "borrowed_frame",
            file!(),
            line!(),
            None,
        );
        let decoded = RuntimeRequestRef::decode(&frame).unwrap();
        let report = guard.finish();
        assert_eq!(report.allocation_count, 0);
        assert_eq!(decoded.payload, request.payload);
        assert_eq!(
            decoded.payload.as_ptr(),
            frame[frame.len() - decoded.payload.len()..].as_ptr()
        );
    }
}
