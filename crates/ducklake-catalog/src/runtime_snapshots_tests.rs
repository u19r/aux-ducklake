#[cfg(test)]
mod tests {
    use std::{
        cell::{Cell, RefCell},
        rc::Rc,
    };

    use super::super::{
        ListSnapshotsPayload, SchemaVersionSnapshotScope, SnapshotMetadataChangeIndex,
        list_snapshots_payload, snapshot_by_public_sequence, snapshot_changes_after_payload,
        snapshot_changes_made, snapshot_schema_version, snapshot_schema_versions_by_order,
    };
    use crate::{
        CatalogId, CatalogOrderId, ColumnDrop, ColumnId, DataFileId, DataFileRow, DeleteFileId,
        DeleteFileRow, DuckLakeSnapshotId, FakeOrderedCatalogKv, InlineFileDeletionRow,
        InlineTableFlush, InlinedTableRow, KvBatch, MacroId, MacroImplementationRow, MacroRow,
        OrderedCatalogKv, RangeDirection, RangeItem, RawSnapshotSequence, SchemaId, SchemaRow,
        SnapshotRow, SnapshotTimestampBound, TableColumnRow, TableId, TablePartitionChange,
        TablePartitionFieldRow, TablePartitionRow, TableRow, ValidityWindow,
        commit_append_data_files, commit_append_data_files_with_inline_flushes,
        commit_append_table_columns, commit_change_table_partition, commit_create_macro_rows,
        commit_create_schema_rows, commit_create_table_row, commit_drop_table_columns,
        commit_inline_file_deletions, commit_register_delete_files,
        conflict::write_data_file_change,
        data_file_store::stage_append_data_file,
        expire_snapshots, initialize_catalog_if_absent,
        keys::{
            KeyFamily, conflict_max_catalog_id_key, conflict_max_file_id_key,
            conflict_watermarks_initialized_key, family_prefix, inline_table_change_prefix,
            order_delete_file_change_key, order_delete_file_change_prefix,
            snapshot_data_file_change_prefix, snapshot_timestamp_prefix,
            table_delete_file_change_key, table_object_key,
        },
        latest_snapshot, public_snapshot_sequence_for_order,
        register_inline_table_payload_with_table,
        runtime_catalog_snapshot::{conflict_snapshot_payload, public_snapshot_payload},
        schema_version_state::stage_next_schema_version,
        snapshot_operations::{
            SnapshotOperationKind, snapshot_operation_prefix, stage_snapshot_operation,
        },
        store::stage_snapshot,
    };

    #[test]
    fn given_snapshots_when_selecting_by_timestamp_then_the_nearest_one_is_found() {
        let catalog = CatalogId(1);
        let mut kv = FakeOrderedCatalogKv::new();
        let mut batch = KvBatch::new();
        for (order_number, sequence, created_at_micros) in
            [(10, 1, 1_000), (20, 2, 2_000), (30, 3, 3_000)]
        {
            stage_snapshot(
                &mut batch,
                catalog,
                &SnapshotRow::with_created_at_micros(
                    CatalogOrderId::uuid_v7(order_number),
                    RawSnapshotSequence(sequence),
                    created_at_micros,
                ),
            );
        }
        kv.commit(batch).unwrap();

        let selected = |timestamp, bound| {
            crate::snapshot_by_timestamp(&kv, catalog, timestamp, bound)
                .unwrap()
                .map(|row| row.sequence.0)
        };
        assert_eq!(selected(1_500, SnapshotTimestampBound::Lower), Some(2));
        assert_eq!(selected(1_500, SnapshotTimestampBound::Upper), Some(1));
        assert_eq!(selected(2_000, SnapshotTimestampBound::Lower), Some(2));
        assert_eq!(selected(2_000, SnapshotTimestampBound::Upper), Some(2));
        assert_eq!(selected(999, SnapshotTimestampBound::Upper), None);
        assert_eq!(selected(3_001, SnapshotTimestampBound::Lower), None);
        assert_eq!(selected(i64::MAX, SnapshotTimestampBound::Upper), Some(3));
    }

    #[test]
    fn given_macro_created_when_getting_snapshot_then_public_schema_version_advances() {
        let catalog = CatalogId(1);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();

        let created = commit_create_macro_rows(
            &mut kv,
            catalog,
            vec![MacroRow::new(
                MacroId(7),
                SchemaId(0),
                "simple",
                vec![MacroImplementationRow {
                    dialect: "duckdb".to_owned(),
                    sql: "a".to_owned(),
                    macro_type: "scalar".to_owned(),
                    parameters: Vec::new(),
                }],
                CatalogOrderId::uuid_v7(0),
            )],
            Some(crate::RawSnapshotSequence(1)),
        )
        .unwrap();

        let public_sequence =
            public_snapshot_sequence_for_order(&kv, catalog, created[0].validity.begin_order)
                .unwrap()
                .unwrap();
        assert_eq!(public_sequence, DuckLakeSnapshotId(1));
        assert_eq!(
            snapshot_schema_version(&kv, catalog, created[0].validity.begin_order).unwrap(),
            1
        );
        assert_eq!(
            snapshot_changes_made(&kv, catalog, created[0].validity.begin_order).unwrap(),
            "created_scalar_macro:\"main\".\"simple\""
        );
    }

    #[test]
    fn given_catalog_schema_changes_when_indexing_schema_versions_then_matches_per_snapshot_lookup()
    {
        let catalog = CatalogId(1);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        let schema = commit_create_schema_rows(
            &mut kv,
            catalog,
            vec![SchemaRow::new(
                SchemaId(9),
                "schema-9",
                "extra",
                "extra",
                CatalogOrderId::uuid_v7(0),
            )],
        )
        .unwrap();
        let table = commit_create_table_row(
            &mut kv,
            catalog,
            TableRow::with_catalog_metadata(
                TableId(20),
                schema[0].schema_id,
                "table-20",
                "t",
                "t",
                vec![TableColumnRow::new(
                    ColumnId(1),
                    "id",
                    "BIGINT",
                    false,
                    None,
                )],
                CatalogOrderId::uuid_v7(0),
            ),
        )
        .unwrap();
        commit_create_macro_rows(
            &mut kv,
            catalog,
            vec![MacroRow::new(
                MacroId(30),
                schema[0].schema_id,
                "m",
                vec![MacroImplementationRow {
                    dialect: "duckdb".to_owned(),
                    sql: "1".to_owned(),
                    macro_type: "scalar".to_owned(),
                    parameters: Vec::new(),
                }],
                CatalogOrderId::uuid_v7(0),
            )],
            Some(RawSnapshotSequence(3)),
        )
        .unwrap();

        let allocations = alloc_counter::AllocationGuard::start(
            module_path!(),
            "snapshot_schema_map",
            file!(),
            line!(),
            Some("hundred_lookups"),
        );
        for _ in 0..100 {
            let versions =
                snapshot_schema_versions_by_order(&kv, catalog, SchemaVersionSnapshotScope::All)
                    .unwrap();
            assert!(versions.get(&table.validity.begin_order).is_some());
            std::hint::black_box(versions);
        }
        let allocations = allocations.finish();
        eprintln!(
            "snapshot_map_allocations={} bytes={}",
            allocations.allocation_count, allocations.allocated_bytes
        );
        let indexed =
            snapshot_schema_versions_by_order(&kv, catalog, SchemaVersionSnapshotScope::All)
                .unwrap();
        for snapshot in [schema[0].validity.begin_order, table.validity.begin_order] {
            assert_eq!(
                indexed.get(&snapshot).copied(),
                Some(snapshot_schema_version(&kv, catalog, snapshot).unwrap())
            );
        }
        let latest = latest_snapshot(&kv, catalog).unwrap().unwrap();
        assert_eq!(
            indexed.get(&latest.order).copied(),
            Some(snapshot_schema_version(&kv, catalog, latest.order).unwrap())
        );
    }

    #[test]
    fn given_expired_snapshot_when_indexing_schema_versions_then_active_and_raw_scopes_stay_separate()
     {
        let catalog = CatalogId(1);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        let created = commit_create_table_row(
            &mut kv,
            catalog,
            TableRow::new(TableId(10), "orders", CatalogOrderId::uuid_v7(0)),
        )
        .unwrap();
        let original = latest_snapshot(&kv, catalog).unwrap().unwrap();
        commit_append_table_columns(
            &mut kv,
            catalog,
            TableId(10),
            vec![TableColumnRow::new(
                ColumnId(2),
                "added",
                "INTEGER",
                true,
                None,
            )],
        )
        .unwrap();
        expire_snapshots(&mut kv, catalog, &[original.sequence]).unwrap();
        let raw = snapshot_schema_versions_by_order(&kv, catalog, SchemaVersionSnapshotScope::All)
            .unwrap();
        let active =
            snapshot_schema_versions_by_order(&kv, catalog, SchemaVersionSnapshotScope::Active)
                .unwrap();
        assert_eq!(raw.get(&created.validity.begin_order), Some(&1));
        assert_eq!(active.get(&created.validity.begin_order), None);
        let latest = latest_snapshot(&kv, catalog).unwrap().unwrap();
        assert_eq!(active.get(&latest.order), Some(&2));
    }

    #[test]
    fn given_many_equivalent_table_versions_when_rendering_changes_then_work_stays_bounded() {
        let catalog = CatalogId(1);
        let kv = FakeOrderedCatalogKv::new();
        let version_count = 5_000;
        let tables = (0..version_count)
            .map(|version| {
                let begin = CatalogOrderId::uuid_v7(version);
                let mut table = table_with_columns(TableId(1), "events", begin);
                table.validity = ValidityWindow::new(
                    begin,
                    (version + 1 < version_count).then(|| CatalogOrderId::uuid_v7(version + 1)),
                );
                table
            })
            .collect::<Vec<_>>();
        let metadata = SnapshotMetadataChangeIndex::new(&[], &tables, &[], &[]);

        for version in 1..version_count {
            assert!(
                metadata
                    .changes_at(&kv, catalog, CatalogOrderId::uuid_v7(version))
                    .unwrap()
                    .is_empty()
            );
        }
    }

    #[test]
    fn given_added_and_removed_files_with_rewrite_marker_when_getting_snapshot_changes_then_reports_rewrite_delete()
     {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let order = CatalogOrderId::uuid_v7(7);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        let mut batch = KvBatch::new();
        write_data_file_change(
            &mut batch,
            catalog,
            table_id,
            order,
            crate::DataFileChangeKind::Removed,
            DataFileId(1),
        );
        write_data_file_change(
            &mut batch,
            catalog,
            table_id,
            order,
            crate::DataFileChangeKind::Added,
            DataFileId(2),
        );
        stage_snapshot_operation(
            &mut batch,
            catalog,
            order,
            SnapshotOperationKind::RewriteDelete,
            table_id,
        );
        kv.commit(batch).unwrap();

        let changes = snapshot_changes_made(&kv, catalog, order).unwrap();

        assert_eq!(changes, "rewrite_delete:10");
    }

    #[test]
    fn given_rewrite_delete_operation_when_getting_snapshot_changes_then_reports_rewrite_delete() {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let order = CatalogOrderId::uuid_v7(7);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        let mut batch = KvBatch::new();
        write_data_file_change(
            &mut batch,
            catalog,
            table_id,
            order,
            crate::DataFileChangeKind::Removed,
            DataFileId(1),
        );
        write_data_file_change(
            &mut batch,
            catalog,
            table_id,
            order,
            crate::DataFileChangeKind::Added,
            DataFileId(2),
        );
        stage_snapshot_operation(
            &mut batch,
            catalog,
            order,
            SnapshotOperationKind::RewriteDelete,
            table_id,
        );
        kv.commit(batch).unwrap();

        let changes = snapshot_changes_made(&kv, catalog, order).unwrap();

        assert_eq!(changes, "rewrite_delete:10");
    }

    #[test]
    fn given_added_and_removed_files_without_rewrite_marker_when_getting_snapshot_changes_then_reports_insert_and_delete()
     {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        commit_append_data_files(
            &mut kv,
            catalog,
            vec![DataFileRow::new(
                DataFileId(1),
                table_id,
                "main/table/source.parquet",
                10,
                100,
                CatalogOrderId::uuid_v7(1),
            )],
        )
        .unwrap();
        commit_register_delete_files(
            &mut kv,
            catalog,
            vec![DeleteFileRow::new(
                DeleteFileId(20),
                DataFileId(1),
                "main/table/source-delete.parquet",
                3,
                50,
                CatalogOrderId::uuid_v7(2),
            )],
        )
        .unwrap();

        let order = CatalogOrderId::uuid_v7(7);
        let mut batch = KvBatch::new();
        write_data_file_change(
            &mut batch,
            catalog,
            table_id,
            order,
            crate::DataFileChangeKind::Removed,
            DataFileId(1),
        );
        write_data_file_change(
            &mut batch,
            catalog,
            table_id,
            order,
            crate::DataFileChangeKind::Added,
            DataFileId(2),
        );
        kv.commit(batch).unwrap();

        let changes = snapshot_changes_made(&kv, catalog, order).unwrap();

        assert_eq!(changes, "inserted_into_table:10,deleted_from_table:10");
    }

    #[test]
    fn given_inline_table_registration_when_getting_snapshot_then_raw_schema_version_does_not_advance()
     {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        let created_table = commit_create_table_row(
            &mut kv,
            catalog,
            table_with_columns(table_id, "orders", CatalogOrderId::uuid_v7(0)),
        )
        .unwrap();
        let create_snapshot = latest_snapshot(&kv, catalog).unwrap().unwrap();
        let create_schema_version =
            snapshot_schema_version(&kv, catalog, create_snapshot.order).unwrap();

        let mut table_with_inline = created_table;
        table_with_inline
            .inlined_data_tables
            .push(InlinedTableRow::new("orders_inlined_1", 1));
        register_inline_table_payload_with_table(
            &mut kv,
            catalog,
            table_with_inline,
            SchemaId(1),
            b"row\t1\ti:7\n".to_vec(),
        )
        .unwrap();

        let latest = latest_snapshot(&kv, catalog).unwrap().unwrap();
        assert_eq!(
            snapshot_schema_version(&kv, catalog, latest.order).unwrap(),
            create_schema_version
        );
    }

    #[test]
    fn given_inline_rows_are_flushed_then_snapshot_changes_report_inline_categories() {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let schema_id = SchemaId(1);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        let created_table = commit_create_table_row(
            &mut kv,
            catalog,
            table_with_columns(table_id, "orders", CatalogOrderId::uuid_v7(0)),
        )
        .unwrap();
        let mut table_with_inline = created_table;
        table_with_inline
            .inlined_data_tables
            .push(InlinedTableRow::new(
                "ducklake_inlined_data_10_1",
                schema_id.0,
            ));
        register_inline_table_payload_with_table(
            &mut kv,
            catalog,
            table_with_inline,
            schema_id,
            b"row\t1\ti:7\n".to_vec(),
        )
        .unwrap();
        let inline_snapshot = latest_snapshot(&kv, catalog).unwrap().unwrap();

        assert_eq!(
            snapshot_changes_made(&kv, catalog, inline_snapshot.order).unwrap(),
            "inlined_insert:10"
        );

        commit_append_data_files_with_inline_flushes(
            &mut kv,
            catalog,
            vec![DataFileRow::new(
                DataFileId(20),
                table_id,
                "main/orders/file.parquet",
                1,
                128,
                CatalogOrderId::uuid_v7(0),
            )],
            &[InlineTableFlush::new(
                table_id,
                schema_id,
                inline_snapshot.sequence,
            )],
        )
        .unwrap();
        let flush_snapshot = latest_snapshot(&kv, catalog).unwrap().unwrap();
        let kv = EndOrderScanRecordingKv::new(kv, catalog);

        assert_eq!(
            snapshot_changes_made(&kv, catalog, flush_snapshot.order).unwrap(),
            "flushed_inlined:10"
        );
        assert_eq!(
            kv.end_order_scan_count(),
            0,
            "flush classification must use the order-first snapshot operation index"
        );
    }

    #[test]
    fn given_conflict_check_then_storage_returns_only_changes_after_base_public_snapshot() {
        let catalog = CatalogId(1);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        commit_create_schema_rows(
            &mut kv,
            catalog,
            vec![SchemaRow::new(
                SchemaId(0),
                "main-uuid",
                "main",
                "main/",
                CatalogOrderId::uuid_v7(0),
            )],
        )
        .unwrap();
        commit_create_table_row(
            &mut kv,
            catalog,
            table_with_columns(TableId(10), "orders", CatalogOrderId::uuid_v7(0)),
        )
        .unwrap();

        let payload = decode_test_text(
            snapshot_changes_after_payload(&kv, catalog, DuckLakeSnapshotId(0)).unwrap(),
        )
        .unwrap();

        assert_eq!(
            payload,
            "changes_made=created_schema:\"main\",created_table:\"main\".\"orders\"\n"
        );
    }

    #[test]
    fn given_snapshot_ids_shift_after_expiry_when_requested_by_ducklake_id_then_stable_ids_are_returned()
     {
        let catalog = CatalogId(1);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        stage_table_snapshot(&mut kv, catalog, 10, TableId(10), "orders", 1);
        stage_data_snapshot(&mut kv, catalog, 20, 2, DataFileId(20), TableId(10));
        stage_delete_file_snapshot(&mut kv, catalog, 30, 3, DeleteFileId(30), TableId(10));
        stage_delete_file_snapshot(&mut kv, catalog, 40, 4, DeleteFileId(40), TableId(10));
        let mut batch = KvBatch::new();
        stage_snapshot(
            &mut batch,
            catalog,
            &SnapshotRow::new(CatalogOrderId::uuid_v7(50), RawSnapshotSequence(5)),
        );
        kv.commit(batch).unwrap();
        expire_snapshots(&mut kv, catalog, &[RawSnapshotSequence(3)]).unwrap();

        let payload = decode_test_text(
            list_snapshots_payload(
                &kv,
                catalog,
                ListSnapshotsPayload {
                    older_than_micros: None,
                    requested_ducklake_ids: Some(vec![
                        DuckLakeSnapshotId(1),
                        DuckLakeSnapshotId(2),
                        DuckLakeSnapshotId(4),
                    ]),
                    protect_latest: true,
                },
            )
            .unwrap(),
        )
        .unwrap();

        assert!(payload.contains("snapshot_count=3"), "{payload}");
        assert!(payload.contains("snapshot\t1\t"));
        assert!(payload.contains("snapshot\t2\t"));
        assert!(payload.contains("snapshot\t4\t"));
        assert!(!payload.contains("snapshot\t3\t"));
        assert!(!payload.contains("snapshot\t5\t"));
    }

    #[test]
    fn given_snapshot_expired_when_resolving_public_snapshot_then_raw_history_remains_internal_only()
     {
        let catalog = CatalogId(1);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        let expired = SnapshotRow::new(CatalogOrderId::uuid_v7(10), RawSnapshotSequence(1));
        let current = SnapshotRow::new(CatalogOrderId::uuid_v7(20), RawSnapshotSequence(2));
        let mut batch = KvBatch::new();
        stage_snapshot(&mut batch, catalog, &expired);
        stage_snapshot(&mut batch, catalog, &current);
        kv.commit(batch).unwrap();

        expire_snapshots(&mut kv, catalog, &[expired.sequence]).unwrap();

        assert_eq!(
            snapshot_by_public_sequence(&kv, catalog, DuckLakeSnapshotId(expired.sequence.0))
                .unwrap(),
            None
        );
        let payload =
            public_snapshot_payload(&kv, catalog, DuckLakeSnapshotId(expired.sequence.0)).unwrap();
        assert_eq!(
            decode_test_text(payload).unwrap(),
            "catalog_snapshot_exists=false\n"
        );
        assert!(
            crate::snapshot_by_raw_sequence(&kv, catalog, expired.sequence)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn given_expired_schema_change_snapshot_when_table_still_current_then_schema_version_survives()
    {
        let catalog = CatalogId(1);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        stage_table_snapshot(&mut kv, catalog, 10, TableId(10), "orders", 1);
        let first_file_order = CatalogOrderId::uuid_v7(20);
        stage_data_snapshot(&mut kv, catalog, 20, 2, DataFileId(20), TableId(10));
        stage_data_snapshot(&mut kv, catalog, 30, 3, DataFileId(21), TableId(10));

        expire_snapshots(
            &mut kv,
            catalog,
            &[RawSnapshotSequence(1), RawSnapshotSequence(2)],
        )
        .unwrap();
        let current = latest_snapshot(&kv, catalog).unwrap().unwrap();
        let payload = decode_test_text(conflict_snapshot_payload(&kv, catalog).unwrap()).unwrap();

        assert_eq!(current.sequence, RawSnapshotSequence(3));
        assert!(payload.contains("ducklake_schema_version=1\n"), "{payload}");
        assert_eq!(
            snapshot_schema_version(&kv, catalog, current.order).unwrap(),
            1
        );
        // Files that the current snapshot reads still name their snapshot.
        assert_eq!(
            public_snapshot_sequence_for_order(&kv, catalog, first_file_order).unwrap(),
            Some(DuckLakeSnapshotId(2))
        );
        assert_eq!(
            snapshot_by_public_sequence(&kv, catalog, DuckLakeSnapshotId(2)).unwrap(),
            None
        );
    }

    #[test]
    fn given_expired_add_column_snapshot_when_listing_public_snapshots_then_schema_version_survives()
     {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        commit_create_table_row(
            &mut kv,
            catalog,
            table_with_columns(table_id, "orders", CatalogOrderId::uuid_v7(0)),
        )
        .unwrap();
        commit_append_table_columns(
            &mut kv,
            catalog,
            table_id,
            vec![TableColumnRow::new(
                ColumnId(2),
                "status",
                "VARCHAR",
                false,
                None,
            )],
        )
        .unwrap();
        let add_column = latest_snapshot(&kv, catalog).unwrap().unwrap();
        commit_drop_table_columns(&mut kv, catalog, &[ColumnDrop::new(table_id, ColumnId(1))])
            .unwrap();
        let latest = latest_snapshot(&kv, catalog).unwrap().unwrap();
        expire_snapshots(&mut kv, catalog, &[add_column.sequence]).unwrap();

        let payload = decode_test_text(
            list_snapshots_payload(
                &kv,
                catalog,
                ListSnapshotsPayload {
                    older_than_micros: None,
                    requested_ducklake_ids: None,
                    protect_latest: false,
                },
            )
            .unwrap(),
        )
        .unwrap();
        let latest_line = payload
            .lines()
            .rfind(|line| line.starts_with("snapshot\t"))
            .unwrap();
        let fields = latest_line.split('\t').collect::<Vec<_>>();

        assert_eq!(latest.sequence, RawSnapshotSequence(3));
        assert_eq!(fields[3], "3", "{payload}");
    }

    #[test]
    fn given_conflict_check_then_latest_snapshot_metadata_avoids_public_snapshot_listing() {
        let catalog = CatalogId(1);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        commit_create_schema_rows(
            &mut kv,
            catalog,
            vec![SchemaRow::new(
                SchemaId(0),
                "main-uuid",
                "main",
                "main/",
                CatalogOrderId::uuid_v7(0),
            )],
        )
        .unwrap();
        commit_create_table_row(
            &mut kv,
            catalog,
            table_with_columns(TableId(10), "orders", CatalogOrderId::uuid_v7(0)),
        )
        .unwrap();

        let payload = decode_test_text(conflict_snapshot_payload(&kv, catalog).unwrap()).unwrap();

        assert!(payload.contains("ducklake_snapshot_id=2\n"));
        assert!(payload.contains("ducklake_schema_version=2\n"));
        assert!(payload.contains("ducklake_next_catalog_id=11\n"));
        assert!(payload.contains("ducklake_next_file_id=0\n"));
    }

    #[test]
    fn given_data_commit_after_schema_changes_when_getting_conflict_snapshot_then_schema_version_stays_current()
     {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        commit_create_schema_rows(
            &mut kv,
            catalog,
            vec![SchemaRow::new(
                SchemaId(0),
                "main-uuid",
                "main",
                "main/",
                CatalogOrderId::uuid_v7(0),
            )],
        )
        .unwrap();
        let table = commit_create_table_row(
            &mut kv,
            catalog,
            table_with_columns(table_id, "orders", CatalogOrderId::uuid_v7(0)),
        )
        .unwrap();

        commit_append_data_files(
            &mut kv,
            catalog,
            vec![DataFileRow::new(
                DataFileId(20),
                table.table_id,
                "file-20.parquet",
                10,
                128,
                CatalogOrderId::uuid_v7(0),
            )],
        )
        .unwrap();
        let payload = decode_test_text(conflict_snapshot_payload(&kv, catalog).unwrap()).unwrap();

        assert!(payload.contains("ducklake_snapshot_id=3\n"));
        assert!(payload.contains("ducklake_schema_version=2\n"));
    }

    #[test]
    fn given_explicit_schema_created_before_table_then_public_snapshots_stay_separate() {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        commit_create_schema_rows(
            &mut kv,
            catalog,
            vec![SchemaRow::new(
                SchemaId(1),
                "s1-uuid",
                "s1",
                "s1/",
                CatalogOrderId::uuid_v7(0),
            )],
        )
        .unwrap();
        let mut table = table_with_columns(table_id, "orders", CatalogOrderId::uuid_v7(0));
        table.schema_id = SchemaId(1);
        table.path = "s1/orders".to_owned();
        commit_create_table_row(&mut kv, catalog, table).unwrap();

        let payload = decode_test_text(
            list_snapshots_payload(
                &kv,
                catalog,
                ListSnapshotsPayload {
                    older_than_micros: None,
                    requested_ducklake_ids: None,
                    protect_latest: false,
                },
            )
            .unwrap(),
        )
        .unwrap();

        assert!(payload.contains("snapshot_count=3"));
        assert!(payload.contains("snapshot\t1\t"));
        assert!(payload.contains("created_schema:\"s1\""));
        assert!(payload.contains("snapshot\t2\t"));
        assert!(payload.contains("created_table:\"s1\".\"orders\""));
    }

    #[test]
    fn given_table_renamed_when_listing_snapshots_then_new_table_name_is_findable() {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        stage_table_snapshot(&mut kv, catalog, 10, table_id, "a", 1);
        stage_table_rename_snapshot(
            &mut kv,
            catalog,
            TableRenameSnapshot {
                previous_order_number: 10,
                next_order_number: 20,
                table_id,
                previous_name: "a",
                next_name: "b",
                sequence: 2,
            },
        );

        let payload = decode_test_text(
            list_snapshots_payload(
                &kv,
                catalog,
                ListSnapshotsPayload {
                    older_than_micros: None,
                    requested_ducklake_ids: None,
                    protect_latest: false,
                },
            )
            .unwrap(),
        )
        .unwrap();

        assert!(payload.contains("snapshot_count=3"), "{payload}");
        assert!(
            payload.contains("created_table:\"main\".\"b\""),
            "{payload}"
        );
    }

    #[test]
    fn given_latest_public_snapshot_when_resolving_then_snapshot_history_is_not_scanned() {
        let catalog = CatalogId(1);
        let mut inner = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut inner, catalog).unwrap();
        commit_create_table_row(
            &mut inner,
            catalog,
            table_with_columns(TableId(10), "orders", CatalogOrderId::uuid_v7(0)),
        )
        .unwrap();
        let latest = latest_snapshot(&inner, catalog).unwrap().unwrap();
        let kv = SnapshotTimestampScanRecordingKv::new(inner, catalog);

        let public =
            snapshot_by_public_sequence(&kv, catalog, DuckLakeSnapshotId(latest.sequence.0))
                .unwrap()
                .unwrap();

        assert_eq!(public, latest);
        assert_eq!(kv.snapshot_timestamp_scan_count(), 0);
    }

    #[test]
    fn given_inline_file_delete_after_append_when_mapping_public_snapshots_then_delete_stays_separate()
     {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        commit_create_table_row(
            &mut kv,
            catalog,
            table_with_columns(table_id, "orders", CatalogOrderId::uuid_v7(0)),
        )
        .unwrap();
        let [file] = commit_append_data_files(
            &mut kv,
            catalog,
            vec![
                DataFileRow::new(
                    DataFileId(1),
                    table_id,
                    "main/orders/file.parquet",
                    20,
                    256,
                    CatalogOrderId::uuid_v7(0),
                )
                .with_row_id_start(0),
            ],
        )
        .unwrap()
        .try_into()
        .unwrap();
        commit_inline_file_deletions(
            &mut kv,
            catalog,
            vec![InlineFileDeletionRow::new(
                table_id,
                file.data_file_id,
                0,
                CatalogOrderId::uuid_v7(0),
            )],
        )
        .unwrap();
        let delete_snapshot = latest_snapshot(&kv, catalog).unwrap().unwrap();

        let append_public = snapshot_by_public_sequence(&kv, catalog, DuckLakeSnapshotId(2))
            .unwrap()
            .unwrap();
        let delete_public = snapshot_by_public_sequence(&kv, catalog, DuckLakeSnapshotId(3))
            .unwrap()
            .unwrap();

        assert_eq!(append_public.order, file.validity.begin_order);
        assert_eq!(delete_public.order, delete_snapshot.order);
        assert_ne!(append_public.order, delete_public.order);
        let orders = [append_public.order, delete_public.order]
            .into_iter()
            .collect();
        let sequences = crate::snapshot_ids::snapshot_ids_at(&kv, catalog, &orders).unwrap();
        assert_eq!(sequences[&append_public.order], 2);
        assert_eq!(sequences[&delete_public.order], 3);

        expire_snapshots(&mut kv, catalog, &[RawSnapshotSequence(2)]).unwrap();
        let sequences = crate::snapshot_ids::snapshot_ids_at(&kv, catalog, &orders).unwrap();
        assert_eq!(sequences[&append_public.order], 2);
        assert_eq!(sequences[&delete_public.order], 3);
    }

    #[test]
    fn given_table_changes_and_append_when_listing_snapshots_then_each_commit_is_one_snapshot() {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        commit_create_table_row(
            &mut kv,
            catalog,
            table_with_columns(table_id, "orders", CatalogOrderId::uuid_v7(0)),
        )
        .unwrap();
        commit_change_table_partition(
            &mut kv,
            catalog,
            &TablePartitionChange::new(table_id, Some(identity_partition(ColumnId(1)))),
            None,
        )
        .unwrap();
        commit_append_data_files(
            &mut kv,
            catalog,
            vec![DataFileRow::new(
                DataFileId(1),
                table_id,
                "main/orders/file.parquet",
                3,
                1024,
                CatalogOrderId::uuid_v7(0),
            )],
        )
        .unwrap();

        let payload = decode_test_text(
            list_snapshots_payload(
                &kv,
                catalog,
                ListSnapshotsPayload {
                    older_than_micros: None,
                    requested_ducklake_ids: None,
                    protect_latest: false,
                },
            )
            .unwrap(),
        )
        .unwrap();

        let changes = payload
            .lines()
            .filter_map(|line| line.strip_prefix("snapshot\t"))
            .map(|line| line.split('\t').collect::<Vec<_>>())
            .map(|fields| (fields[0], fields[4]))
            .collect::<Vec<_>>();
        assert!(payload.contains("snapshot_count=4"), "{payload}");
        assert_eq!(
            changes,
            [
                ("0", "created_schema:\"main\""),
                ("1", "created_table:\"main\".\"orders\""),
                ("2", "altered_table:10"),
                ("3", "inserted_into_table:10"),
            ]
        );
    }

    #[test]
    fn given_delete_file_change_then_snapshot_changes_report_table_delete() {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        stage_table_snapshot(&mut kv, catalog, 10, table_id, "orders", 1);
        stage_delete_file_snapshot(&mut kv, catalog, 20, 2, DeleteFileId(5), table_id);

        let payload = decode_test_text(
            list_snapshots_payload(
                &kv,
                catalog,
                ListSnapshotsPayload {
                    older_than_micros: None,
                    requested_ducklake_ids: None,
                    protect_latest: false,
                },
            )
            .unwrap(),
        )
        .unwrap();

        assert!(payload.contains("snapshot_count=3"));
        assert!(payload.contains("deleted_from_table:10"));
    }

    #[test]
    fn given_recorded_changes_when_rendering_all_snapshots_then_change_indexes_are_not_read_and_watermarks_are_loaded_once()
     {
        let catalog = CatalogId(1);
        let mut inner = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut inner, catalog).unwrap();
        stage_table_snapshot(&mut inner, catalog, 10, TableId(1), "orders", 1);
        stage_data_snapshot(&mut inner, catalog, 20, 2, DataFileId(20), TableId(1));
        stage_data_snapshot(&mut inner, catalog, 30, 3, DataFileId(21), TableId(1));
        let mut changes = KvBatch::new();
        for mut snapshot in crate::list_all_snapshots(&inner, catalog).unwrap() {
            snapshot.changes_made = Some(format!("recorded:{}", snapshot.sequence));
            stage_snapshot(&mut changes, catalog, &snapshot);
        }
        inner.commit(changes).unwrap();
        let mut watermarks = KvBatch::new();
        watermarks.put(
            conflict_max_catalog_id_key(catalog),
            1_u64.to_be_bytes().to_vec(),
        );
        watermarks.put(
            conflict_max_file_id_key(catalog),
            21_u64.to_be_bytes().to_vec(),
        );
        inner.commit(watermarks).unwrap();
        let kv = SnapshotRenderReadRecordingKv::new(inner, catalog);

        let payload = decode_test_text(
            list_snapshots_payload(
                &kv,
                catalog,
                ListSnapshotsPayload {
                    older_than_micros: None,
                    requested_ducklake_ids: None,
                    protect_latest: false,
                },
            )
            .unwrap(),
        )
        .unwrap();

        assert!(payload.contains("snapshot_count=4"), "{payload}");
        for sequence in 0..=3 {
            assert!(
                payload.contains(&format!("\trecorded:{sequence}\t")),
                "{payload}"
            );
        }
        assert_eq!(kv.data_change_scans.get(), 0);
        assert_eq!(kv.delete_change_scans.get(), 0);
        assert_eq!(kv.inline_change_scans.get(), 0);
        assert_eq!(kv.operation_scans.get(), 0);
        assert_eq!(kv.watermark_batch_gets.get(), 1);
    }

    struct SnapshotTimestampScanRecordingKv {
        inner: FakeOrderedCatalogKv,
        snapshot_timestamp_prefix: Vec<u8>,
        snapshot_timestamp_scans: Rc<RefCell<usize>>,
    }

    struct EndOrderScanRecordingKv {
        inner: FakeOrderedCatalogKv,
        end_order_prefix: Vec<u8>,
        end_order_scans: Rc<RefCell<usize>>,
    }

    struct SnapshotRenderReadRecordingKv {
        inner: FakeOrderedCatalogKv,
        data_change_prefix: Vec<u8>,
        delete_change_prefix: Vec<u8>,
        inline_change_prefix: Vec<u8>,
        operation_prefix: Vec<u8>,
        watermark_keys: [Vec<u8>; 3],
        data_change_scans: Cell<usize>,
        delete_change_scans: Cell<usize>,
        inline_change_scans: Cell<usize>,
        operation_scans: Cell<usize>,
        watermark_batch_gets: Cell<usize>,
    }

    impl SnapshotRenderReadRecordingKv {
        fn new(inner: FakeOrderedCatalogKv, catalog: CatalogId) -> Self {
            Self {
                inner,
                data_change_prefix: snapshot_data_file_change_prefix(catalog),
                delete_change_prefix: order_delete_file_change_prefix(catalog),
                inline_change_prefix: inline_table_change_prefix(catalog),
                operation_prefix: snapshot_operation_prefix(catalog),
                watermark_keys: [
                    conflict_watermarks_initialized_key(catalog),
                    conflict_max_catalog_id_key(catalog),
                    conflict_max_file_id_key(catalog),
                ],
                data_change_scans: Cell::new(0),
                delete_change_scans: Cell::new(0),
                inline_change_scans: Cell::new(0),
                operation_scans: Cell::new(0),
                watermark_batch_gets: Cell::new(0),
            }
        }

        fn record_scan(&self, key: &[u8]) {
            for (prefix, count) in [
                (&self.data_change_prefix, &self.data_change_scans),
                (&self.delete_change_prefix, &self.delete_change_scans),
                (&self.inline_change_prefix, &self.inline_change_scans),
                (&self.operation_prefix, &self.operation_scans),
            ] {
                if key.starts_with(prefix) {
                    count.set(count.get().saturating_add(1));
                }
            }
        }
    }

    impl OrderedCatalogKv for SnapshotRenderReadRecordingKv {
        fn get(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
            OrderedCatalogKv::get(&self.inner, key)
        }

        fn batch_get(&self, keys: &[Vec<u8>]) -> crate::CatalogResult<Vec<Option<Vec<u8>>>> {
            if keys == self.watermark_keys {
                self.watermark_batch_gets
                    .set(self.watermark_batch_gets.get().saturating_add(1));
            }
            OrderedCatalogKv::batch_get(&self.inner, keys)
        }

        fn scan_prefix(
            &self,
            prefix: &[u8],
            direction: RangeDirection,
            limit: usize,
        ) -> crate::CatalogResult<Vec<RangeItem>> {
            self.record_scan(prefix);
            OrderedCatalogKv::scan_prefix(&self.inner, prefix, direction, limit)
        }

        fn scan_range(
            &self,
            start: &[u8],
            end: &[u8],
            direction: RangeDirection,
            limit: usize,
        ) -> crate::CatalogResult<Vec<RangeItem>> {
            self.record_scan(start);
            OrderedCatalogKv::scan_range(&self.inner, start, end, direction, limit)
        }

        fn read_conflict_fence(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
            OrderedCatalogKv::read_conflict_fence(&self.inner, key)
        }
    }

    impl EndOrderScanRecordingKv {
        fn new(inner: FakeOrderedCatalogKv, catalog: CatalogId) -> Self {
            Self {
                inner,
                end_order_prefix: family_prefix(catalog, KeyFamily::EndOrder),
                end_order_scans: Rc::new(RefCell::new(0)),
            }
        }

        fn end_order_scan_count(&self) -> usize {
            *self.end_order_scans.borrow()
        }
    }

    impl OrderedCatalogKv for EndOrderScanRecordingKv {
        fn get(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
            OrderedCatalogKv::get(&self.inner, key)
        }

        fn scan_prefix(
            &self,
            prefix: &[u8],
            direction: RangeDirection,
            limit: usize,
        ) -> crate::CatalogResult<Vec<RangeItem>> {
            if prefix == self.end_order_prefix.as_slice() {
                *self.end_order_scans.borrow_mut() += 1;
            }
            OrderedCatalogKv::scan_prefix(&self.inner, prefix, direction, limit)
        }

        fn scan_range(
            &self,
            start: &[u8],
            end: &[u8],
            direction: RangeDirection,
            limit: usize,
        ) -> crate::CatalogResult<Vec<RangeItem>> {
            OrderedCatalogKv::scan_range(&self.inner, start, end, direction, limit)
        }

        fn read_conflict_fence(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
            OrderedCatalogKv::read_conflict_fence(&self.inner, key)
        }
    }

    impl SnapshotTimestampScanRecordingKv {
        fn new(inner: FakeOrderedCatalogKv, catalog: CatalogId) -> Self {
            Self {
                inner,
                snapshot_timestamp_prefix: snapshot_timestamp_prefix(catalog),
                snapshot_timestamp_scans: Rc::new(RefCell::new(0)),
            }
        }

        fn snapshot_timestamp_scan_count(&self) -> usize {
            *self.snapshot_timestamp_scans.borrow()
        }
    }

    impl OrderedCatalogKv for SnapshotTimestampScanRecordingKv {
        fn catalog_cache_namespace(&self) -> crate::CatalogCacheNamespace {
            self.inner
                .catalog_cache_namespace()
                .with_read_context(crate::store::active_runtime_read_context_id())
        }

        fn get(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
            OrderedCatalogKv::get(&self.inner, key)
        }

        fn scan_prefix(
            &self,
            prefix: &[u8],
            direction: RangeDirection,
            limit: usize,
        ) -> crate::CatalogResult<Vec<RangeItem>> {
            if prefix == self.snapshot_timestamp_prefix.as_slice() {
                *self.snapshot_timestamp_scans.borrow_mut() += 1;
            }
            OrderedCatalogKv::scan_prefix(&self.inner, prefix, direction, limit)
        }

        fn scan_range(
            &self,
            start: &[u8],
            end: &[u8],
            direction: RangeDirection,
            limit: usize,
        ) -> crate::CatalogResult<Vec<RangeItem>> {
            OrderedCatalogKv::scan_range(&self.inner, start, end, direction, limit)
        }

        fn read_conflict_fence(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
            OrderedCatalogKv::read_conflict_fence(&self.inner, key)
        }
    }

    fn table_with_columns(table_id: TableId, name: &str, begin_order: CatalogOrderId) -> TableRow {
        TableRow::with_catalog_metadata(
            table_id,
            SchemaId(0),
            format!("{name}-uuid"),
            name,
            format!("main/{name}"),
            vec![TableColumnRow::new(
                ColumnId(1),
                "id",
                "INTEGER",
                false,
                None,
            )],
            begin_order,
        )
    }

    fn identity_partition(column_id: ColumnId) -> TablePartitionRow {
        TablePartitionRow::new(
            1,
            vec![TablePartitionFieldRow::new(0, column_id, "identity")],
        )
    }

    fn stage_table_snapshot(
        kv: &mut FakeOrderedCatalogKv,
        catalog: CatalogId,
        order_number: u128,
        table_id: TableId,
        name: &str,
        sequence: u64,
    ) {
        let order = CatalogOrderId::uuid_v7(order_number);
        let mut table = table_with_columns(table_id, name, order);
        table.validity = ValidityWindow::new(order, None);
        let mut batch = KvBatch::new();
        let snapshot = SnapshotRow::new(order, crate::RawSnapshotSequence(sequence));
        stage_snapshot(&mut batch, catalog, &snapshot);
        stage_next_schema_version(kv, &mut batch, catalog, &snapshot).unwrap();
        batch.put(table_object_key(catalog, table_id, order), table.encode());
        kv.commit(batch).unwrap();
    }

    fn stage_data_snapshot(
        kv: &mut FakeOrderedCatalogKv,
        catalog: CatalogId,
        order_number: u128,
        sequence: u64,
        data_file_id: DataFileId,
        table_id: TableId,
    ) {
        let order = CatalogOrderId::uuid_v7(order_number);
        let mut file = DataFileRow::new(
            data_file_id,
            table_id,
            format!("main/table-{}/file-{}.parquet", table_id.0, data_file_id.0),
            1,
            128,
            order,
        );
        file.validity = ValidityWindow::new(order, None);
        let mut batch = KvBatch::new();
        stage_snapshot(
            &mut batch,
            catalog,
            &SnapshotRow::new(order, crate::RawSnapshotSequence(sequence)),
        );
        stage_append_data_file(kv, &mut batch, catalog, &file).unwrap();
        kv.commit(batch).unwrap();
    }

    fn stage_delete_file_snapshot(
        kv: &mut FakeOrderedCatalogKv,
        catalog: CatalogId,
        order_number: u128,
        sequence: u64,
        delete_file_id: DeleteFileId,
        table_id: TableId,
    ) {
        let order = CatalogOrderId::uuid_v7(order_number);
        let mut batch = KvBatch::new();
        stage_snapshot(
            &mut batch,
            catalog,
            &SnapshotRow::new(order, crate::RawSnapshotSequence(sequence)),
        );
        batch.put(
            table_delete_file_change_key(catalog, table_id, order, delete_file_id),
            Vec::new(),
        );
        batch.put(
            order_delete_file_change_key(catalog, order, table_id, delete_file_id),
            Vec::new(),
        );
        kv.commit(batch).unwrap();
    }

    struct TableRenameSnapshot<'a> {
        previous_order_number: u128,
        next_order_number: u128,
        table_id: TableId,
        previous_name: &'a str,
        next_name: &'a str,
        sequence: u64,
    }

    fn stage_table_rename_snapshot(
        kv: &mut FakeOrderedCatalogKv,
        catalog: CatalogId,
        rename: TableRenameSnapshot<'_>,
    ) {
        let previous_order = CatalogOrderId::uuid_v7(rename.previous_order_number);
        let next_order = CatalogOrderId::uuid_v7(rename.next_order_number);
        let mut previous =
            table_with_columns(rename.table_id, rename.previous_name, previous_order);
        previous.validity = ValidityWindow::new(previous_order, Some(next_order));
        let mut next = table_with_columns(rename.table_id, rename.next_name, next_order);
        next.validity = ValidityWindow::new(next_order, None);
        let mut batch = KvBatch::new();
        stage_snapshot(
            &mut batch,
            catalog,
            &SnapshotRow::new(next_order, crate::RawSnapshotSequence(rename.sequence)),
        );
        batch.put(
            table_object_key(catalog, rename.table_id, previous_order),
            previous.encode(),
        );
        batch.put(
            table_object_key(catalog, rename.table_id, next_order),
            next.encode(),
        );
        kv.commit(batch).unwrap();
    }

    fn decode_test_text(payload: impl AsRef<[u8]>) -> Result<String, std::str::Utf8Error> {
        std::str::from_utf8(payload.as_ref()).map(str::to_owned)
    }
}
