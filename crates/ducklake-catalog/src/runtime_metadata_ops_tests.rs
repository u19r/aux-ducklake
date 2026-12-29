#[cfg(test)]
mod tests {
    use std::{cell::Cell, collections::BTreeSet};

    use super::super::{
        GlobalColumnStats, InlineStatsMerge, begin_snapshot_for_schema_version,
        initialization_metadata_settings, json_number_or_null, payload_u64_values,
        stats_snapshot_for_request,
    };
    use crate::{
        CatalogId, CatalogOrderId, ColumnId, ColumnTypeChange, DataFileId, DataFileRow,
        ExactBounds, FakeOrderedCatalogKv, FileColumnStatsRow, InlinedTableRow, KvBatch,
        MutableCatalogKv, RangeDirection, RangeItem, SnapshotRow, TableColumnRow, TableId,
        TableRow, TableVersionReplacement, commit_append_data_files,
        commit_change_table_column_types, commit_create_table_row, expire_snapshots,
        file_stats::list_file_column_stats_for_data_file_ids, initialize_catalog_if_absent,
        latest_snapshot, load_table_at, public_snapshot_sequence_for_order,
        register_file_column_stats, store::stage_snapshot,
        typed_scalar::normalize_catalog_scalar_type,
    };

    #[cfg(feature = "foundationdb")]
    #[test]
    fn given_contiguous_and_sparse_statistics_when_aggregating_then_reads_stay_within_requested_keys()
     {
        use crate::runtime_metadata_ops::file_stats_aggregate::fetch_aggregate_source_rows;
        let catalog = CatalogId(987_064);
        let files = [DataFileId(1), DataFileId(2), DataFileId(3)];
        let mut inner = FakeOrderedCatalogKv::new();
        let mut batch = KvBatch::new();
        for file in &files[..2] {
            for column in [0, 1, 2, 3, 4, 100_000] {
                if *file == DataFileId(2) && column == 2 {
                    continue;
                }
                let row = FileColumnStatsRow::new(
                    *file,
                    TableId(7),
                    ColumnId(column),
                    0,
                    Some("2".into()),
                    Some("10".into()),
                );
                crate::file_stats::stage_file_column_stats(&mut batch, catalog, &row);
            }
        }
        inner.commit(batch).unwrap();
        let kv = BatchGetCountingKv::new(inner);
        let contiguous = BTreeSet::from([ColumnId(1), ColumnId(2), ColumnId(3)]);
        let rows = fetch_aggregate_source_rows(&kv, catalog, &files, &contiguous).unwrap();
        assert_eq!(rows.len(), 5);
        assert!(rows.iter().all(|row| contiguous.contains(&row.column_id)));
        assert_eq!(kv.batch_get_key_count(), 0);
        assert_eq!(kv.range_read_count.get(), 3);
        assert_eq!(kv.range_row_count.get(), 5);
        let sparse = BTreeSet::from([ColumnId(1), ColumnId(3)]);
        let rows = fetch_aggregate_source_rows(&kv, catalog, &files, &sparse).unwrap();
        assert_eq!(rows.len(), 4);
        assert_eq!(kv.batch_get_key_count(), 6);
        assert_eq!(kv.range_read_count.get(), 3);
        assert_eq!(kv.range_row_count.get(), 5);
        let rows =
            fetch_aggregate_source_rows(&kv, catalog, &files, &BTreeSet::from([ColumnId(1)]))
                .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(kv.batch_get_key_count(), 9);
        let mut inner = kv.inner;
        for (file, column) in [(2, 2), (1, 100_000), (1, 3)] {
            let mut batch = KvBatch::new();
            let wrong = FileColumnStatsRow::new(
                DataFileId(file),
                TableId(7),
                ColumnId(column),
                0,
                None,
                None,
            );
            batch.put(
                crate::keys::file_column_stats_key(catalog, DataFileId(1), ColumnId(2)),
                wrong.encode(),
            );
            inner.commit(batch).unwrap();
            assert!(fetch_aggregate_source_rows(&inner, catalog, &files, &contiguous).is_err());
        }
    }

    #[cfg(feature = "foundationdb")]
    #[test]
    fn given_scoped_stats_inputs_when_table_is_missing_or_misidentified_then_results_preserve_identity()
     {
        use crate::runtime_metadata_ops::file_stats_aggregate::StatsTableInputs;
        let catalog = CatalogId(987_062);
        let id = TableId(7);
        let table = TableRow::new(id, "stats", CatalogOrderId::uuid_v7(1));
        let mut kv = FakeOrderedCatalogKv::new();
        let mut batch = KvBatch::new();
        crate::table_store::stage_current_table_row(&mut batch, catalog, &table);
        batch.put(
            crate::keys::table_next_row_id_key(catalog, id),
            42_u64.to_be_bytes().to_vec(),
        );
        kv.commit(batch).unwrap();
        let ids = std::collections::BTreeSet::from([id, TableId(8)]);
        let inputs =
            StatsTableInputs::fetch(&kv, catalog, table.validity.begin_order, &ids).unwrap();
        assert_eq!(inputs.tables, vec![table.clone()]);
        assert_eq!(inputs.stamps[&id].allocated_next_row_id, 42);
        let mut wrong_table = table;
        wrong_table.table_id = TableId(9);
        let mut batch = KvBatch::new();
        batch.put(
            crate::keys::current_table_row_key(catalog, id),
            wrong_table.encode(),
        );
        kv.commit(batch).unwrap();
        assert!(matches!(
            StatsTableInputs::fetch(&kv, catalog, wrong_table.validity.begin_order, &ids),
            Err(crate::CatalogError::Decode(_))
        ));
    }

    #[cfg(feature = "foundationdb")]
    #[test]
    fn given_versioned_file_stats_when_sources_change_then_aggregate_tracks_version_membership_and_type()
     {
        use crate::runtime_metadata_ops::file_stats_aggregate::{
            FileStatsAggregateInput, fetch_file_stats_aggregate, fetch_file_stats_read_stamps,
        };
        let catalog = CatalogId(987_061);
        let mut kv = FakeOrderedCatalogKv::new();
        let mut table = TableRow::new(TableId(7), "aggregate", CatalogOrderId::uuid_v7(1));
        table.columns.push(TableColumnRow::new(
            ColumnId(1),
            "value",
            "INTEGER",
            false,
            None,
        ));
        let files = [
            GlobalStatsFileRow {
                data_file_id: DataFileId(1),
                record_count: 2,
                file_size_bytes: 10,
                row_id_start: Some(0),
                has_deletions: false,
                written_at: CatalogOrderId::uuid_v7(1),
            },
            GlobalStatsFileRow {
                data_file_id: DataFileId(2),
                record_count: 2,
                file_size_bytes: 10,
                row_id_start: Some(2),
                has_deletions: false,
                written_at: CatalogOrderId::uuid_v7(1),
            },
        ];
        let render = |kv: &FakeOrderedCatalogKv, table: &TableRow, files: &[GlobalStatsFileRow]| {
            let stamp = fetch_file_stats_read_stamps(kv, catalog, std::slice::from_ref(table))
                .unwrap()
                .remove(&table.table_id)
                .unwrap();
            let stats = fetch_file_stats_aggregate(
                kv,
                catalog,
                FileStatsAggregateInput {
                    table,
                    files,
                    stamp,
                },
            )
            .unwrap();
            let mut out = String::new();
            stats.append_to(&mut out).unwrap();
            out
        };
        let mut batch = KvBatch::new();
        for (file, min, max) in [(1, "2", "10"), (2, "-3", "9")] {
            let row = FileColumnStatsRow::new(
                DataFileId(file),
                table.table_id,
                ColumnId(1),
                0,
                Some(min.to_owned()),
                Some(max.to_owned()),
            )
            .with_value_count(Some(2));
            crate::file_stats::stage_file_column_stats(&mut batch, catalog, &row);
        }
        batch.put(
            crate::keys::table_file_stats_version_key(catalog, table.table_id),
            vec![1],
        );
        kv.commit(batch).unwrap();
        let first = render(&kv, &table, &files);
        assert_eq!(
            first,
            "global_table_stats\t7\t4\t4\t20\tfalse\nglobal_table_column_stats\t7\t1\ttrue\tfalse\tfalse\tfalse\ttrue\t-3\ttrue\t10\tfalse\t\tfalse\tfalse\n"
        );
        assert_eq!(render(&kv, &table, &files), first);
        let mut allocation = KvBatch::new();
        crate::conflict_watermarks::stage_table_next_row_id(
            &kv,
            &mut allocation,
            catalog,
            table.table_id,
            100,
        )
        .unwrap();
        kv.commit(allocation).unwrap();
        table.name = "renamed-with-same-stats".to_owned();
        let allocated = render(&kv, &table, &files);
        assert_eq!(allocated, first.replace("\t4\t4\t20", "\t4\t100\t20"));
        let mut unknown_files = files;
        unknown_files[0].row_id_start = None;
        let unknown = render(&kv, &table, &unknown_files);
        // A compaction output stores row ids that its sources already used.
        assert!(unknown.starts_with("global_table_stats\t7\t4\t100\t20\tfalse\n"));
        let mut allocation = KvBatch::new();
        crate::conflict_watermarks::stage_table_next_row_id(
            &kv,
            &mut allocation,
            catalog,
            table.table_id,
            u64::MAX,
        )
        .unwrap();
        kv.commit(allocation).unwrap();
        assert!(render(&kv, &table, &unknown_files).starts_with(&format!(
            "global_table_stats\t7\t4\t{}\t20\tfalse\n",
            u64::MAX
        )));

        table.columns[0].column_type = "VARCHAR".to_owned();
        assert!(
            render(&kv, &table, &files).contains(
                "global_table_column_stats\t7\t1\ttrue\tfalse\tfalse\tfalse\tfalse\t\tfalse\t\tfalse\t\tfalse\tfalse\n"
            )
        );
        table.columns[0].column_type = "INTEGER".to_owned();
        assert!(render(&kv, &table, &files[..1]).contains("\ttrue\t2\ttrue\t10\tfalse"));
        let mut batch = KvBatch::new();
        let replacement = FileColumnStatsRow::new(
            DataFileId(2),
            table.table_id,
            ColumnId(1),
            0,
            Some("20".to_owned()),
            Some("30".to_owned()),
        )
        .with_value_count(Some(2));
        crate::file_stats::stage_file_column_stats(&mut batch, catalog, &replacement);
        batch.put(
            crate::keys::table_file_stats_version_key(catalog, table.table_id),
            vec![2],
        );
        kv.commit(batch).unwrap();
        assert!(render(&kv, &table, &files).contains("\ttrue\t2\ttrue\t30\tfalse"));
    }

    #[test]
    fn given_committed_schema_index_when_fetching_descriptor_then_the_mapping_can_be_reused() {
        let catalog = CatalogId(45);
        let mut kv = FakeOrderedCatalogKv::default();
        let mut batch = KvBatch::new();
        batch.put(
            crate::keys::schema_version_begin_snapshot_key(catalog, 3),
            7_u64.to_be_bytes().to_vec(),
        );
        kv.commit(batch).unwrap();

        let output =
            super::super::render_schema_begin_descriptor(&kv, catalog, TableId(10), 3).unwrap();

        assert_eq!(
            String::from_utf8(output).unwrap(),
            "begin_snapshot_id=7\nstable_schema_begin=true\n"
        );
    }

    #[test]
    fn given_file_statistics_columns_when_parsing_then_identifiers_are_validated() {
        use super::super::file_statistics_request::requested_file_statistics;
        let (files, columns) = requested_file_statistics(
            b"data_file_id\t2\ncolumn_id\t1\ncolumn_id\t1\ncolumn_id\t9\n",
        )
        .unwrap();
        assert_eq!(files, vec![DataFileId(2)]);
        assert_eq!(columns, BTreeSet::from([ColumnId(1), ColumnId(9)]));
        for invalid in [
            "column_id\tnope\n",
            "column_id\t1\textra\n",
            "unknown\t1\n",
            "data_file_id\n",
        ] {
            assert!(
                requested_file_statistics(invalid.as_bytes()).is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn given_decimal_global_bounds_when_comparing_then_order_is_numeric() {
        let mut stats = GlobalColumnStats::with_type(normalize_catalog_scalar_type("DECIMAL"));
        stats.merge_inline(InlineStatsMerge {
            has_contains_null: true,
            contains_null: false,
            has_non_null_values: true,
            min_value: Some("9.9".into()),
            max_value: Some("9.9".into()),
            contains_nan: false,
        });
        stats.merge_inline(InlineStatsMerge {
            has_contains_null: true,
            contains_null: false,
            has_non_null_values: true,
            min_value: Some("10.0".into()),
            max_value: Some("10.0".into()),
            contains_nan: false,
        });

        assert_eq!(stats.min_value, "9.9");
        assert_eq!(stats.max_value, "10.0");
    }

    #[test]
    fn given_malformed_or_nonfinite_global_bounds_when_merged_then_both_extrema_clear() {
        for (declaration, invalid) in [("DECIMAL", "not-a-number"), ("DOUBLE", "NaN")] {
            let mut stats =
                GlobalColumnStats::with_type(normalize_catalog_scalar_type(declaration));
            stats.merge_inline(InlineStatsMerge {
                has_contains_null: true,
                contains_null: false,
                has_non_null_values: true,
                min_value: Some("1".into()),
                max_value: Some("2".into()),
                contains_nan: false,
            });
            stats.merge_inline(InlineStatsMerge {
                has_contains_null: true,
                contains_null: false,
                has_non_null_values: true,
                min_value: Some(invalid.into()),
                max_value: Some("2".into()),
                contains_nan: false,
            });

            assert!(!stats.has_min, "{declaration}");
            assert!(!stats.has_max, "{declaration}");
            assert!(stats.min_value.is_empty(), "{declaration}");
            assert!(stats.max_value.is_empty(), "{declaration}");
        }
    }

    #[test]
    fn given_inverted_inline_global_bounds_when_merged_then_both_extrema_clear() {
        let mut stats = GlobalColumnStats::with_type(normalize_catalog_scalar_type("DECIMAL"));
        stats.merge_inline(InlineStatsMerge {
            has_contains_null: true,
            contains_null: false,
            has_non_null_values: true,
            min_value: Some("10.0".into()),
            max_value: Some("9.9".into()),
            contains_nan: false,
        });

        assert!(!stats.has_min);
        assert!(!stats.has_max);
        assert!(stats.min_value.is_empty());
        assert!(stats.max_value.is_empty());
    }

    #[test]
    #[cfg(feature = "foundationdb")]
    fn given_inline_and_file_decimal_stats_when_merged_then_global_extrema_are_exact() {
        let table = TableRow::with_catalog_metadata(
            TableId(8),
            crate::SchemaId(0),
            "decimal-uuid",
            "decimal",
            "main/decimal",
            vec![TableColumnRow::new(
                ColumnId(1),
                "value",
                "DECIMAL(38, 17)",
                false,
                None,
            )],
            CatalogOrderId::uuid_v7(0),
        );
        let mut stats = GlobalTableStats::new(&table, 0);
        stats.accumulate_file(&GlobalStatsFileRow {
            data_file_id: DataFileId(1),
            record_count: 1,
            file_size_bytes: 10,
            row_id_start: Some(0),
            has_deletions: false,
            written_at: CatalogOrderId::uuid_v7(1),
        });
        stats.accumulate_file_column_stats(
            &FileColumnStatsRow::new(
                DataFileId(1),
                TableId(8),
                ColumnId(1),
                0,
                Some("10.0".to_owned()),
                Some("10.0".to_owned()),
            )
            .with_value_count(Some(1)),
        );
        stats
            .accumulate_inline_payload(
                b"inline_aggregate_stats\t1\ninline_aggregate_next_row_id\t1\ninline_aggregate_column_stats\t1\t1\ttrue\t9.9\ttrue\t9.9\tfalse\n",
            )
            .unwrap();

        let mut output = String::new();
        stats.append_to(&mut output).unwrap();

        assert!(
            output.contains(
                "global_table_column_stats\t8\t1\ttrue\tfalse\tfalse\tfalse\ttrue\t9.9\ttrue\t10.0"
            ),
            "{output}"
        );
    }

    #[test]
    #[cfg(feature = "foundationdb")]
    fn given_old_inline_layout_when_new_column_default_is_missing_then_global_bounds_include_the_default()
     {
        let mut table = TableRow::new(TableId(8), "defaults", CatalogOrderId::uuid_v7(1));
        let mut column = TableColumnRow::new(ColumnId(2), "added", "BIGINT", true, None);
        column.initial_default = Some("9".to_owned());
        column.created_with_table = false;
        table.columns.push(column);
        let mut stats = GlobalTableStats::new(&table, 0);
        stats
            .accumulate_inline_payload(b"inline_aggregate_stats\t2\n")
            .unwrap();
        stats.accumulate_inline_payload(b"inline_aggregate_stats\t1\ninline_aggregate_column_stats\t2\t1\ttrue\t10\ttrue\t10\tfalse\n").unwrap();
        let mut output = String::new();
        stats.append_to(&mut output).unwrap();
        assert!(
            output.contains(
                "global_table_column_stats\t8\t2\ttrue\tfalse\ttrue\tfalse\ttrue\t9\ttrue\t10"
            ),
            "{output}"
        );
    }

    #[test]
    #[cfg(feature = "foundationdb")]
    fn given_missing_inline_column_when_default_cannot_be_proven_then_bounds_stay_unknown() {
        for (column_type, is_original, parent) in [
            ("BOOLEAN", false, None),
            ("BIGINT", true, None),
            ("BIGINT", false, Some(ColumnId(1))),
        ] {
            let mut table = TableRow::new(TableId(8), "defaults", CatalogOrderId::uuid_v7(1));
            let mut column = TableColumnRow::new(ColumnId(2), "added", column_type, true, parent);
            column.created_with_table = is_original;
            column.initial_default = Some("9".to_owned());
            table.columns.push(column);
            let mut stats = GlobalTableStats::new(&table, 0);
            stats
                .accumulate_inline_payload(b"inline_aggregate_stats\t2\n")
                .unwrap();
            let mut output = String::new();
            stats.append_to(&mut output).unwrap();
            assert!(
                output.contains("global_table_column_stats\t8\t2\ttrue\t"),
                "{output}"
            );
            assert!(!output.contains("\ttrue\t9\t"), "{output}");
        }
    }

    #[test]
    #[cfg(feature = "foundationdb")]
    fn given_missing_file_column_with_nonnull_default_when_stats_merge_then_bounds_are_unknown() {
        let mut table = TableRow::new(TableId(8), "defaults", CatalogOrderId::uuid_v7(1));
        let mut column = TableColumnRow::new(ColumnId(2), "added", "BIGINT", true, None);
        column.created_with_table = false;
        column.initial_default = Some("9".to_owned());
        table.columns.push(column);
        let mut stats = GlobalTableStats::new(&table, 0);
        stats.accumulate_file(&GlobalStatsFileRow {
            data_file_id: DataFileId(1),
            record_count: 2,
            file_size_bytes: 100,
            row_id_start: Some(0),
            has_deletions: false,
            written_at: CatalogOrderId::uuid_v7(1),
        });
        stats.accumulate_inline_payload(b"inline_aggregate_stats\t1\ninline_aggregate_column_stats\t2\t1\ttrue\t10\ttrue\t10\tfalse\n").unwrap();
        let mut output = String::new();
        stats.append_to(&mut output).unwrap();
        assert!(
            output.contains(
                "global_table_column_stats\t8\t2\ttrue\ttrue\tfalse\tfalse\tfalse\t\tfalse\t"
            ),
            "{output}"
        );
    }

    #[cfg(feature = "foundationdb")]
    use super::super::{GlobalStatsFileRow, GlobalTableStats, can_recompute_exact_inline_stats};

    #[test]
    #[cfg(feature = "foundationdb")]
    fn given_rewrite_snapshot_when_selecting_exact_inline_stats_then_requires_delete_free_files() {
        let delete_free = vec![GlobalStatsFileRow {
            data_file_id: DataFileId(1),
            record_count: 10,
            file_size_bytes: 100,
            row_id_start: Some(0),
            has_deletions: false,
            written_at: CatalogOrderId::uuid_v7(1),
        }];
        let with_delete = vec![GlobalStatsFileRow {
            has_deletions: true,
            ..delete_free[0]
        }];

        assert!(can_recompute_exact_inline_stats(true, &delete_free));
        assert!(!can_recompute_exact_inline_stats(false, &delete_free));
        assert!(!can_recompute_exact_inline_stats(true, &with_delete));
    }

    #[test]
    #[cfg(feature = "foundationdb")]
    fn given_compaction_removes_high_row_ids_when_rendering_stats_then_allocator_does_not_regress()
    {
        let table = TableRow::new(TableId(1), "events", CatalogOrderId::uuid_v7(1));
        let mut stats = GlobalTableStats::new(&table, 21);
        stats.accumulate_file(&GlobalStatsFileRow {
            data_file_id: DataFileId(1),
            record_count: 15,
            file_size_bytes: 1_024,
            row_id_start: Some(2),
            has_deletions: false,
            written_at: CatalogOrderId::uuid_v7(1),
        });
        let mut output = String::new();

        stats.append_to(&mut output).unwrap();

        assert_eq!(output, "global_table_stats\t1\t15\t21\t1024\tfalse\n");
    }

    #[test]
    fn given_inline_schema_version_when_lookup_begin_snapshot_then_returns_raw_ducklake_snapshot_id()
     {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        let created = commit_create_table_row(
            &mut kv,
            catalog,
            TableRow::new(table_id, "orders", CatalogOrderId::uuid_v7(0)),
        )
        .unwrap();

        let latest = latest_snapshot(&kv, catalog).unwrap().unwrap();
        let mut registered = created.clone();
        registered
            .inlined_data_tables
            .push(InlinedTableRow::new("ducklake_inlined_data_10_99", 99));
        kv.commit_table_replacements(
            catalog,
            latest.sequence,
            vec![TableVersionReplacement::new(table_id, created, registered)],
        )
        .unwrap();

        let inline_snapshot = latest_snapshot(&kv, catalog).unwrap().unwrap();
        let expected = crate::DuckLakeSnapshotId(inline_snapshot.sequence.0);

        assert_eq!(
            begin_snapshot_for_schema_version(&kv, catalog, table_id, 99).unwrap(),
            expected
        );

        let descriptor = String::from_utf8(
            super::super::render_schema_begin_descriptor(&kv, catalog, table_id, 99).unwrap(),
        )
        .unwrap();
        assert!(
            descriptor.contains("stable_schema_begin=false"),
            "{descriptor}"
        );
        assert_ne!(expected.0, 99);
    }

    #[test]
    fn given_non_null_inline_values_without_bounds_when_merging_global_stats_then_file_min_max_are_cleared_but_extra_stats_survive()
     {
        let mut stats = GlobalColumnStats {
            has_min: true,
            min_value: "POINT(0 0)".to_owned(),
            has_max: true,
            max_value: "POINT(0 0)".to_owned(),
            has_extra_stats: true,
            extra_stats: "{\"extent\":{\"x_min\":0}}".to_owned(),
            ..GlobalColumnStats::default()
        };

        stats.merge_inline(InlineStatsMerge {
            has_contains_null: true,
            contains_null: false,
            has_non_null_values: true,
            min_value: None,
            max_value: None,
            contains_nan: false,
        });

        assert!(!stats.has_min);
        assert!(stats.min_value.is_empty());
        assert!(!stats.has_max);
        assert!(stats.max_value.is_empty());
        assert!(stats.has_extra_stats);
        assert_eq!(stats.extra_stats, "{\"extent\":{\"x_min\":0}}");
    }

    #[test]
    fn given_inexact_file_bounds_when_merging_wider_and_equal_inlined_values_then_only_the_wider_bound_is_exact()
     {
        let mut stats = GlobalColumnStats {
            scalar_type: normalize_catalog_scalar_type("varchar"),
            has_min: true,
            min_value: "b".to_owned(),
            has_max: true,
            max_value: "x".to_owned(),
            exact_bounds: ExactBounds {
                min: false,
                max: false,
            },
            ..GlobalColumnStats::default()
        };

        stats.merge_inline(InlineStatsMerge {
            has_contains_null: true,
            contains_null: false,
            has_non_null_values: true,
            min_value: Some("a".into()),
            max_value: Some("x".into()),
            contains_nan: false,
        });

        assert!(stats.exact_bounds.min);
        assert!(!stats.exact_bounds.max);
    }

    #[test]
    fn given_inline_column_without_values_when_merging_global_stats_then_file_min_max_are_kept() {
        for contains_null in [true, false] {
            let mut stats = GlobalColumnStats {
                has_contains_null: true,
                has_min: true,
                min_value: "1".to_owned(),
                has_max: true,
                max_value: "9".to_owned(),
                ..GlobalColumnStats::default()
            };

            stats.merge_inline(InlineStatsMerge {
                has_contains_null: true,
                contains_null,
                has_non_null_values: false,
                min_value: None,
                max_value: None,
                contains_nan: false,
            });

            assert_eq!(stats.contains_null, contains_null);
            assert!(!stats.invalid_extrema);
            assert_eq!((stats.has_min, stats.min_value.as_str()), (true, "1"));
            assert_eq!((stats.has_max, stats.max_value.as_str()), (true, "9"));
        }
    }

    #[test]
    fn given_integral_geometry_bound_when_rendering_json_then_number_remains_real() {
        assert_eq!(json_number_or_null(Some(-2.0)), "-2.0");
    }

    #[test]
    fn given_repeated_u64_fields_when_parsing_then_all_values_are_retained() {
        assert_eq!(
            payload_u64_values(b"table_id=7\ntable_id=11\ntable_id=13\n", "table_id").unwrap(),
            vec![7, 11, 13]
        );
    }

    #[test]
    fn given_future_stats_snapshot_when_resolving_then_latest_committed_snapshot_is_used() {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        create_orders_table(&mut kv, catalog, table_id);
        let latest = latest_snapshot(&kv, catalog).unwrap().unwrap();

        let resolved =
            stats_snapshot_for_request(&kv, catalog, latest.sequence.0.saturating_add(1)).unwrap();

        assert_eq!(resolved.order, latest.order);
        assert_eq!(resolved.sequence, latest.sequence);
    }

    #[test]
    fn given_older_stats_snapshot_when_resolving_then_it_is_used() {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        create_orders_table(&mut kv, catalog, table_id);
        let first = latest_snapshot(&kv, catalog).unwrap().unwrap();
        commit_append_data_files(
            &mut kv,
            catalog,
            vec![DataFileRow::new(
                DataFileId(1),
                table_id,
                "main/orders/one.parquet",
                1,
                128,
                CatalogOrderId::uuid_v7(1),
            )],
        )
        .unwrap();

        let resolved = stats_snapshot_for_request(&kv, catalog, first.sequence.0).unwrap();

        assert_eq!(resolved.order, first.order);
        assert_eq!(resolved.sequence, first.sequence);
    }

    #[test]
    fn given_lower_missing_stats_snapshot_when_resolving_then_latest_committed_snapshot_is_used() {
        let catalog = CatalogId(1);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        let mut batch = KvBatch::new();
        stage_snapshot(
            &mut batch,
            catalog,
            &SnapshotRow::new(CatalogOrderId::uuid_v7(10), crate::RawSnapshotSequence(10)),
        );
        kv.commit(batch).unwrap();
        let latest = latest_snapshot(&kv, catalog).unwrap().unwrap();

        let resolved = stats_snapshot_for_request(&kv, catalog, 5).unwrap();

        assert_eq!(resolved.order, latest.order);
        assert_eq!(resolved.sequence, latest.sequence);
    }

    #[test]
    fn given_encrypted_initialization_when_parsed_then_required_global_settings_are_preserved() {
        let rows = initialization_metadata_settings(
            b"version=1.0\ncreated_by=DuckDB test\ndata_path=/lake/data/\nencrypted=true\n",
        )
        .unwrap();

        assert_eq!(
            rows,
            vec![
                crate::MetadataSettingRow::global("version", "1.0"),
                crate::MetadataSettingRow::global("created_by", "DuckDB test"),
                crate::MetadataSettingRow::global("data_path", "/lake/data/"),
                crate::MetadataSettingRow::global("encrypted", "true"),
            ]
        );
    }

    #[test]
    fn given_table_schema_version_when_lookup_begin_snapshot_then_returns_schema_change_snapshot() {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        commit_create_table_row(
            &mut kv,
            catalog,
            TableRow::with_catalog_metadata(
                table_id,
                crate::SchemaId(0),
                "orders-uuid",
                "orders",
                "main/orders/",
                vec![TableColumnRow::new(
                    ColumnId(1),
                    "order_id",
                    "INTEGER",
                    false,
                    None,
                )],
                CatalogOrderId::uuid_v7(0),
            ),
        )
        .unwrap();
        commit_change_table_column_types(
            &mut kv,
            catalog,
            &[ColumnTypeChange::new(
                table_id,
                TableColumnRow::new(ColumnId(1), "order_id", "BIGINT", false, None),
            )],
        )
        .unwrap();

        let changed = latest_snapshot(&kv, catalog).unwrap().unwrap();
        let expected = public_snapshot_sequence_for_order(&kv, catalog, changed.order)
            .unwrap()
            .unwrap();

        assert_eq!(
            begin_snapshot_for_schema_version(&kv, catalog, table_id, 2).unwrap(),
            expected
        );
    }

    #[test]
    fn given_maintained_schema_begin_when_lookup_repeats_then_snapshot_history_is_not_scanned() {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        commit_create_table_row(
            &mut kv,
            catalog,
            TableRow::with_catalog_metadata(
                table_id,
                crate::SchemaId(0),
                "orders-uuid",
                "orders",
                "main/orders/",
                vec![TableColumnRow::new(
                    ColumnId(1),
                    "order_id",
                    "INTEGER",
                    false,
                    None,
                )],
                CatalogOrderId::uuid_v7(0),
            ),
        )
        .unwrap();
        let expected = latest_snapshot(&kv, catalog).unwrap().unwrap().sequence.0;
        let kv = HistoryScanRecordingKv::new(kv, catalog);

        for _ in 0..3 {
            assert_eq!(
                begin_snapshot_for_schema_version(&kv, catalog, table_id, 1)
                    .unwrap()
                    .0,
                expected
            );
        }

        assert_eq!(kv.history_scans(), 0);
    }

    #[test]
    fn given_schema_begin_snapshot_expired_when_lookup_begin_snapshot_then_returns_raw_schema_boundary()
     {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        commit_create_table_row(
            &mut kv,
            catalog,
            TableRow::with_catalog_metadata(
                table_id,
                crate::SchemaId(0),
                "orders-uuid",
                "orders",
                "main/orders/",
                vec![TableColumnRow::new(
                    ColumnId(1),
                    "order_id",
                    "INTEGER",
                    false,
                    None,
                )],
                CatalogOrderId::uuid_v7(0),
            ),
        )
        .unwrap();
        let create_snapshot = latest_snapshot(&kv, catalog).unwrap().unwrap();
        commit_append_data_files(
            &mut kv,
            catalog,
            vec![DataFileRow::new(
                DataFileId(1),
                table_id,
                "main/orders/one.parquet",
                1,
                128,
                CatalogOrderId::uuid_v7(0),
            )],
        )
        .unwrap();
        let first_data_snapshot = latest_snapshot(&kv, catalog).unwrap().unwrap();
        commit_append_data_files(
            &mut kv,
            catalog,
            vec![DataFileRow::new(
                DataFileId(2),
                table_id,
                "main/orders/two.parquet",
                1,
                128,
                CatalogOrderId::uuid_v7(0),
            )],
        )
        .unwrap();
        latest_snapshot(&kv, catalog).unwrap().unwrap();
        expire_snapshots(
            &mut kv,
            catalog,
            &[create_snapshot.sequence, first_data_snapshot.sequence],
        )
        .unwrap();

        assert_eq!(
            begin_snapshot_for_schema_version(&kv, catalog, table_id, 1).unwrap(),
            crate::DuckLakeSnapshotId(create_snapshot.sequence.0)
        );
    }

    #[test]
    #[ignore = "internal policy test: expired public snapshots are not retained only to resolve \
                inline schema markers"]
    fn given_inline_marker_matches_public_schema_version_when_lookup_begin_snapshot_then_schema_version_wins()
     {
        let catalog = CatalogId(1);
        let table_id = TableId(10);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        commit_create_table_row(
            &mut kv,
            catalog,
            TableRow::with_catalog_metadata(
                table_id,
                crate::SchemaId(0),
                "orders-uuid",
                "orders",
                "main/orders/",
                vec![TableColumnRow::new(
                    ColumnId(1),
                    "order_id",
                    "INTEGER",
                    false,
                    None,
                )],
                CatalogOrderId::uuid_v7(0),
            ),
        )
        .unwrap();
        commit_change_table_column_types(
            &mut kv,
            catalog,
            &[ColumnTypeChange::new(
                table_id,
                TableColumnRow::new(ColumnId(1), "order_id", "BIGINT", false, None),
            )],
        )
        .unwrap();
        let schema_change = latest_snapshot(&kv, catalog).unwrap().unwrap();
        let expected = public_snapshot_sequence_for_order(&kv, catalog, schema_change.order)
            .unwrap()
            .unwrap();

        let mut table = load_table_at(&kv, catalog, table_id, schema_change.order)
            .unwrap()
            .unwrap();
        let previous = table.clone();
        table
            .inlined_data_tables
            .push(InlinedTableRow::new("ducklake_inlined_data_10_2", 2));
        kv.commit_table_replacements(
            catalog,
            schema_change.sequence,
            vec![TableVersionReplacement::new(table_id, previous, table)],
        )
        .unwrap();
        expire_snapshots(&mut kv, catalog, &[schema_change.sequence]).unwrap();

        assert_eq!(
            begin_snapshot_for_schema_version(&kv, catalog, table_id, 2).unwrap(),
            expected
        );
    }

    #[test]
    fn given_changed_data_file_ids_when_listing_bounded_file_column_stats_then_only_requested_file_stats_are_returned()
     {
        let catalog = CatalogId(1);
        let table_id = TableId(1);
        let mut kv = FakeOrderedCatalogKv::new();
        initialize_catalog_if_absent(&mut kv, catalog).unwrap();
        commit_append_data_files(
            &mut kv,
            catalog,
            vec![
                data_file(DataFileId(1), table_id, 0),
                data_file(DataFileId(2), table_id, 1),
            ],
        )
        .unwrap();
        for data_file_id in [DataFileId(1), DataFileId(2)] {
            register_file_column_stats(
                &mut kv,
                catalog,
                FileColumnStatsRow::new(
                    data_file_id,
                    table_id,
                    ColumnId(1),
                    0,
                    Some(data_file_id.0.to_string()),
                    Some(data_file_id.0.to_string()),
                ),
            )
            .unwrap();
        }

        let rows =
            list_file_column_stats_for_data_file_ids(&kv, catalog, &[DataFileId(2)]).unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].data_file_id, DataFileId(2));
        register_file_column_stats(
            &mut kv,
            catalog,
            FileColumnStatsRow::new(DataFileId(2), table_id, ColumnId(2), 4, None, None),
        )
        .unwrap();
        let selected = crate::file_stats::list_file_column_stats_for_data_file_columns(
            &kv,
            catalog,
            &[DataFileId(2), DataFileId(2)],
            &BTreeSet::from([ColumnId(1), ColumnId(99)]),
        )
        .unwrap();
        assert_eq!(selected, rows);
        let unknown = crate::file_stats::list_file_column_stats_for_data_file_columns(
            &kv,
            catalog,
            &[DataFileId(2)],
            &BTreeSet::from([ColumnId(2)]),
        )
        .unwrap();
        assert_eq!(unknown.len(), 1);
        assert_eq!(unknown[0].null_count, 4);
        assert_eq!(unknown[0].min_value, None);
        assert_eq!(unknown[0].max_value, None);
    }

    fn data_file(data_file_id: DataFileId, table_id: TableId, row_id_start: u64) -> DataFileRow {
        DataFileRow::new(
            data_file_id,
            table_id,
            format!("file-{}.parquet", data_file_id.0),
            1,
            128,
            CatalogOrderId::uuid_v7(1),
        )
        .with_row_id_start(row_id_start)
    }

    fn create_orders_table(kv: &mut FakeOrderedCatalogKv, catalog: CatalogId, table_id: TableId) {
        commit_create_table_row(
            kv,
            catalog,
            TableRow::with_catalog_metadata(
                table_id,
                crate::SchemaId(0),
                "orders-uuid",
                "orders",
                "main/orders/",
                vec![TableColumnRow::new(
                    ColumnId(1),
                    "order_id",
                    "INTEGER",
                    false,
                    None,
                )],
                CatalogOrderId::uuid_v7(0),
            ),
        )
        .unwrap();
    }

    struct BatchGetCountingKv {
        inner: FakeOrderedCatalogKv,
        batch_get_key_count: Cell<usize>,
        range_read_count: Cell<usize>,
        range_row_count: Cell<usize>,
    }

    impl BatchGetCountingKv {
        fn new(inner: FakeOrderedCatalogKv) -> Self {
            Self {
                inner,
                batch_get_key_count: Cell::new(0),
                range_read_count: Cell::new(0),
                range_row_count: Cell::new(0),
            }
        }

        fn batch_get_key_count(&self) -> usize {
            self.batch_get_key_count.get()
        }
    }

    impl crate::OrderedCatalogKv for BatchGetCountingKv {
        fn get(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
            crate::OrderedCatalogKv::get(&self.inner, key)
        }

        fn batch_get(&self, keys: &[Vec<u8>]) -> crate::CatalogResult<Vec<Option<Vec<u8>>>> {
            self.batch_get_key_count
                .set(self.batch_get_key_count.get().saturating_add(keys.len()));
            crate::OrderedCatalogKv::batch_get(&self.inner, keys)
        }

        fn scan_prefix(
            &self,
            prefix: &[u8],
            direction: RangeDirection,
            limit: usize,
        ) -> crate::CatalogResult<Vec<RangeItem>> {
            crate::OrderedCatalogKv::scan_prefix(&self.inner, prefix, direction, limit)
        }

        fn scan_range(
            &self,
            start: &[u8],
            end: &[u8],
            direction: RangeDirection,
            limit: usize,
        ) -> crate::CatalogResult<Vec<RangeItem>> {
            self.range_read_count.set(self.range_read_count.get() + 1);
            let rows =
                crate::OrderedCatalogKv::scan_range(&self.inner, start, end, direction, limit)?;
            self.range_row_count
                .set(self.range_row_count.get() + rows.len());
            Ok(rows)
        }

        fn read_conflict_fence(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
            crate::OrderedCatalogKv::read_conflict_fence(&self.inner, key)
        }
    }

    struct HistoryScanRecordingKv {
        inner: FakeOrderedCatalogKv,
        history_prefixes: Vec<Vec<u8>>,
        scheduled_cleanup_prefix: Vec<u8>,
        history_scans: Cell<usize>,
        scheduled_cleanup_scans: Cell<usize>,
        direct_gets: Cell<usize>,
        batch_gets: Cell<usize>,
    }

    impl HistoryScanRecordingKv {
        fn new(inner: FakeOrderedCatalogKv, catalog: CatalogId) -> Self {
            Self {
                inner,
                history_prefixes: [
                    crate::keys::KeyFamily::DeleteFile,
                    crate::keys::KeyFamily::Snapshot,
                    crate::keys::KeyFamily::SnapshotByTimestamp,
                ]
                .map(|family| crate::keys::family_prefix(catalog, family))
                .to_vec(),
                scheduled_cleanup_prefix: crate::keys::family_prefix(
                    catalog,
                    crate::keys::KeyFamily::ScheduledCleanup,
                ),
                history_scans: Cell::new(0),
                scheduled_cleanup_scans: Cell::new(0),
                direct_gets: Cell::new(0),
                batch_gets: Cell::new(0),
            }
        }

        fn history_scans(&self) -> usize {
            self.history_scans.get()
        }
    }

    impl crate::OrderedCatalogKv for HistoryScanRecordingKv {
        fn get(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
            self.direct_gets
                .set(self.direct_gets.get().saturating_add(1));
            crate::OrderedCatalogKv::get(&self.inner, key)
        }

        fn batch_get(&self, keys: &[Vec<u8>]) -> crate::CatalogResult<Vec<Option<Vec<u8>>>> {
            self.batch_gets.set(self.batch_gets.get().saturating_add(1));
            crate::OrderedCatalogKv::batch_get(&self.inner, keys)
        }

        fn scan_prefix(
            &self,
            prefix: &[u8],
            direction: RangeDirection,
            limit: usize,
        ) -> crate::CatalogResult<Vec<RangeItem>> {
            if self
                .history_prefixes
                .iter()
                .any(|history_prefix| history_prefix == prefix)
            {
                self.history_scans
                    .set(self.history_scans.get().saturating_add(1));
            }
            if prefix.starts_with(&self.scheduled_cleanup_prefix) {
                self.scheduled_cleanup_scans
                    .set(self.scheduled_cleanup_scans.get().saturating_add(1));
            }
            crate::OrderedCatalogKv::scan_prefix(&self.inner, prefix, direction, limit)
        }

        fn scan_range(
            &self,
            start: &[u8],
            end: &[u8],
            direction: RangeDirection,
            limit: usize,
        ) -> crate::CatalogResult<Vec<RangeItem>> {
            crate::OrderedCatalogKv::scan_range(&self.inner, start, end, direction, limit)
        }

        fn read_conflict_fence(&self, key: &[u8]) -> crate::CatalogResult<Option<Vec<u8>>> {
            crate::OrderedCatalogKv::read_conflict_fence(&self.inner, key)
        }
    }
}
