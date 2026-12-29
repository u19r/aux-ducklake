use crate::{
    CatalogError, CatalogId, CatalogResult, FdbOrderedCatalogKv, RawSnapshotSequence, SchemaId,
    SchemaRow, ValidityWindow, fdb_commit_unit::FdbCommitRequest,
    runtime_commit_attempt_ops::table_commit::MetadataCommitChanges, schema_store::load_schema_at,
};

impl FdbOrderedCatalogKv {
    pub fn create_schemas_versionstamped(
        &self,
        catalog: CatalogId,
        schemas: Vec<SchemaRow>,
        commit_raw_snapshot: Option<RawSnapshotSequence>,
    ) -> CatalogResult<Vec<SchemaRow>> {
        if schemas.is_empty() {
            return Ok(Vec::new());
        }
        let changes = MetadataCommitChanges {
            public_schema_changed: true,
            created_schemas: schemas,
            ..MetadataCommitChanges::default()
        };
        let order =
            self.commit_metadata_changes_versionstamped(catalog, commit_raw_snapshot, &changes)?;
        Ok(changes
            .created_schemas
            .into_iter()
            .map(|mut schema| {
                schema.validity = ValidityWindow::new(order, None);
                schema
            })
            .collect())
    }

    pub fn drop_schemas_versionstamped(
        &self,
        catalog: CatalogId,
        schema_ids: &[SchemaId],
    ) -> CatalogResult<Vec<SchemaRow>> {
        if schema_ids.is_empty() {
            return Ok(Vec::new());
        }
        let changes = MetadataCommitChanges {
            public_schema_changed: true,
            dropped_schema_ids: schema_ids.to_vec(),
            ..MetadataCommitChanges::default()
        };
        let mut dropped = Vec::new();
        let request = FdbCommitRequest::standalone(catalog, None);
        let outcome = self.commit_metadata_plan(&request, |unit| {
            let latest_order = unit.require_latest()?.order;
            dropped = schema_ids
                .iter()
                .map(|schema_id| {
                    load_schema_at(&unit.kv, catalog, *schema_id, latest_order)?
                        .ok_or(CatalogError::NotFound("schema"))
                })
                .collect::<CatalogResult<Vec<_>>>()?;
            Ok(changes.clone())
        })?;
        for schema in &mut dropped {
            schema.validity.end_order = outcome.committed_order();
        }
        Ok(dropped)
    }
}
