use std::sync::Arc;
#[cfg(not(test))]
use std::sync::OnceLock;

#[cfg(not(test))]
use crate::CatalogCacheNamespace;
#[cfg(not(test))]
use crate::bounded_cache::{BoundedCache, static_bounded_cache};
#[cfg(not(test))]
use crate::schema_version_state::load_catalog_snapshot_version;
use crate::{
    CatalogId, CatalogOrderId, CatalogResult, DuckLakeSnapshotId, OrderedCatalogKv,
    RawSnapshotSequence, SchemaId, SchemaRow, SnapshotRow, TableRow,
};

#[derive(Clone)]
pub(crate) struct CatalogSnapshotRequestContext {
    latest: Option<SnapshotRow>,
    facts: Option<CatalogSnapshotFacts>,
}

#[derive(Clone)]
struct CatalogSnapshotFacts {
    latest: Option<SnapshotRow>,
    schemas: Arc<Vec<SchemaRow>>,
    tables: Arc<Vec<TableRow>>,
    table_scope: CatalogSnapshotTableScope,
    current_tables: Arc<Vec<TableRow>>,
    views: Arc<Vec<crate::ViewRow>>,
    macros: Arc<Vec<crate::MacroRow>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CatalogSnapshotTableScope {
    CompleteHistory,
    CurrentOnly,
}

impl CatalogSnapshotRequestContext {
    pub(crate) fn for_current_catalog(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
    ) -> CatalogResult<Self> {
        Ok(Self {
            latest: crate::store::prepared_latest_snapshot(
                kv,
                catalog,
                crate::catalog_request_read_set::CatalogHeaderProjection::Catalog,
            )?,
            facts: None,
        })
    }

    pub(crate) fn resolve_snapshot(
        &mut self,
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        snapshot_id: DuckLakeSnapshotId,
        kind: crate::runtime_catalog_snapshot::CatalogSnapshotIdKind,
    ) -> CatalogResult<SnapshotRow> {
        match kind {
            crate::runtime_catalog_snapshot::CatalogSnapshotIdKind::PublicSnapshot => {
                if let Some(snapshot) = self.latest_or_next_raw_snapshot(snapshot_id) {
                    return Ok(snapshot);
                }
                crate::runtime_snapshots::snapshot_by_public_sequence(kv, catalog, snapshot_id)?
                    .ok_or_else(|| missing_catalog_snapshot_error(snapshot_id))
            }
            crate::runtime_catalog_snapshot::CatalogSnapshotIdKind::DuckLakeSequence => {
                if let Some(snapshot) = self.latest_or_next_raw_snapshot(snapshot_id) {
                    return Ok(snapshot);
                }
                crate::snapshot_by_raw_sequence(kv, catalog, RawSnapshotSequence(snapshot_id.0))?
                    .ok_or_else(|| missing_catalog_snapshot_error(snapshot_id))
            }
        }
    }

    fn latest_or_next_raw_snapshot(&self, snapshot_id: DuckLakeSnapshotId) -> Option<SnapshotRow> {
        let latest = self.latest.clone()?;
        let latest_sequence = DuckLakeSnapshotId(latest.sequence.0);
        (snapshot_id >= latest_sequence).then_some(latest)
    }

    pub(crate) fn snapshot_context_for(
        &mut self,
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        snapshot: SnapshotRow,
    ) -> CatalogResult<CatalogSnapshotReadContext> {
        if self
            .facts
            .as_ref()
            .is_none_or(|facts| !facts.can_render_snapshot(snapshot.order))
        {
            self.facts = Some(CatalogSnapshotFacts::for_catalog(
                kv,
                catalog,
                snapshot.order,
            )?);
        }
        self.facts
            .as_ref()
            .map(|facts| facts.context_for_snapshot(snapshot))
            .ok_or_else(|| {
                crate::CatalogError::Decode(
                    "catalog snapshot facts were not initialized".to_owned(),
                )
            })
    }
}

fn missing_catalog_snapshot_error(snapshot_id: DuckLakeSnapshotId) -> crate::CatalogError {
    crate::CatalogError::Decode(format!(
        "snapshot {snapshot_id} does not exist and is not the next commit snapshot"
    ))
}

impl CatalogSnapshotFacts {
    fn for_catalog(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        requested_order: CatalogOrderId,
    ) -> CatalogResult<Self> {
        let latest = crate::store::prepared_snapshot_read(
            kv,
            catalog,
            crate::catalog_request_read_set::CatalogHeaderProjection::Catalog,
        )
        .row?;
        let table_scope = table_scope_for_request(latest.as_ref(), requested_order);
        #[cfg(not(test))]
        {
            let key =
                catalog_snapshot_facts_context_key(kv, catalog, latest.as_ref(), table_scope)?;
            let cache = catalog_snapshot_facts_context_cache();
            if let Some(mut context) = cache.get(key) {
                context.latest = latest;
                return Ok(context);
            }
            let context = Self::load(kv, catalog, latest, table_scope)?;
            cache.insert(key, context.clone());
            Ok(context)
        }
        #[cfg(test)]
        {
            Self::load(kv, catalog, latest, table_scope)
        }
    }

    fn load(
        kv: &impl OrderedCatalogKv,
        catalog: CatalogId,
        latest: Option<SnapshotRow>,
        table_scope: CatalogSnapshotTableScope,
    ) -> CatalogResult<Self> {
        let mut prefixes = vec![
            crate::object_keys::current_table_row_prefix(catalog),
            crate::object_keys::schema_object_scan_prefix(catalog),
            crate::object_keys::view_object_scan_prefix(catalog),
            crate::object_keys::macro_object_scan_prefix(catalog),
        ];
        if table_scope == CatalogSnapshotTableScope::CompleteHistory {
            prefixes.push(crate::object_keys::table_object_scan_prefix(catalog));
        }
        let read_ahead = kv.read_ahead(&prefixes)?;
        let kv = read_ahead.as_ref().unwrap_or(kv);
        let current_tables = crate::table_store::list_current_table_rows_uncached(kv, catalog)?;
        let tables = match table_scope {
            CatalogSnapshotTableScope::CompleteHistory => {
                crate::table_store::list_table_rows_uncached(kv, catalog)?
            }
            CatalogSnapshotTableScope::CurrentOnly => Vec::new(),
        };
        Ok(Self {
            latest,
            schemas: Arc::new(crate::schema_store::list_schema_rows_uncached(kv, catalog)?),
            tables: Arc::new(tables),
            table_scope,
            current_tables: Arc::new(current_tables),
            views: Arc::new(crate::view_store::list_view_rows_uncached(kv, catalog)?),
            macros: Arc::new(crate::macro_store::list_macro_rows_uncached(kv, catalog)?),
        })
    }

    fn context_for_snapshot(&self, snapshot: SnapshotRow) -> CatalogSnapshotReadContext {
        let snapshot_order = snapshot.order;
        let tables = self.visible_tables_at(snapshot_order);
        let schemas = schemas_with_implicit_main_if_needed(
            visible_rows_at(self.schemas.clone(), snapshot_order),
            &tables,
        );
        CatalogSnapshotReadContext {
            snapshot,
            schemas,
            tables,
            views: visible_rows_at(self.views.clone(), snapshot_order),
            macros: visible_rows_at(self.macros.clone(), snapshot_order),
        }
    }

    fn visible_tables_at(&self, snapshot_order: CatalogOrderId) -> Arc<Vec<TableRow>> {
        if self
            .latest
            .as_ref()
            .is_some_and(|latest| latest.order == snapshot_order)
        {
            return self.current_tables.clone();
        }
        assert_eq!(
            self.table_scope,
            CatalogSnapshotTableScope::CompleteHistory,
            "historical catalog snapshot rendering requires complete table history"
        );
        visible_rows_at(self.tables.clone(), snapshot_order)
    }

    fn can_render_snapshot(&self, snapshot_order: CatalogOrderId) -> bool {
        self.latest
            .as_ref()
            .is_some_and(|latest| latest.order == snapshot_order)
            || self.table_scope == CatalogSnapshotTableScope::CompleteHistory
    }
}

fn table_scope_for_request(
    latest: Option<&SnapshotRow>,
    requested_order: CatalogOrderId,
) -> CatalogSnapshotTableScope {
    if latest.is_some_and(|row| row.order == requested_order) {
        CatalogSnapshotTableScope::CurrentOnly
    } else {
        CatalogSnapshotTableScope::CompleteHistory
    }
}

pub(crate) struct CatalogSnapshotReadContext {
    pub(crate) snapshot: SnapshotRow,
    pub(crate) schemas: Arc<Vec<SchemaRow>>,
    pub(crate) tables: Arc<Vec<TableRow>>,
    pub(crate) views: Arc<Vec<crate::ViewRow>>,
    pub(crate) macros: Arc<Vec<crate::MacroRow>>,
}

trait CatalogVisibleRow {
    fn is_visible_at(&self, snapshot_order: CatalogOrderId) -> bool;
}

impl CatalogVisibleRow for SchemaRow {
    fn is_visible_at(&self, snapshot_order: CatalogOrderId) -> bool {
        self.validity.is_visible_at(snapshot_order)
    }
}

impl CatalogVisibleRow for TableRow {
    fn is_visible_at(&self, snapshot_order: CatalogOrderId) -> bool {
        self.validity.is_visible_at(snapshot_order)
    }
}

impl CatalogVisibleRow for crate::ViewRow {
    fn is_visible_at(&self, snapshot_order: CatalogOrderId) -> bool {
        self.validity.is_visible_at(snapshot_order)
    }
}

impl CatalogVisibleRow for crate::MacroRow {
    fn is_visible_at(&self, snapshot_order: CatalogOrderId) -> bool {
        self.validity.is_visible_at(snapshot_order)
    }
}

fn visible_rows_at<Row: CatalogVisibleRow + Clone>(
    rows: Arc<Vec<Row>>,
    snapshot_order: CatalogOrderId,
) -> Arc<Vec<Row>> {
    if rows.iter().all(|row| row.is_visible_at(snapshot_order)) {
        return rows;
    }
    Arc::new(
        rows.iter()
            .filter(|row| row.is_visible_at(snapshot_order))
            .cloned()
            .collect(),
    )
}

#[cfg(not(test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct CatalogSnapshotFactsContextKey {
    namespace: CatalogCacheNamespace,
    catalog: CatalogId,
    version: CatalogSnapshotFactsVersion,
    table_scope: CatalogSnapshotTableScopeKey,
}

#[cfg(not(test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum CatalogSnapshotFactsVersion {
    Maintained(u64),
    LatestOrder(CatalogOrderId),
    Empty,
}

#[cfg(not(test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum CatalogSnapshotTableScopeKey {
    CompleteHistory,
    CurrentOnly,
}

#[cfg(not(test))]
static CATALOG_SNAPSHOT_FACTS_CONTEXT_CACHE: OnceLock<
    BoundedCache<CatalogSnapshotFactsContextKey, CatalogSnapshotFacts>,
> = OnceLock::new();

#[cfg(not(test))]
fn catalog_snapshot_facts_context_cache()
-> &'static BoundedCache<CatalogSnapshotFactsContextKey, CatalogSnapshotFacts> {
    static_bounded_cache(&CATALOG_SNAPSHOT_FACTS_CONTEXT_CACHE, 8)
}

#[cfg(not(test))]
fn catalog_snapshot_facts_context_key(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    latest: Option<&SnapshotRow>,
    table_scope: CatalogSnapshotTableScope,
) -> CatalogResult<CatalogSnapshotFactsContextKey> {
    let version = match load_catalog_snapshot_version(kv, catalog)? {
        Some(version) => CatalogSnapshotFactsVersion::Maintained(version),
        None => latest.map_or(CatalogSnapshotFactsVersion::Empty, |row| {
            CatalogSnapshotFactsVersion::LatestOrder(row.order)
        }),
    };
    let namespace = kv.catalog_cache_namespace();
    Ok(CatalogSnapshotFactsContextKey {
        namespace: match version {
            CatalogSnapshotFactsVersion::Maintained(_) => namespace.without_read_context(),
            _ => namespace,
        },
        catalog,
        version,
        table_scope: match table_scope {
            CatalogSnapshotTableScope::CompleteHistory => {
                CatalogSnapshotTableScopeKey::CompleteHistory
            }
            CatalogSnapshotTableScope::CurrentOnly => CatalogSnapshotTableScopeKey::CurrentOnly,
        },
    })
}

#[cfg(not(test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct CatalogSnapshotPayloadIdentity {
    facts: CatalogSnapshotFactsContextKey,
    historical_order: Option<CatalogOrderId>,
}

#[cfg(not(test))]
pub(crate) fn catalog_snapshot_payload_identity(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    requested: &SnapshotRow,
) -> CatalogResult<CatalogSnapshotPayloadIdentity> {
    // The physical header can be newer than the context's pinned logical
    // snapshot.
    let latest = crate::store::prepared_snapshot_read(
        kv,
        catalog,
        crate::catalog_request_read_set::CatalogHeaderProjection::Catalog,
    )
    .row?;
    let scope = table_scope_for_request(latest.as_ref(), requested.order);
    let facts = catalog_snapshot_facts_context_key(kv, catalog, latest.as_ref(), scope)?;
    let is_current_version = matches!(facts.version, CatalogSnapshotFactsVersion::Maintained(_))
        && scope == CatalogSnapshotTableScope::CurrentOnly;
    crate::runtime_metrics::record_runtime_measurement(
        if is_current_version {
            "catalog_payload.current_identity"
        } else {
            "catalog_payload.historical_identity"
        },
        1,
        0,
    );
    Ok(CatalogSnapshotPayloadIdentity {
        facts,
        historical_order: (!is_current_version).then_some(requested.order),
    })
}

/// The schema that every catalog has and none stores.
pub(crate) fn implicit_main_schema() -> SchemaRow {
    SchemaRow::new(
        SchemaId(0),
        "00000000-0000-0000-0000-000000000000",
        "main",
        // The stored form of a path in the data path of the catalog.
        "d:main/",
        crate::CatalogOrderId::uuid_v7(0),
    )
}

fn schemas_with_implicit_main_if_needed(
    mut schemas: Arc<Vec<SchemaRow>>,
    tables: &[TableRow],
) -> Arc<Vec<SchemaRow>> {
    let has_main_schema = schemas.iter().any(|schema| schema.schema_id == SchemaId(0));
    let needs_main_schema = tables.iter().any(|table| table.schema_id == SchemaId(0));
    if !has_main_schema && needs_main_schema {
        Arc::make_mut(&mut schemas).push(implicit_main_schema());
    }
    schemas
}
