use std::collections::BTreeSet;

use crate::{
    CatalogError, CatalogId, CatalogOrderId, CatalogResult, OrderedCatalogKv, SchemaId, TableId,
    ViewRow,
    keys::{current_table_name_key, current_table_row_key},
    list_views_at,
    runtime_commit_attempt_ops::table_commit::MetadataCommitChanges,
};

/// A table or view name that a commit gives to one of its relations.
struct NameClaim<'a> {
    kind: &'static str,
    id: TableId,
    schema_id: SchemaId,
    name: &'a str,
}

impl NameClaim<'_> {
    fn conflict(&self, reason: &str) -> CatalogError {
        CatalogError::InvalidMutation(format!(
            "conflict creating {} {}: {reason}",
            self.kind, self.name
        ))
    }

    fn name_conflict(&self) -> CatalogError {
        self.conflict(&format!(
            "name already exists in schema {}",
            self.schema_id.0
        ))
    }
}

pub(crate) fn encode_current_table_name_value(table_id: TableId) -> [u8; 8] {
    table_id.0.to_be_bytes()
}

fn decode_current_table_name_value(value: &[u8]) -> CatalogResult<TableId> {
    value
        .try_into()
        .map(|bytes| TableId(u64::from_be_bytes(bytes)))
        .map_err(|_| CatalogError::Decode("current table name value is invalid".to_owned()))
}

/// Tables and views share one namespace in each schema. Rejects a commit that
/// would give two of them the same name, or give a new one a used id.
pub(crate) fn reject_relation_conflicts(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    latest_order: CatalogOrderId,
    changes: &MetadataCommitChanges,
) -> CatalogResult<()> {
    let touches_names = !changes.created_views.is_empty()
        || !changes.view_renames.is_empty()
        || !changes.created_tables.is_empty()
        || changes.table_replacements.iter().any(is_renamed);
    if !touches_names {
        return Ok(());
    }
    let current_views = list_views_at(kv, catalog, latest_order)?;
    let created = created_claims(changes, &current_views);
    let released = released_ids(changes);
    reject_used_ids(kv, catalog, &current_views, &released, &created)?;

    let mut claims = created;
    claims.extend(renamed_claims(changes, &current_views)?);
    let mut claimed_names = BTreeSet::new();
    for claim in &claims {
        if !claimed_names.insert((claim.schema_id, claim.name.to_ascii_lowercase())) {
            return Err(claim.name_conflict());
        }
    }
    let name_keys = claims
        .iter()
        .map(|claim| current_table_name_key(catalog, claim.schema_id, claim.name))
        .collect::<Vec<_>>();
    for (claim, owner) in claims.iter().zip(kv.batch_get(&name_keys)?) {
        let owner = owner
            .map(|value| decode_current_table_name_value(&value))
            .transpose()?;
        let is_table_name = owner.is_some_and(|owner| !released.contains(&owner));
        let is_view_name = current_views.iter().any(|view| {
            view.schema_id == claim.schema_id
                && view.name.eq_ignore_ascii_case(claim.name)
                && !released.contains(&view.view_id)
        });
        if is_table_name || is_view_name {
            return Err(claim.name_conflict());
        }
    }
    Ok(())
}

fn is_renamed(replacement: &crate::TableVersionReplacement) -> bool {
    replacement.previous.schema_id != replacement.next.schema_id
        || replacement.previous.name != replacement.next.name
}

fn created_claims<'a>(
    changes: &'a MetadataCommitChanges,
    current_views: &[ViewRow],
) -> Vec<NameClaim<'a>> {
    let tables = changes.created_tables.iter().map(|table| NameClaim {
        kind: "table",
        id: table.table_id,
        schema_id: table.schema_id,
        name: &table.name,
    });
    // A view that this commit both creates and drops is never published.
    let views = changes
        .created_views
        .iter()
        .filter(|view| {
            !changes.dropped_view_ids.contains(&view.view_id)
                || current_views
                    .iter()
                    .any(|current| current.view_id == view.view_id)
        })
        .map(|view| NameClaim {
            kind: "view",
            id: view.view_id,
            schema_id: view.schema_id,
            name: changes
                .view_renames
                .iter()
                .rev()
                .find(|rename| rename.view_id == view.view_id)
                .map_or(&view.name, |rename| &rename.new_name),
        });
    tables.chain(views).collect()
}

fn renamed_claims<'a>(
    changes: &'a MetadataCommitChanges,
    current_views: &[ViewRow],
) -> CatalogResult<Vec<NameClaim<'a>>> {
    let mut claims = changes
        .table_replacements
        .iter()
        .filter(|replacement| is_renamed(replacement))
        .map(|replacement| NameClaim {
            kind: "table",
            id: replacement.table_id,
            schema_id: replacement.next.schema_id,
            name: &replacement.next.name,
        })
        .collect::<Vec<_>>();
    for rename in &changes.view_renames {
        if changes
            .created_views
            .iter()
            .any(|view| view.view_id == rename.view_id)
        {
            continue;
        }
        let view = current_views
            .iter()
            .find(|view| view.view_id == rename.view_id)
            .ok_or(CatalogError::NotFound("view"))?;
        claims.push(NameClaim {
            kind: "view",
            id: rename.view_id,
            schema_id: view.schema_id,
            name: &rename.new_name,
        });
    }
    Ok(claims)
}

/// The relations whose current name this commit gives up.
fn released_ids(changes: &MetadataCommitChanges) -> BTreeSet<TableId> {
    let renamed_tables = changes
        .table_replacements
        .iter()
        .filter(|replacement| is_renamed(replacement))
        .map(|replacement| replacement.table_id);
    let renamed_views = changes.view_renames.iter().map(|rename| rename.view_id);
    changes
        .dropped_table_ids
        .iter()
        .chain(&changes.dropped_view_ids)
        .copied()
        .chain(renamed_tables)
        .chain(renamed_views)
        .collect()
}

fn reject_used_ids(
    kv: &impl OrderedCatalogKv,
    catalog: CatalogId,
    current_views: &[ViewRow],
    released: &BTreeSet<TableId>,
    created: &[NameClaim<'_>],
) -> CatalogResult<()> {
    let row_keys = created
        .iter()
        .map(|claim| current_table_row_key(catalog, claim.id))
        .collect::<Vec<_>>();
    for (claim, table) in created.iter().zip(kv.batch_get(&row_keys)?) {
        let is_used = table.is_some() || current_views.iter().any(|view| view.view_id == claim.id);
        if is_used && !released.contains(&claim.id) {
            return Err(claim.conflict(&format!("{} id {} already exists", claim.kind, claim.id.0)));
        }
    }
    Ok(())
}
