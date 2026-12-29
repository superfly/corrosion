use std::collections::{HashMap, HashSet};

use rusqlite::{params_from_iter, Connection, Transaction};
use sqlite3_parser::ast::{
    As, Cmd, CreateTableBody, FromClause, JoinedSelectTable, Name, OneSelect, QualifiedName,
    SelectTable, Stmt,
};

use crate::{
    delta::{DeltaOp, TxDelta},
    schema::Table,
    sub_compiler::TableLayout,
};

pub fn mat_table_name(table: &str) -> String {
    format!("_sub_mat_{table}")
}

#[derive(Debug, Clone)]
pub struct MaterializedTableSpec {
    pub table: Table,
    pub layout: TableLayout,
    /// Column indices into `layout.columns` that are actually needed by the subscription query
    /// (always includes primary key columns plus any referenced SELECT/WHERE/JOIN/GROUP/ORDER columns).
    pub needed_col_indices: Vec<usize>,
}

impl MaterializedTableSpec {
    pub fn from_table(
        table: &Table,
        layout: &TableLayout,
        referenced_cols: Option<&HashSet<String>>,
        include_all_cols: bool,
    ) -> Self {
        let is_generated = |col_name: &str| {
            table
                .columns
                .get(col_name)
                .is_some_and(|c| c.generated.is_some())
        };
        let has_generated = table.columns.values().any(|c| c.generated.is_some());
        let needed_col_indices: Vec<usize> = if include_all_cols || has_generated {
            (0..layout.columns.len())
                .filter(|&idx| !is_generated(layout.columns[idx].as_ref()))
                .collect()
        } else {
            let mut indices: Vec<usize> = layout
                .columns
                .iter()
                .enumerate()
                .filter_map(|(idx, col_name)| {
                    if is_generated(col_name.as_ref()) {
                        return None;
                    }
                    let is_pk = layout.pk_indices.contains(&idx);
                    let is_ref = referenced_cols
                        .map(|set| set.iter().any(|c| c.eq_ignore_ascii_case(col_name)))
                        .unwrap_or(false);
                    (is_pk || is_ref).then_some(idx)
                })
                .collect();
            if indices.is_empty() {
                indices = (0..layout.columns.len())
                    .filter(|&idx| !is_generated(layout.columns[idx].as_ref()))
                    .collect();
            }
            indices
        };

        Self {
            table: table.clone(),
            layout: layout.clone(),
            needed_col_indices,
        }
    }
}

fn rewrite_select_table(table: &mut SelectTable, schema_tables: &HashSet<String>) {
    match table {
        SelectTable::Table(qname, alias, _) => {
            let orig = qname.name.0.clone();
            if schema_tables.contains(&orig) {
                qname.name = Name(mat_table_name(&orig));
                if alias.is_none() {
                    *alias = Some(As::As(Name(orig)));
                }
            }
        }
        SelectTable::Select(subselect, _) => {
            rewrite_select_body(&mut subselect.body, schema_tables);
        }
        SelectTable::Sub(from_clause, _) => {
            rewrite_from_clause(from_clause, schema_tables);
        }
        _ => {}
    }
}

fn rewrite_from_clause(from: &mut FromClause, schema_tables: &HashSet<String>) {
    if let Some(ref mut select_tbl) = from.select {
        rewrite_select_table(select_tbl, schema_tables);
    }
    if let Some(ref mut joins) = from.joins {
        for JoinedSelectTable { table, .. } in joins.iter_mut() {
            rewrite_select_table(table, schema_tables);
        }
    }
}

fn rewrite_select_body(
    body: &mut sqlite3_parser::ast::SelectBody,
    schema_tables: &HashSet<String>,
) {
    rewrite_one_select(&mut body.select, schema_tables);
    if let Some(ref mut compounds) = body.compounds {
        for compound in compounds.iter_mut() {
            rewrite_one_select(&mut compound.select, schema_tables);
        }
    }
}

fn rewrite_one_select(one: &mut OneSelect, schema_tables: &HashSet<String>) {
    match one {
        OneSelect::Select { from, .. } => {
            if let Some(ref mut from_clause) = from {
                rewrite_from_clause(from_clause, schema_tables);
            }
        }
        OneSelect::Values(_) => {}
    }
}

/// Rewrites every schema table reference in `FROM` / `JOIN` clauses to `_sub_mat_<table> AS <table>`
/// so relational queries evaluate completely against the subscription-local SQLite DB.
pub fn rewrite_stmt_tables_to_materialized(stmt: &mut Stmt, schema_tables: &HashSet<String>) {
    if let Stmt::Select(select) = stmt {
        if let Some(ref mut with) = select.with {
            for cte in with.ctes.iter_mut() {
                rewrite_select_body(&mut cte.select.body, schema_tables);
            }
        }
        rewrite_select_body(&mut select.body, schema_tables);
    }
}

/// Creates local `_sub_mat_<table>` tables in `sub_conn` containing only the columns
/// needed by the query (PKs + referenced columns) and populates them once from `state_conn`.
pub fn init_materialized_tables(
    sub_conn: &mut Connection,
    state_conn: &Connection,
    specs: &[MaterializedTableSpec],
) -> rusqlite::Result<()> {
    let sub_tx = sub_conn.transaction()?;

    for spec in specs {
        let table = &spec.table;
        let mat_name = mat_table_name(&table.name);
        let col_names: Vec<&str> = spec
            .needed_col_indices
            .iter()
            .map(|&idx| spec.layout.columns[idx].as_ref())
            .collect();
        let pk_names: Vec<&str> = table.pk.iter().map(String::as_str).collect();

        let _ = pk_names;
        let needed_set: HashSet<&str> = col_names.iter().copied().collect();
        let body = match &table.raw {
            CreateTableBody::ColumnsAndConstraints {
                columns,
                constraints,
                options,
            } => {
                let filtered_cols = columns
                    .iter()
                    .filter(|c| {
                        let name = c.col_name.0.as_str();
                        needed_set.contains(name)
                            || table
                                .columns
                                .get(name)
                                .is_some_and(|col| col.generated.is_some())
                    })
                    .cloned()
                    .collect();
                CreateTableBody::ColumnsAndConstraints {
                    columns: filtered_cols,
                    constraints: constraints.clone(),
                    options: *options,
                }
            }
            other => other.clone(),
        };
        let create_stmt = Cmd::Stmt(Stmt::CreateTable {
            temporary: false,
            if_not_exists: false,
            tbl_name: QualifiedName::single(Name(mat_name.clone())),
            body,
        });
        let create_sql = format!("DROP TABLE IF EXISTS \"{mat_name}\"; {create_stmt}");
        sub_tx.execute_batch(&create_sql)?;

        let quoted_cols = col_names
            .iter()
            .map(|c| format!("\"{c}\""))
            .collect::<Vec<_>>()
            .join(", ");
        let placeholders = (0..col_names.len())
            .map(|_| "?")
            .collect::<Vec<_>>()
            .join(", ");

        let select_sql = format!("SELECT {quoted_cols} FROM \"{}\"", table.name);
        let insert_sql = format!(
            "INSERT OR REPLACE INTO \"{mat_name}\" ({quoted_cols}) VALUES ({placeholders})"
        );

        let mut select_stmt = state_conn.prepare(&select_sql)?;
        let mut insert_stmt = sub_tx.prepare(&insert_sql)?;
        let mut rows = select_stmt.raw_query();

        while let Some(row) = rows.next()? {
            for i in 0..col_names.len() {
                insert_stmt.raw_bind_parameter(i + 1, row.get::<_, rusqlite::types::Value>(i)?)?;
            }
            insert_stmt.raw_execute()?;
        }
    }

    sub_tx.commit()?;
    Ok(())
}

/// Applies relevant `RowDelta` entries from `delta` into `_sub_mat_<table>` (projecting only
/// `needed_col_indices`) and populates `temp_<table>` with affected primary keys.
pub fn apply_delta_to_materialized_tables(
    tx: &Transaction<'_>,
    delta: &TxDelta,
    specs: &HashMap<String, MaterializedTableSpec>,
) -> rusqlite::Result<HashSet<String>> {
    let mut touched_tables = HashSet::new();

    for change in &delta.changes {
        let table_name = change.table.as_ref();
        let Some(spec) = specs.get(table_name) else {
            continue;
        };
        let layout = &spec.layout;

        let mat_name = mat_table_name(table_name);
        let tmp_table_name = format!("temp_{table_name}");

        let ensure_tmp_table = |touched: &mut HashSet<String>| -> rusqlite::Result<()> {
            if touched.insert(table_name.to_string()) {
                let pk_cols_ddl = layout
                    .pk_indices
                    .iter()
                    .map(|&idx| format!("\"{}\"", layout.columns[idx]))
                    .collect::<Vec<_>>()
                    .join(", ");
                tx.execute_batch(&format!(
                    "CREATE TABLE IF NOT EXISTS \"{tmp_table_name}\" ({pk_cols_ddl});"
                ))?;
            }
            Ok(())
        };

        let insert_tmp_pk_sql = format!(
            "INSERT INTO \"{tmp_table_name}\" VALUES ({})",
            (0..layout.pk_indices.len())
                .map(|_| "coalesce(?, \"\")")
                .collect::<Vec<_>>()
                .join(", ")
        );

        match &change.op {
            DeltaOp::Insert { new_values } => {
                ensure_tmp_table(&mut touched_tables)?;
                let pk_vals: Vec<_> = layout
                    .pk_indices
                    .iter()
                    .map(|&idx| &new_values[idx])
                    .collect();
                tx.prepare_cached(&insert_tmp_pk_sql)?
                    .execute(params_from_iter(pk_vals))?;

                let quoted_cols = spec
                    .needed_col_indices
                    .iter()
                    .map(|&idx| format!("\"{}\"", layout.columns[idx]))
                    .collect::<Vec<_>>()
                    .join(", ");
                let placeholders = (0..spec.needed_col_indices.len())
                    .map(|_| "?")
                    .collect::<Vec<_>>()
                    .join(", ");
                let projected_vals: Vec<_> = spec
                    .needed_col_indices
                    .iter()
                    .map(|&idx| &new_values[idx])
                    .collect();
                let upsert_sql = format!(
                    "INSERT OR REPLACE INTO \"{mat_name}\" ({quoted_cols}) VALUES ({placeholders})"
                );
                tx.prepare_cached(&upsert_sql)?
                    .execute(params_from_iter(projected_vals))?;
            }
            DeltaOp::Update {
                old_values,
                new_values,
            } => {
                let mut set_clauses = Vec::new();
                let mut bind_vals = Vec::new();
                for &idx in &spec.needed_col_indices {
                    if let Some(val) = &new_values[idx] {
                        set_clauses.push(format!("\"{}\" = ?", layout.columns[idx]));
                        bind_vals.push(val);
                    }
                }
                // Skip completely if none of the columns needed by this query were modified
                if set_clauses.is_empty() {
                    continue;
                }
                ensure_tmp_table(&mut touched_tables)?;
                let old_pk_vals: Vec<_> = layout
                    .pk_indices
                    .iter()
                    .map(|&idx| old_values[idx].as_ref().or(new_values[idx].as_ref()))
                    .collect();
                tx.prepare_cached(&insert_tmp_pk_sql)?
                    .execute(params_from_iter(old_pk_vals.iter()))?;
                let new_pk_vals: Vec<_> = layout
                    .pk_indices
                    .iter()
                    .map(|&idx| new_values[idx].as_ref().or(old_values[idx].as_ref()))
                    .collect();
                if new_pk_vals != old_pk_vals {
                    tx.prepare_cached(&insert_tmp_pk_sql)?
                        .execute(params_from_iter(new_pk_vals.iter()))?;
                }
                let where_pk = layout
                    .pk_indices
                    .iter()
                    .map(|&idx| format!("\"{}\" IS ?", layout.columns[idx]))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                bind_vals.extend(old_pk_vals.iter().flatten());
                let update_sql = format!(
                    "UPDATE \"{mat_name}\" SET {} WHERE {where_pk}",
                    set_clauses.join(", ")
                );
                tx.prepare_cached(&update_sql)?
                    .execute(params_from_iter(bind_vals))?;
            }
            DeltaOp::Delete { old_values } => {
                ensure_tmp_table(&mut touched_tables)?;
                let pk_vals: Vec<_> = layout
                    .pk_indices
                    .iter()
                    .map(|&idx| &old_values[idx])
                    .collect();
                tx.prepare_cached(&insert_tmp_pk_sql)?
                    .execute(params_from_iter(pk_vals.iter()))?;
                let where_pk = layout
                    .pk_indices
                    .iter()
                    .map(|&idx| format!("\"{}\" IS ?", layout.columns[idx]))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                let delete_sql = format!("DELETE FROM \"{mat_name}\" WHERE {where_pk}");
                tx.prepare_cached(&delete_sql)?
                    .execute(params_from_iter(pk_vals))?;
            }
        }
    }
    Ok(touched_tables)
}
