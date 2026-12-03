use crate::sub_matcher::{RowPredicate, SingleTableMatcher};
use fallible_iterator::FallibleIterator;
use rusqlite::types::Value;
use sqlite3_parser::ast::{
    Cmd, Expr, Literal, OneSelect, Operator, QualifiedName, ResultColumn, Select, SelectBody,
    SelectTable, Stmt, UnaryOperator,
};
use sqlite3_parser::lexer::sql::Parser;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct TableLayout {
    pub name: Arc<str>,
    pub columns: Vec<String>,
    pub pk_indices: Vec<usize>,
}

impl TableLayout {
    pub fn column_index(&self, col_name: &str) -> Option<usize> {
        let target = col_name.trim_matches('"').trim_matches('`');
        self.columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case(target))
    }
}

pub struct CompiledSubPlan {
    pub table: Arc<str>,
    pub pk_indices: Vec<usize>,
    pub projected_indices: Vec<usize>,
    pub predicate: Arc<dyn RowPredicate>,
}

impl CompiledSubPlan {
    pub fn into_matcher(self, initial_snapshot: Vec<Vec<Value>>) -> SingleTableMatcher {
        SingleTableMatcher::new(
            self.table,
            self.pk_indices,
            self.projected_indices,
            self.predicate,
            initial_snapshot,
        )
    }
}

pub fn try_compile_single_table(
    sql: &str,
    schemas: &HashMap<String, TableLayout>,
) -> Result<Option<CompiledSubPlan>, String> {
    let mut parser = Parser::new(sql.as_bytes());
    let cmd = parser
        .next()
        .map_err(|e| format!("SQL parse error: {e}"))?
        .ok_or_else(|| "Empty SQL statement".to_string())?;

    if parser
        .next()
        .map_err(|e| format!("SQL parse error: {e}"))?
        .is_some()
    {
        return Ok(None);
    }

    let select = match cmd {
        Cmd::Stmt(Stmt::Select(s)) => s,
        _ => return Ok(None),
    };

    compile_select(&select, schemas)
}

fn compile_select(
    select: &Select,
    schemas: &HashMap<String, TableLayout>,
) -> Result<Option<CompiledSubPlan>, String> {
    let has_compounds = select
        .body
        .compounds
        .as_ref()
        .is_some_and(|c| !c.is_empty());
    if select.with.is_some() || has_compounds {
        return Ok(None);
    }

    let SelectBody { select: one, .. } = &select.body;
    let (distinctness, columns, from, where_clause, group_by, window_clause) = match one {
        OneSelect::Select {
            distinctness,
            columns,
            from,
            where_clause,
            group_by,
            window_clause,
        } => (
            distinctness,
            columns,
            from,
            where_clause,
            group_by,
            window_clause,
        ),
        OneSelect::Values(_) => return Ok(None),
    };

    if distinctness.is_some() || group_by.is_some() || window_clause.is_some() {
        return Ok(None);
    }

    let from = match from {
        Some(f) if f.joins.as_ref().is_none_or(|j| j.is_empty()) => f,
        _ => return Ok(None),
    };

    let table_name = match from.select.as_deref() {
        Some(SelectTable::Table(QualifiedName { name, .. }, _, _)) => {
            name.0.trim_matches('"').trim_matches('`').to_lowercase()
        }
        _ => return Ok(None),
    };

    let layout = match schemas.get(&table_name) {
        Some(l) => l,
        None => return Ok(None),
    };

    let mut projected_indices = Vec::new();
    for col in columns {
        match col {
            ResultColumn::Star => {
                projected_indices.extend(0..layout.columns.len());
            }
            ResultColumn::TableStar(tbl) => {
                let tbl_clean = tbl.0.trim_matches('"').trim_matches('`');
                if !tbl_clean.eq_ignore_ascii_case(&layout.name) {
                    return Ok(None);
                }
                projected_indices.extend(0..layout.columns.len());
            }
            ResultColumn::Expr(expr, _) => match resolve_column_idx(expr, layout) {
                Some(idx) => projected_indices.push(idx),
                None => return Ok(None),
            },
        }
    }

    let predicate: Arc<dyn RowPredicate> = match where_clause {
        None => Arc::new(CompiledExpr::AlwaysTrue),
        Some(expr) => match compile_expr(expr, layout) {
            Some(compiled) => Arc::new(compiled),
            None => return Ok(None),
        },
    };

    Ok(Some(CompiledSubPlan {
        table: layout.name.clone(),
        pk_indices: layout.pk_indices.clone(),
        projected_indices,
        predicate,
    }))
}

#[derive(Debug, Clone)]
enum CompiledExpr {
    AlwaysTrue,
    Column(usize),
    Const(Value),
    Not(Box<CompiledExpr>),
    IsNull(Box<CompiledExpr>, bool),
    And(Box<CompiledExpr>, Box<CompiledExpr>),
    Or(Box<CompiledExpr>, Box<CompiledExpr>),
    Cmp {
        op: CmpOp,
        left: Box<CompiledExpr>,
        right: Box<CompiledExpr>,
    },
    InList {
        expr: Box<CompiledExpr>,
        list: Vec<CompiledExpr>,
        negated: bool,
    },
}

#[derive(Debug, Clone, Copy)]
enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl RowPredicate for CompiledExpr {
    fn eval(&self, row: &[Value]) -> bool {
        self.eval_bool(row).unwrap_or(false)
    }
}

impl CompiledExpr {
    fn eval_value<'a>(&'a self, row: &'a [Value]) -> Option<&'a Value> {
        match self {
            CompiledExpr::Column(idx) => row.get(*idx),
            CompiledExpr::Const(val) => Some(val),
            _ => None,
        }
    }

    fn eval_bool(&self, row: &[Value]) -> Option<bool> {
        match self {
            CompiledExpr::AlwaysTrue => Some(true),
            CompiledExpr::Column(idx) => match row.get(*idx) {
                Some(Value::Integer(i)) => Some(*i != 0),
                Some(Value::Real(f)) => Some(*f != 0.0),
                _ => None,
            },
            CompiledExpr::Const(val) => match val {
                Value::Integer(i) => Some(*i != 0),
                Value::Real(f) => Some(*f != 0.0),
                _ => None,
            },
            CompiledExpr::Not(inner) => inner.eval_bool(row).map(|b| !b),
            CompiledExpr::IsNull(inner, negated) => {
                let is_null = matches!(inner.eval_value(row), None | Some(Value::Null));
                Some(if *negated { !is_null } else { is_null })
            }
            CompiledExpr::And(lhs, rhs) => {
                let l = lhs.eval_bool(row);
                let r = rhs.eval_bool(row);
                match (l, r) {
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                }
            }
            CompiledExpr::Or(lhs, rhs) => {
                let l = lhs.eval_bool(row);
                let r = rhs.eval_bool(row);
                match (l, r) {
                    (Some(true), _) | (_, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    _ => None,
                }
            }
            CompiledExpr::Cmp { op, left, right } => {
                let l = left.eval_value(row)?;
                let r = right.eval_value(row)?;
                if matches!(l, Value::Null) || matches!(r, Value::Null) {
                    return None;
                }
                let ord = compare_sqlite_values(l, r)?;
                Some(match op {
                    CmpOp::Eq => ord == Ordering::Equal,
                    CmpOp::Ne => ord != Ordering::Equal,
                    CmpOp::Lt => ord == Ordering::Less,
                    CmpOp::Le => ord != Ordering::Greater,
                    CmpOp::Gt => ord == Ordering::Greater,
                    CmpOp::Ge => ord != Ordering::Less,
                })
            }
            CompiledExpr::InList {
                expr,
                list,
                negated,
            } => {
                let target = expr.eval_value(row)?;
                if matches!(target, Value::Null) {
                    return None;
                }
                let mut saw_null = false;
                for item in list {
                    match item.eval_value(row) {
                        None | Some(Value::Null) => saw_null = true,
                        Some(candidate) => {
                            if compare_sqlite_values(target, candidate) == Some(Ordering::Equal) {
                                return Some(!negated);
                            }
                        }
                    }
                }
                if saw_null {
                    None
                } else {
                    Some(*negated)
                }
            }
        }
    }
}

fn compare_sqlite_values(a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (Value::Integer(x), Value::Integer(y)) => Some(x.cmp(y)),
        (Value::Real(x), Value::Real(y)) => x.partial_cmp(y),
        (Value::Integer(x), Value::Real(y)) => (*x as f64).partial_cmp(y),
        (Value::Real(x), Value::Integer(y)) => x.partial_cmp(&(*y as f64)),
        (Value::Text(x), Value::Text(y)) => Some(x.cmp(y)),
        (Value::Blob(x), Value::Blob(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

fn resolve_column_idx(expr: &Expr, layout: &TableLayout) -> Option<usize> {
    match expr {
        Expr::Id(name) => layout.column_index(&name.0),
        Expr::Qualified(tbl, col) => {
            let tbl_clean = tbl.0.trim_matches('"').trim_matches('`');
            if tbl_clean.eq_ignore_ascii_case(&layout.name) {
                layout.column_index(&col.0)
            } else {
                None
            }
        }
        Expr::Parenthesized(inner) if inner.len() == 1 => resolve_column_idx(&inner[0], layout),
        _ => None,
    }
}

fn compile_expr(expr: &Expr, layout: &TableLayout) -> Option<CompiledExpr> {
    match expr {
        Expr::Parenthesized(inner) if inner.len() == 1 => compile_expr(&inner[0], layout),
        Expr::Id(_) | Expr::Qualified(_, _) => {
            resolve_column_idx(expr, layout).map(CompiledExpr::Column)
        }
        Expr::Literal(lit) => compile_literal(lit).map(CompiledExpr::Const),
        Expr::Unary(UnaryOperator::Not, inner) => {
            compile_expr(inner, layout).map(|e| CompiledExpr::Not(Box::new(e)))
        }
        Expr::Unary(UnaryOperator::Negative, inner) => match inner.as_ref() {
            Expr::Literal(Literal::Numeric(num)) => {
                if let Ok(i) = num.parse::<i64>() {
                    Some(CompiledExpr::Const(Value::Integer(-i)))
                } else if let Ok(f) = num.parse::<f64>() {
                    Some(CompiledExpr::Const(Value::Real(-f)))
                } else {
                    None
                }
            }
            _ => None,
        },
        Expr::IsNull(inner) => {
            compile_expr(inner, layout).map(|e| CompiledExpr::IsNull(Box::new(e), false))
        }
        Expr::NotNull(inner) => {
            compile_expr(inner, layout).map(|e| CompiledExpr::IsNull(Box::new(e), true))
        }
        Expr::Binary(lhs, op, rhs) => {
            let l = compile_expr(lhs, layout)?;
            let r = compile_expr(rhs, layout)?;
            match op {
                Operator::And => Some(CompiledExpr::And(Box::new(l), Box::new(r))),
                Operator::Or => Some(CompiledExpr::Or(Box::new(l), Box::new(r))),
                Operator::Equals => Some(CompiledExpr::Cmp {
                    op: CmpOp::Eq,
                    left: Box::new(l),
                    right: Box::new(r),
                }),
                Operator::NotEquals => Some(CompiledExpr::Cmp {
                    op: CmpOp::Ne,
                    left: Box::new(l),
                    right: Box::new(r),
                }),
                Operator::Less => Some(CompiledExpr::Cmp {
                    op: CmpOp::Lt,
                    left: Box::new(l),
                    right: Box::new(r),
                }),
                Operator::LessEquals => Some(CompiledExpr::Cmp {
                    op: CmpOp::Le,
                    left: Box::new(l),
                    right: Box::new(r),
                }),
                Operator::Greater => Some(CompiledExpr::Cmp {
                    op: CmpOp::Gt,
                    left: Box::new(l),
                    right: Box::new(r),
                }),
                Operator::GreaterEquals => Some(CompiledExpr::Cmp {
                    op: CmpOp::Ge,
                    left: Box::new(l),
                    right: Box::new(r),
                }),
                _ => None,
            }
        }
        Expr::InList {
            lhs,
            not,
            rhs: Some(items),
        } => {
            let target = compile_expr(lhs, layout)?;
            let mut compiled_items = Vec::with_capacity(items.len());
            for item in items {
                compiled_items.push(compile_expr(item, layout)?);
            }
            Some(CompiledExpr::InList {
                expr: Box::new(target),
                list: compiled_items,
                negated: *not,
            })
        }
        _ => None,
    }
}

fn compile_literal(lit: &Literal) -> Option<Value> {
    match lit {
        Literal::Null => Some(Value::Null),
        Literal::Keyword(kw) if kw.eq_ignore_ascii_case("TRUE") => Some(Value::Integer(1)),
        Literal::Keyword(kw) if kw.eq_ignore_ascii_case("FALSE") => Some(Value::Integer(0)),
        Literal::Numeric(num) => {
            if let Ok(i) = num.parse::<i64>() {
                Some(Value::Integer(i))
            } else if let Ok(f) = num.parse::<f64>() {
                Some(Value::Real(f))
            } else {
                None
            }
        }
        Literal::String(s) => {
            let unquoted = s
                .strip_prefix('\'')
                .and_then(|rest| rest.strip_suffix('\''))
                .unwrap_or(s)
                .replace("''", "'");
            Some(Value::Text(unquoted))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_schemas() -> HashMap<String, TableLayout> {
        let mut map = HashMap::new();
        map.insert(
            "orders".to_string(),
            TableLayout {
                name: Arc::from("orders"),
                columns: vec![
                    "id".to_string(),
                    "region".to_string(),
                    "status".to_string(),
                    "amount".to_string(),
                ],
                pk_indices: vec![0],
            },
        );
        map
    }
    #[test]
    fn test_compile_simple_where_and_in_list() {
        let schemas = sample_schemas();
        let sql = "SELECT id, amount FROM orders WHERE region = 'eu' AND status IN ('paid', 'shipped') AND amount >= 100";
        let plan = try_compile_single_table(sql, &schemas)
            .expect("valid SQL")
            .expect("eligible for fast path");
        assert_eq!(plan.projected_indices, vec![0, 3]);
        let matching_row = vec![
            Value::Integer(42),
            Value::Text("eu".into()),
            Value::Text("paid".into()),
            Value::Integer(150),
        ];
        let low_amount_row = vec![
            Value::Integer(43),
            Value::Text("eu".into()),
            Value::Text("paid".into()),
            Value::Integer(50),
        ];
        let null_region_row = vec![
            Value::Integer(44),
            Value::Null,
            Value::Text("paid".into()),
            Value::Integer(200),
        ];
        assert!(plan.predicate.eval(&matching_row));
        assert!(!plan.predicate.eval(&low_amount_row));
        assert!(!plan.predicate.eval(&null_region_row));
    }
    #[test]
    fn test_complex_queries_fallback_gracefully() {
        let schemas = sample_schemas();
        let join_sql = "SELECT o.id FROM orders o JOIN users u ON o.id = u.id";
        assert!(try_compile_single_table(join_sql, &schemas)
            .unwrap()
            .is_none());
        let group_sql = "SELECT region, COUNT(*) FROM orders GROUP BY region";
        assert!(try_compile_single_table(group_sql, &schemas)
            .unwrap()
            .is_none());
    }
}
