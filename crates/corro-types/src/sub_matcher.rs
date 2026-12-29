use crate::delta::{DeltaOp, RowDelta, TxDelta};
use rusqlite::types::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Hashable representation of SQLite `Value` suitable for `HashMap` primary keys.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum KeyValue {
    Null,
    Integer(i64),
    RealBits(u64),
    Text(String),
    Blob(Vec<u8>),
}

impl From<&Value> for KeyValue {
    fn from(v: &Value) -> Self {
        match v {
            Value::Null => KeyValue::Null,
            Value::Integer(i) => KeyValue::Integer(*i),
            Value::Real(f) => KeyValue::RealBits(f.to_bits()),
            Value::Text(s) => KeyValue::Text(s.clone()),
            Value::Blob(b) => KeyValue::Blob(b.clone()),
        }
    }
}

pub type PrimaryKey = Vec<KeyValue>;

#[derive(Debug, Clone, PartialEq)]
pub enum SubEvent {
    New {
        pk: PrimaryKey,
        projected: Vec<Value>,
    },
    Update {
        pk: PrimaryKey,
        projected: Vec<Value>,
    },
    Remove {
        pk: PrimaryKey,
        projected: Vec<Value>,
    },
}

/// Evaluates a compiled `WHERE` predicate against a full row image.
pub trait RowPredicate: Send + Sync {
    fn eval(&self, row: &[Value]) -> bool;
}

/// Fast-path in-memory subscription matcher for single-table queries.
/// Maintains full row state from session deltas so partial `UPDATE`s never hit the main DB.
pub struct SingleTableMatcher {
    table: Arc<str>,
    pk_indices: Vec<usize>,
    projected_indices: Vec<usize>,
    predicate: Arc<dyn RowPredicate>,
    /// Full row image for all rows in the monitored table, updated incrementally from session deltas.
    known_rows: HashMap<PrimaryKey, Vec<Value>>,
    /// Set of primary keys currently matching this subscription's predicate.
    matched_pks: HashSet<PrimaryKey>,
}

impl SingleTableMatcher {
    pub fn new(
        table: Arc<str>,
        pk_indices: Vec<usize>,
        projected_indices: Vec<usize>,
        predicate: Arc<dyn RowPredicate>,
        initial_snapshot: Vec<Vec<Value>>,
    ) -> Self {
        let mut known_rows = HashMap::with_capacity(initial_snapshot.len());
        let mut matched_pks = HashSet::new();

        for row in initial_snapshot {
            let pk = Self::extract_pk(&pk_indices, &row);
            if predicate.eval(&row) {
                matched_pks.insert(pk.clone());
            }
            known_rows.insert(pk, row);
        }

        Self {
            table,
            pk_indices,
            projected_indices,
            predicate,
            known_rows,
            matched_pks,
        }
    }

    /// Processes an entire transaction delta and coalesces multiple operations
    /// affecting the same primary key within the same transaction boundary.
    pub fn apply_tx_delta(&mut self, tx_delta: &TxDelta) -> Vec<SubEvent> {
        let mut coalesced: HashMap<PrimaryKey, SubEvent> = HashMap::new();
        let mut order: Vec<PrimaryKey> = Vec::new();

        for row_delta in &tx_delta.changes {
            if let Some(event) = self.apply_delta(row_delta) {
                let pk = match &event {
                    SubEvent::New { pk, .. }
                    | SubEvent::Update { pk, .. }
                    | SubEvent::Remove { pk, .. } => pk.clone(),
                };

                match coalesced.remove(&pk) {
                    None => {
                        order.push(pk.clone());
                        coalesced.insert(pk, event);
                    }
                    Some(prev_event) => {
                        if let Some(merged) = Self::coalesce_events(prev_event, event) {
                            coalesced.insert(pk, merged);
                        }
                    }
                }
            }
        }

        order
            .into_iter()
            .filter_map(|pk| coalesced.remove(&pk))
            .collect()
    }

    fn coalesce_events(first: SubEvent, second: SubEvent) -> Option<SubEvent> {
        match (first, second) {
            (SubEvent::New { pk, .. }, SubEvent::Update { projected, .. }) => {
                Some(SubEvent::New { pk, projected })
            }
            (SubEvent::New { .. }, SubEvent::Remove { .. }) => None,
            (SubEvent::Update { pk, .. }, SubEvent::Update { projected, .. }) => {
                Some(SubEvent::Update { pk, projected })
            }
            (SubEvent::Update { pk, projected }, SubEvent::Remove { .. }) => {
                Some(SubEvent::Remove { pk, projected })
            }
            (SubEvent::Remove { pk, .. }, SubEvent::New { projected, .. }) => {
                Some(SubEvent::Update { pk, projected })
            }
            (_, latest) => Some(latest),
        }
    }

    pub fn apply_delta(&mut self, delta: &RowDelta) -> Option<SubEvent> {
        if delta.table != self.table {
            return None;
        }

        match &delta.op {
            DeltaOp::Insert { new_values } => {
                let pk = Self::extract_pk(&self.pk_indices, new_values);
                self.known_rows.insert(pk.clone(), new_values.clone());

                if self.predicate.eval(new_values) {
                    let projected = self.project(new_values);
                    let was_matched = !self.matched_pks.insert(pk.clone());
                    if was_matched {
                        Some(SubEvent::Update { pk, projected })
                    } else {
                        Some(SubEvent::New { pk, projected })
                    }
                } else if self.matched_pks.remove(&pk) {
                    let projected = self.project(new_values);
                    Some(SubEvent::Remove { pk, projected })
                } else {
                    None
                }
            }

            DeltaOp::Delete { old_values } => {
                let pk = Self::extract_pk(&self.pk_indices, old_values);
                let prev_row = self.known_rows.remove(&pk);
                if self.matched_pks.remove(&pk) {
                    let row_for_proj = prev_row.as_deref().unwrap_or(old_values.as_slice());
                    let projected = self.project(row_for_proj);
                    Some(SubEvent::Remove { pk, projected })
                } else {
                    None
                }
            }

            DeltaOp::Update {
                old_values,
                new_values,
            } => {
                let pk = Self::extract_pk_from_partial(&self.pk_indices, old_values);
                let prev_row = self.known_rows.get(&pk);

                let col_count = new_values.len();
                let mut merged_row = Vec::with_capacity(col_count);
                for i in 0..col_count {
                    let val = new_values[i]
                        .clone()
                        .or_else(|| prev_row.and_then(|r| r.get(i).cloned()))
                        .or_else(|| old_values[i].clone())
                        .unwrap_or(Value::Null);
                    merged_row.push(val);
                }

                let was_matched = self.matched_pks.contains(&pk);
                let now_matches = self.predicate.eval(&merged_row);

                let event = match (was_matched, now_matches) {
                    (false, true) => {
                        self.matched_pks.insert(pk.clone());
                        let projected = self.project(&merged_row);
                        Some(SubEvent::New {
                            pk: pk.clone(),
                            projected,
                        })
                    }
                    (true, true) => {
                        let projected = self.project(&merged_row);
                        let prev_projected = prev_row.map(|r| self.project(r));
                        if prev_projected.as_ref() == Some(&projected) {
                            None
                        } else {
                            Some(SubEvent::Update {
                                pk: pk.clone(),
                                projected,
                            })
                        }
                    }
                    (true, false) => {
                        self.matched_pks.remove(&pk);
                        let removed_ref =
                            prev_row.map(Vec::as_slice).unwrap_or(merged_row.as_slice());
                        let projected = self.project(removed_ref);
                        Some(SubEvent::Remove {
                            pk: pk.clone(),
                            projected,
                        })
                    }
                    (false, false) => None,
                };

                self.known_rows.insert(pk, merged_row);
                event
            }
        }
    }

    #[inline]
    fn extract_pk(pk_indices: &[usize], row: &[Value]) -> PrimaryKey {
        pk_indices
            .iter()
            .map(|&idx| KeyValue::from(&row[idx]))
            .collect()
    }

    #[inline]
    fn extract_pk_from_partial(pk_indices: &[usize], partial_old: &[Option<Value>]) -> PrimaryKey {
        pk_indices
            .iter()
            .map(|&idx| {
                partial_old[idx]
                    .as_ref()
                    .map(KeyValue::from)
                    .unwrap_or(KeyValue::Null)
            })
            .collect()
    }

    #[inline]
    fn project(&self, row: &[Value]) -> Vec<Value> {
        self.projected_indices
            .iter()
            .map(|&idx| row[idx].clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::delta::TxSession;
    use rusqlite::Connection;

    struct ActiveStatusPredicate;

    impl RowPredicate for ActiveStatusPredicate {
        fn eval(&self, row: &[Value]) -> bool {
            matches!(row.get(2), Some(Value::Text(s)) if s == "active")
        }
    }

    #[test]
    fn test_session_capture_and_matcher_lifecycle() -> rusqlite::Result<()> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(
            "
            CREATE TABLE users (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                status TEXT NOT NULL
            );
            CREATE TABLE __corro_internal (
                k TEXT PRIMARY KEY,
                v TEXT
            );
            ",
        )?;

        let mut matcher = SingleTableMatcher::new(
            Arc::from("users"),
            vec![0],
            vec![0, 1],
            Arc::new(ActiveStatusPredicate),
            vec![],
        );

        let delta_1 = {
            let mut session = TxSession::start(&conn, &["users"])?;
            conn.execute(
                "INSERT INTO users (id, name, status) VALUES (1, 'Alice', 'active')",
                [],
            )?;
            conn.execute(
                "INSERT INTO users (id, name, status) VALUES (2, 'Bob', 'pending')",
                [],
            )?;
            conn.execute(
                "INSERT INTO __corro_internal (k, v) VALUES ('ignored', '1')",
                [],
            )?;
            session.extract_delta(1)?
        };

        let events_1 = matcher.apply_tx_delta(&delta_1);
        assert_eq!(
            events_1,
            vec![SubEvent::New {
                pk: vec![KeyValue::Integer(1)],
                projected: vec![Value::Integer(1), Value::Text("Alice".into())],
            }]
        );

        let delta_2 = {
            let mut session = TxSession::start(&conn, &["users"])?;
            conn.execute("UPDATE users SET name = 'Alice Cooper' WHERE id = 1", [])?;
            conn.execute("UPDATE users SET status = 'active' WHERE id = 2", [])?;
            session.extract_delta(2)?
        };

        let events_2 = matcher.apply_tx_delta(&delta_2);
        assert_eq!(
            events_2,
            vec![
                SubEvent::Update {
                    pk: vec![KeyValue::Integer(1)],
                    projected: vec![Value::Integer(1), Value::Text("Alice Cooper".into())],
                },
                SubEvent::New {
                    pk: vec![KeyValue::Integer(2)],
                    projected: vec![Value::Integer(2), Value::Text("Bob".into())],
                },
            ]
        );

        let delta_3 = {
            let mut session = TxSession::start(&conn, &["users"])?;
            conn.execute("DELETE FROM users WHERE id = 1", [])?;
            session.extract_delta(3)?
        };

        let events_3 = matcher.apply_tx_delta(&delta_3);
        assert_eq!(
            events_3,
            vec![SubEvent::Remove {
                pk: vec![KeyValue::Integer(1)],
                projected: vec![Value::Integer(1), Value::Text("Alice Cooper".into())],
            }]
        );

        let delta_4 = {
            let mut session = TxSession::start(&conn, &["users"])?;
            conn.execute(
                "INSERT INTO users (id, name, status) VALUES (3, 'Temp', 'active')",
                [],
            )?;
            conn.execute("DELETE FROM users WHERE id = 3", [])?;

            conn.execute(
                "INSERT INTO users (id, name, status) VALUES (4, 'Charlie', 'active')",
                [],
            )?;
            conn.execute("UPDATE users SET name = 'Charlie Brown' WHERE id = 4", [])?;
            session.extract_delta(4)?
        };

        let events_4 = matcher.apply_tx_delta(&delta_4);
        assert_eq!(
            events_4,
            vec![SubEvent::New {
                pk: vec![KeyValue::Integer(4)],
                projected: vec![Value::Integer(4), Value::Text("Charlie Brown".into())],
            }]
        );

        Ok(())
    }
}
