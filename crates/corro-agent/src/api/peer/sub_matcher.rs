use corro_types::delta::{DeltaOp, RowDelta, TxDelta};
use rusqlite::types::Value;
use std::collections::HashMap;
use std::sync::Arc;

pub type PrimaryKey = Vec<Value>;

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
/// Eliminates per-subscription SQLite DBs and main-DB reconciliation queries.
pub struct SingleTableMatcher {
    table: Arc<str>,
    pk_indices: Vec<usize>,
    projected_indices: Vec<usize>,
    predicate: Arc<dyn RowPredicate>,
    /// Tracks only rows that currently match the subscription predicate.
    matched_rows: HashMap<PrimaryKey, Vec<Value>>,
}

impl SingleTableMatcher {
    pub fn new(
        table: Arc<str>,
        pk_indices: Vec<usize>,
        projected_indices: Vec<usize>,
        predicate: Arc<dyn RowPredicate>,
        initial_snapshot: Vec<Vec<Value>>,
    ) -> Self {
        let mut matched_rows = HashMap::with_capacity(initial_snapshot.len());
        for row in initial_snapshot {
            if predicate.eval(&row) {
                let pk = Self::extract_pk(&pk_indices, &row);
                matched_rows.insert(pk, row);
            }
        }

        Self {
            table,
            pk_indices,
            projected_indices,
            predicate,
            matched_rows,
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

    /// Merges two consecutive events for the same primary key within a single transaction.
    fn coalesce_events(first: SubEvent, second: SubEvent) -> Option<SubEvent> {
        match (first, second) {
            // Inserted and then updated in the same tx -> net New with latest projection.
            (SubEvent::New { pk, .. }, SubEvent::Update { projected, .. }) => {
                Some(SubEvent::New { pk, projected })
            }
            // Inserted and then deleted in the same tx -> no-op for the subscriber.
            (SubEvent::New { .. }, SubEvent::Remove { .. }) => None,
            // Updated multiple times in the same tx -> net Update with latest projection.
            (SubEvent::Update { pk, .. }, SubEvent::Update { projected, .. }) => {
                Some(SubEvent::Update { pk, projected })
            }
            // Updated and then deleted in the same tx -> net Remove with the original projection.
            (SubEvent::Update { pk, projected }, SubEvent::Remove { .. }) => {
                Some(SubEvent::Remove { pk, projected })
            }
            // Deleted and re-inserted (e.g., INSERT OR REPLACE) -> net Update with new projection.
            (SubEvent::Remove { pk, .. }, SubEvent::New { projected, .. }) => {
                Some(SubEvent::Update { pk, projected })
            }
            // Fallback for unexpected sequences: keep the latest event.
            (_, latest) => Some(latest),
        }
    }

    /// Processes a single row delta and emits a `SubEvent` if the subscription state changes.
    pub fn apply_delta(&mut self, delta: &RowDelta) -> Option<SubEvent> {
        if delta.table != self.table {
            return None;
        }

        match &delta.op {
            DeltaOp::Insert { new_values } => {
                if self.predicate.eval(new_values) {
                    let pk = Self::extract_pk(&self.pk_indices, new_values);
                    let projected = self.project(new_values);
                    let is_existing = self
                        .matched_rows
                        .insert(pk.clone(), new_values.clone())
                        .is_some();
                    if is_existing {
                        Some(SubEvent::Update { pk, projected })
                    } else {
                        Some(SubEvent::New { pk, projected })
                    }
                } else {
                    None
                }
            }

            DeltaOp::Delete { old_values } => {
                let pk = Self::extract_pk(&self.pk_indices, old_values);
                if let Some(prev_row) = self.matched_rows.remove(&pk) {
                    let projected = self.project(&prev_row);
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
                let prev_row = self.matched_rows.get(&pk);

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

                let was_matched = prev_row.is_some();
                let now_matches = self.predicate.eval(&merged_row);

                match (was_matched, now_matches) {
                    (false, true) => {
                        let projected = self.project(&merged_row);
                        self.matched_rows.insert(pk.clone(), merged_row);
                        Some(SubEvent::New { pk, projected })
                    }
                    (true, true) => {
                        let projected = self.project(&merged_row);
                        self.matched_rows.insert(pk.clone(), merged_row);
                        Some(SubEvent::Update { pk, projected })
                    }
                    (true, false) => {
                        let removed = self.matched_rows.remove(&pk).unwrap();
                        let projected = self.project(&removed);
                        Some(SubEvent::Remove { pk, projected })
                    }
                    (false, false) => None,
                }
            }
        }
    }

    #[inline]
    fn extract_pk(pk_indices: &[usize], row: &[Value]) -> PrimaryKey {
        pk_indices.iter().map(|&idx| row[idx].clone()).collect()
    }

    #[inline]
    fn extract_pk_from_partial(pk_indices: &[usize], partial_old: &[Option<Value>]) -> PrimaryKey {
        pk_indices
            .iter()
            .map(|&idx| partial_old[idx].clone().unwrap_or(Value::Null))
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
    use crate::agent::session_capture::TxSession;
    use rusqlite::Connection;

    /// Predicate matching rows where column index 2 (`status`) == `"active"`.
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
            vec![0],    // PK: id
            vec![0, 1], // SELECT id, name
            Arc::new(ActiveStatusPredicate),
            vec![],
        );

        // Tx 1: Insert matching row, non-matching row, and internal table noise.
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
        let events_1 = matcher.apply_tx_delta(δ_1);
        assert_eq!(
            events_1,
            vec![SubEvent::New {
                pk: vec![Value::Integer(1)],
                projected: vec![Value::Integer(1), Value::Text("Alice".into())],
            }]
        );
        // Tx 2: Partial UPDATE on Alice (status untouched) + transition Bob to active.
        let delta_2 = {
            let mut session = TxSession::start(&conn, &["users"])?;
            conn.execute("UPDATE users SET name = 'Alice Cooper' WHERE id = 1", [])?;
            conn.execute("UPDATE users SET status = 'active' WHERE id = 2", [])?;
            session.extract_delta(2)?
        };
        let events_2 = matcher.apply_tx_delta(δ_2);
        assert_eq!(
            events_2,
            vec![
                SubEvent::Update {
                    pk: vec![Value::Integer(1)],
                    projected: vec![Value::Integer(1), Value::Text("Alice Cooper".into())],
                },
                SubEvent::New {
                    pk: vec![Value::Integer(2)],
                    projected: vec![Value::Integer(2), Value::Text("Bob".into())],
                },
            ]
        );
        // Tx 3: Delete Alice (verifies full PK + row recovery without tombstone lookup table).
        let delta_3 = {
            let mut session = TxSession::start(&conn, &["users"])?;
            conn.execute("DELETE FROM users WHERE id = 1", [])?;
            session.extract_delta(3)?
        };
        let events_3 = matcher.apply_tx_delta(δ_3);
        assert_eq!(
            events_3,
            vec![SubEvent::Remove {
                pk: vec![Value::Integer(1)],
                projected: vec![Value::Integer(1), Value::Text("Alice Cooper".into())],
            }]
        );
        // Tx 4: Coalescing test (INSERT + UPDATE + DELETE in same tx -> net no-op;
        // INSERT + UPDATE -> single net New).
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
        let events_4 = matcher.apply_tx_delta(δ_4);
        assert_eq!(
            events_4,
            vec![SubEvent::New {
                pk: vec![Value::Integer(4)],
                projected: vec![Value::Integer(4), Value::Text("Charlie Brown".into())],
            }]
        );
        Ok(())
    }
}
