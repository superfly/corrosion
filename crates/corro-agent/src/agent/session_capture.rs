pub use corro_types::delta::{DeltaOp, RowDelta, TxDelta};
use rusqlite::{
    session::{ChangesetIter, OperationType, Session},
    types::{Value, ValueRef},
    Connection,
};
use std::sync::Arc;

pub struct TxSession<'conn> {
    session: Session<'conn>,
}

impl<'conn> TxSession<'conn> {
    /// Starts an SQLite session attached exclusively to user-defined application tables.
    /// Internal `__corro_*` and `*__crsql_*` tables are excluded to avoid replication noise.
    pub fn start(conn: &'conn Connection, user_tables: &[&str]) -> rusqlite::Result<Self> {
        let mut session = Session::new(conn)?;
        for table in user_tables {
            session.attach(Some(table))?;
        }
        Ok(Self { session })
    }

    /// Extracts and decodes the binary changeset into structured `TxDelta` records
    /// right before committing the underlying transaction.
    pub fn extract_delta(&mut self, tx_seq: u64) -> rusqlite::Result<TxDelta> {
        let mut buf = Vec::new();
        self.session.changeset_strm(&mut buf)?;

        let mut changes = Vec::new();
        let mut iter = ChangesetIter::start_strm(&mut buf.as_slice())?;

        while let Some(item) = iter.next()? {
            let header = item.op()?;
            let table: Arc<str> = Arc::from(header.table_name());
            let col_count = header.column_count();

            match header.operation_type() {
                OperationType::Insert => {
                    let mut new_values = Vec::with_capacity(col_count);
                    for i in 0..col_count {
                        let val = item.new_value(i).map(to_owned_value).unwrap_or(Value::Null);
                        new_values.push(val);
                    }
                    changes.push(RowDelta {
                        table,
                        op: DeltaOp::Insert { new_values },
                    });
                }
                OperationType::Delete => {
                    let mut old_values = Vec::with_capacity(col_count);
                    for i in 0..col_count {
                        let val = item.old_value(i).map(to_owned_value).unwrap_or(Value::Null);
                        old_values.push(val);
                    }
                    changes.push(RowDelta {
                        table,
                        op: DeltaOp::Delete { old_values },
                    });
                }
                OperationType::Update => {
                    let mut old_values = Vec::with_capacity(col_count);
                    let mut new_values = Vec::with_capacity(col_count);
                    for i in 0..col_count {
                        old_values.push(item.old_value(i).ok().map(to_owned_value));
                        new_values.push(item.new_value(i).ok().map(to_owned_value));
                    }
                    changes.push(RowDelta {
                        table,
                        op: DeltaOp::Update {
                            old_values,
                            new_values,
                        },
                    });
                }
            }
        }

        Ok(TxDelta { tx_seq, changes })
    }
}

#[inline]
fn to_owned_value(v: ValueRef<'_>) -> Value {
    match v {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) => Value::Integer(i),
        ValueRef::Real(f) => Value::Real(f),
        ValueRef::Text(t) => Value::Text(String::from_utf8_lossy(t).into_owned()),
        ValueRef::Blob(b) => Value::Blob(b.to_vec()),
    }
}
