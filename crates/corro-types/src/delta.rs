use rusqlite::types::Value;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct TxDelta {
    /// Transaction sequence number or monotonic identifier in the main DB.
    pub tx_seq: u64,
    pub changes: Vec<RowDelta>,
}

#[derive(Debug, Clone)]
pub struct RowDelta {
    pub table: Arc<str>,
    pub op: DeltaOp,
}

#[derive(Debug, Clone)]
pub enum DeltaOp {
    Insert {
        /// Full column values of the newly inserted row, indexed by column position.
        new_values: Vec<Value>,
    },
    Update {
        /// Previous column values (`Some` only for primary key and modified columns).
        old_values: Vec<Option<Value>>,
        /// Updated column values (`Some` only for modified columns).
        new_values: Vec<Option<Value>>,
    },
    Delete {
        /// Full column values of the deleted row (including primary key and prior values).
        old_values: Vec<Value>,
    },
}

use rusqlite::{
    fallible_streaming_iterator::FallibleStreamingIterator,
    hooks::Action,
    session::{ChangesetIter, Session},
    types::ValueRef,
    Connection,
};
use std::io::Read;

pub struct TxSession {
    session: Session<'static>,
}

impl TxSession {
    /// Starts an SQLite session attached exclusively to user-defined application tables.
    /// Caller must ensure `TxSession` is dropped before the underlying `Connection` / `Transaction` commits or closes.
    pub fn start(conn: &Connection, user_tables: &[&str]) -> rusqlite::Result<Self> {
        let mut session =
            unsafe { std::mem::transmute::<Session<'_>, Session<'static>>(Session::new(conn)?) };
        for table in user_tables {
            session.attach(Some(*table))?;
        }
        Ok(Self { session })
    }

    /// Extracts and decodes the binary changeset into structured `TxDelta` records.
    pub fn extract_delta(&mut self, tx_seq: u64) -> rusqlite::Result<TxDelta> {
        let mut buf = Vec::new();
        self.session.changeset_strm(&mut buf)?;

        let mut slice = buf.as_slice();
        let reader: &mut dyn Read = &mut slice;
        let mut iter = ChangesetIter::start_strm(&reader)?;

        let mut changes = Vec::new();
        while let Some(item) = iter.next()? {
            let header = item.op()?;
            let table: Arc<str> = Arc::from(header.table_name());
            let col_count = header.number_of_columns() as usize;

            match header.code() {
                Action::SQLITE_INSERT => {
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
                Action::SQLITE_DELETE => {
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
                _ => {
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
