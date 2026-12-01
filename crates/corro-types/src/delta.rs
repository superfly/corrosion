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
