use corro_types::agent::Agent;
use corro_types::delta::{TxDelta, TxSession};
use rusqlite::Connection;
use std::sync::Arc;
use tracing::warn;

pub fn maybe_start_session(agent: &Agent, conn: &Connection) -> Option<TxSession> {
    if agent.tx_deltas().receiver_count() == 0 {
        return None;
    }

    let table_names: Vec<String> = {
        let schema = agent.schema().read();
        schema
            .tables
            .keys()
            .filter(|name| !name.starts_with("__corro") && !name.starts_with("sqlite_"))
            .cloned()
            .collect()
    };

    if table_names.is_empty() {
        return None;
    }

    let refs: Vec<&str> = table_names.iter().map(String::as_str).collect();
    match TxSession::start(conn, &refs) {
        Ok(session) => Some(session),
        Err(e) => {
            warn!("failed to start sqlite session for delta capture: {e}");
            None
        }
    }
}

pub fn maybe_extract_delta(session: Option<&mut TxSession>, tx_id: u64) -> Option<TxDelta> {
    let session = session?;
    match session.extract_delta(tx_id) {
        Ok(delta) if !delta.changes.is_empty() => Some(delta),
        Ok(_) => None,
        Err(e) => {
            warn!("failed to extract sqlite session delta: {e}");
            None
        }
    }
}

pub fn publish_delta(agent: &Agent, delta: Option<TxDelta>) {
    if let Some(delta) = delta {
        let _ = agent.tx_deltas().send(Arc::new(delta));
    }
}
