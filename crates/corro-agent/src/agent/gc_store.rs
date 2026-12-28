use std::collections::{BTreeMap, HashMap};

use corro_types::api::SqliteValue;
use corro_types::{
    actor::ActorId,
    base::CrsqlDbVersion,
    gc::{
        compute_row_leaf_hash, pk_bucket_id, GcEpoch, GcFrontier, GcHash, TableMerkleTree,
        MERKLE_BUCKET_COUNT,
    },
};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use speedy::{Readable, Writable};

#[derive(Debug, thiserror::Error)]
pub enum GcStoreError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("serialization error: {0}")]
    Speedy(#[from] speedy::Error),
    #[error("invalid epoch transition: expected {expected}, got {got}")]
    InvalidEpoch { expected: GcEpoch, got: GcEpoch },
    #[error("no matching pending proposal for epoch {0}")]
    MissingPendingProposal(GcEpoch),
    #[error("pending proposal expired at {expired_at} (now: {now})")]
    ProposalExpired { expired_at: i64, now: i64 },
    #[error("frontier hash mismatch on commit")]
    FrontierHashMismatch,
}

/// Loads the active `GcFrontier` from `__corro_gc_state`, initializing epoch 0 if absent.
pub fn load_or_init_frontier(tx: &Transaction) -> Result<GcFrontier, GcStoreError> {
    let row: Option<(u64, Vec<u8>)> = tx
        .query_row(
            "SELECT current_epoch, committed_frontier FROM __corro_gc_state WHERE id = 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;

    match row {
        Some((_epoch, blob)) => Ok(GcFrontier::read_from_buffer(&blob)?),
        None => {
            let empty = GcFrontier::default();
            let blob = empty.write_to_vec()?;
            let hash = empty.hash();
            tx.execute(
                "INSERT INTO __corro_gc_state (id, current_epoch, committed_frontier, committed_frontier_hash)
                 VALUES (1, 0, ?, ?)",
                params![blob, hash.as_slice()],
            )?;
            Ok(empty)
        }
    }
}

/// Persists a `PrepareGc` proposal lease into `__corro_gc_state`.
pub fn store_pending_proposal(
    tx: &Transaction,
    proposal: &GcFrontier,
    expires_at_unix: i64,
) -> Result<(), GcStoreError> {
    let current = load_or_init_frontier(tx)?;
    let expected = current.epoch + 1;
    if proposal.epoch != expected {
        return Err(GcStoreError::InvalidEpoch {
            expected,
            got: proposal.epoch,
        });
    }

    let blob = proposal.write_to_vec()?;
    tx.execute(
        "UPDATE __corro_gc_state
         SET pending_epoch = ?, pending_frontier = ?, pending_expires_at = ?
         WHERE id = 1",
        params![proposal.epoch, blob, expires_at_unix],
    )?;
    Ok(())
}

/// Atomically promotes a pending GC proposal to `committed_frontier` upon `CommitGc`.
pub fn commit_pending_proposal(
    tx: &Transaction,
    epoch: GcEpoch,
    expected_hash: &GcHash,
    now_unix: i64,
) -> Result<GcFrontier, GcStoreError> {
    let current = load_or_init_frontier(tx)?;
    if current.epoch == epoch && &current.hash() == expected_hash {
        // Idempotent retry
        return Ok(current);
    }

    type PendingLeaseRow = (Option<u64>, Option<Vec<u8>>, Option<i64>);
    let pending: Option<PendingLeaseRow> = tx
        .query_row(
            "SELECT pending_epoch, pending_frontier, pending_expires_at FROM __corro_gc_state WHERE id = 1",
            [],

            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;

    let (Some(p_epoch), Some(p_blob), Some(expires_at)) = pending.unwrap_or((None, None, None))
    else {
        return Err(GcStoreError::MissingPendingProposal(epoch));
    };

    if p_epoch != epoch {
        return Err(GcStoreError::InvalidEpoch {
            expected: p_epoch,
            got: epoch,
        });
    }

    if now_unix > expires_at {
        return Err(GcStoreError::ProposalExpired {
            expired_at: expires_at,
            now: now_unix,
        });
    }

    let frontier = GcFrontier::read_from_buffer(&p_blob)?;
    let actual_hash = frontier.hash();
    if &actual_hash != expected_hash {
        return Err(GcStoreError::FrontierHashMismatch);
    }

    tx.execute(
        "UPDATE __corro_gc_state
         SET current_epoch = ?,
             committed_frontier = ?,
             committed_frontier_hash = ?,
             pending_epoch = NULL,
             pending_frontier = NULL,
             pending_expires_at = NULL
         WHERE id = 1",
        params![frontier.epoch, p_blob, actual_hash.as_slice()],
    )?;

    Ok(frontier)
}

/// Loads all non-zero Merkle leaf buckets for a table into a full `TableMerkleTree`.
pub fn load_table_merkle(
    conn: &Connection,
    table_name: &str,
) -> Result<TableMerkleTree, GcStoreError> {
    let mut tree = TableMerkleTree::default();
    let mut stmt =
        conn.prepare("SELECT bucket_id, bucket_hash FROM __corro_gc_merkle WHERE table_name = ?")?;
    let mut rows = stmt.query(params![table_name])?;
    while let Some(row) = rows.next()? {
        let bucket_id: u16 = row.get(0)?;
        let hash_blob: Vec<u8> = row.get(1)?;
        if hash_blob.len() == 32 && (bucket_id as usize) < MERKLE_BUCKET_COUNT {
            let mut h = [0u8; 32];
            h.copy_from_slice(&hash_blob);
            tree.leaves[bucket_id as usize] = h;
        }
    }
    Ok(tree)
}

/// Persists updated bucket hashes for a table inside an active transaction.
pub fn persist_bucket_updates(
    tx: &Transaction,
    table_name: &str,
    updated_buckets: &HashMap<u16, (GcHash, i64)>, // bucket_id -> (new_hash, row_count_delta)
) -> Result<(), GcStoreError> {
    let mut upsert = tx.prepare(
        "INSERT INTO __corro_gc_merkle (table_name, bucket_id, bucket_hash, row_count)
         VALUES (?1, ?2, ?3, MAX(0, ?4))
         ON CONFLICT(table_name, bucket_id) DO UPDATE SET
            bucket_hash = excluded.bucket_hash,
            row_count = MAX(0, __corro_gc_merkle.row_count + ?4)",
    )?;

    for (&bucket_id, (hash, delta)) in updated_buckets {
        upsert.execute(params![table_name, bucket_id, hash.as_slice(), delta])?;
    }
    Ok(())
}

/// Computes local contiguous knowledge K_local[actor_id] from `__corro_seq_bookkeeping`
/// and `__corro_bookkeeping_gaps` (highest version with no preceding gaps).
pub fn query_local_knowledge(
    conn: &Connection,
) -> Result<BTreeMap<ActorId, CrsqlDbVersion>, GcStoreError> {
    let mut knowledge = BTreeMap::new();

    // 1. Max version per site_id in __corro_seq_bookkeeping
    let mut stmt = conn
        .prepare("SELECT site_id, MAX(db_version) FROM __corro_seq_bookkeeping GROUP BY site_id")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let site_id: ActorId = row.get(0)?;
        let max_ver: u64 = row.get(1)?;
        knowledge.insert(site_id, CrsqlDbVersion(max_ver));
    }

    // 2. Cap by earliest gap start - 1 if any gaps exist for that actor
    let mut gap_stmt = conn
        .prepare("SELECT actor_id, MIN(start) FROM __corro_bookkeeping_gaps GROUP BY actor_id")?;
    let mut gap_rows = gap_stmt.query([])?;
    while let Some(row) = gap_rows.next()? {
        let actor_id: ActorId = row.get(0)?;
        let min_gap_start: u64 = row.get(1)?;
        let contiguous = CrsqlDbVersion(min_gap_start.saturating_sub(1));
        knowledge
            .entry(actor_id)
            .and_modify(|v| *v = std::cmp::min(*v, contiguous))
            .or_insert(contiguous);
    }

    Ok(knowledge)
}

/// Sweeps up to `batch_limit` clock entries for `table_name` that fall strictly below `frontier`.
/// Rows that still exist in `table_name` and lose all their remaining clock metadata transition
/// into the Base Snapshot and are XORed into `__corro_gc_merkle` within the same transaction.
pub fn sweep_table_under_frontier(
    tx: &Transaction,
    table_name: &str,
    pk_col_names: &[String],
    non_pk_col_names: &[String],
    local_site_id: &ActorId,
    frontier: &GcFrontier,
    batch_limit: usize,
) -> Result<(usize, usize), GcStoreError> {
    if frontier.watermarks.is_empty() {
        return Ok((0, 0));
    }

    // 1. Collect candidate clock rows below the committed frontier for known actors
    let mut candidate_keys: Vec<u64> = Vec::new();
    let mut deleted_clocks = 0usize;

    for (actor_id, &watermark) in &frontier.watermarks {
        if watermark == 0 {
            continue;
        }
        let is_local = actor_id == local_site_id;
        let site_filter = if is_local {
            "(site_id = ?1 OR site_id IS NULL OR site_id = 0 OR site_id = X'')"
        } else {
            "site_id = ?1"
        };

        let mut select_stmt = tx.prepare_cached(&format!(
            "SELECT DISTINCT key FROM \"{table_name}__crsql_clock\"
             WHERE {site_filter} AND db_version < ?2
             LIMIT ?3"
        ))?;
        let keys: Vec<u64> = select_stmt
            .query_map(params![actor_id, watermark, batch_limit as i64], |r| {
                r.get(0)
            })?
            .collect::<Result<Vec<_>, _>>()?;

        for key in keys {
            let n = tx.execute(
                &format!(
                    "DELETE FROM \"{table_name}__crsql_clock\"
                     WHERE key = ?1 AND {site_filter} AND db_version < ?3"
                ),
                params![key, actor_id, watermark],
            )?;
            deleted_clocks += n;
            candidate_keys.push(key);
        }
    }

    candidate_keys.sort_unstable();
    candidate_keys.dedup();

    if candidate_keys.is_empty() {
        return Ok((0, 0));
    }

    // 2. Load current Merkle tree for this table so we can XOR newly metadata-free rows
    let mut tree = load_table_merkle(tx, table_name)?;
    let mut bucket_deltas: HashMap<u16, (GcHash, i64)> = HashMap::new();
    let mut promoted_to_base = 0usize;

    let pk_cols_sql = pk_col_names
        .iter()
        .map(|c| format!("\"{c}\""))
        .collect::<Vec<_>>()
        .join(", ");

    let all_cols_sql = pk_col_names
        .iter()
        .chain(non_pk_col_names.iter())
        .map(|c| format!("\"{c}\""))
        .collect::<Vec<_>>()
        .join(", ");

    let where_pk_sql = pk_col_names
        .iter()
        .enumerate()
        .map(|(idx, c)| format!("\"{c}\" = ?{}", idx + 1))
        .collect::<Vec<_>>()
        .join(" AND ");

    for key in candidate_keys {
        // Check if ANY clock metadata remains for this row key
        let remaining_clocks: i64 = tx.query_row(
            &format!("SELECT COUNT(*) FROM \"{table_name}__crsql_clock\" WHERE key = ?1"),
            params![key],
            |r| r.get(0),
        )?;

        if remaining_clocks > 0 {
            // Row still has active column versions above the frontier; not yet in Base Snapshot
            continue;
        }

        // Fetch PK values from __crsql_pks
        let pk_vals: Option<Vec<SqliteValue>> = tx
            .query_row(
                &format!(
                    "SELECT {pk_cols_sql} FROM \"{table_name}__crsql_pks\" WHERE __crsql_key = ?1"
                ),
                params![key],
                |row| {
                    let mut vals = Vec::with_capacity(pk_col_names.len());
                    for i in 0..pk_col_names.len() {
                        vals.push(row.get::<_, SqliteValue>(i)?);
                    }
                    Ok(vals)
                },
            )
            .optional()?;

        let Some(pk_vals) = pk_vals else {
            continue;
        };

        // Check if the live row still exists in the main table (vs. was a swept tombstone)
        let rusqlite_pks: Vec<&dyn rusqlite::ToSql> =
            pk_vals.iter().map(|v| v as &dyn rusqlite::ToSql).collect();

        let live_row: Option<Vec<SqliteValue>> = tx
            .query_row(
                &format!("SELECT {all_cols_sql} FROM \"{table_name}\" WHERE {where_pk_sql}"),
                rusqlite_pks.as_slice(),
                |row| {
                    let total = pk_col_names.len() + non_pk_col_names.len();
                    let mut vals = Vec::with_capacity(total);
                    for i in 0..total {
                        vals.push(row.get::<_, SqliteValue>(i)?);
                    }
                    Ok(vals)
                },
            )
            .optional()?;

        match live_row {
            Some(all_vals) => {
                // Row survived GC and has zero metadata left -> promote into Base Snapshot Merkle Tree
                let (pks, non_pks) = all_vals.split_at(pk_col_names.len());
                let bucket_id = pk_bucket_id(table_name, pks);
                let leaf_hash = compute_row_leaf_hash(table_name, pks, non_pks);

                tree.toggle_row(bucket_id, &leaf_hash);
                let updated_hash = tree.leaves[bucket_id as usize];
                bucket_deltas
                    .entry(bucket_id)
                    .and_modify(|(h, cnt)| {
                        *h = updated_hash;
                        *cnt += 1;
                    })
                    .or_insert((updated_hash, 1));
                promoted_to_base += 1;
            }
            None => {
                // Row was a tombstone; now that all clocks are gone, purge __crsql_pks entry too
                tx.execute(
                    &format!("DELETE FROM \"{table_name}__crsql_pks\" WHERE __crsql_key = ?1"),
                    params![key],
                )?;
            }
        }
    }

    if !bucket_deltas.is_empty() {
        persist_bucket_updates(tx, table_name, &bucket_deltas)?;
    }

    Ok((deleted_clocks, promoted_to_base))
}

/// Represents a single metadata-free Base Snapshot row transferred during Merkle anti-entropy.
#[derive(Debug, Clone, PartialEq)]
pub struct BaseSnapshotRow {
    pub pk_vals: Vec<SqliteValue>,
    pub non_pk_vals: Vec<SqliteValue>,
}

/// Extracts all Base Snapshot rows (rows with zero remaining `*_clock` entries)
/// belonging to `target_bucket_id` for `table_name`.
pub fn extract_bucket_snapshot_rows(
    conn: &Connection,
    table_name: &str,
    pk_col_names: &[String],
    non_pk_col_names: &[String],
    target_bucket_id: u16,
) -> Result<Vec<BaseSnapshotRow>, GcStoreError> {
    let all_cols_sql = pk_col_names
        .iter()
        .chain(non_pk_col_names.iter())
        .map(|c| format!("t.\"{c}\""))
        .collect::<Vec<_>>()
        .join(", ");

    let pk_join_sql = pk_col_names
        .iter()
        .map(|c| format!("t.\"{c}\" = p.\"{c}\""))
        .collect::<Vec<_>>()
        .join(" AND ");

    // Select rows that either have no __crsql_pks entry or have zero entries in __crsql_clock
    let sql = format!(
        "SELECT {all_cols_sql} FROM \"{table_name}\" t
         LEFT JOIN \"{table_name}__crsql_pks\" p ON {pk_join_sql}
         WHERE p.__crsql_key IS NULL
            OR NOT EXISTS (
                SELECT 1 FROM \"{table_name}__crsql_clock\" c WHERE c.key = p.__crsql_key
            )"
    );

    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([])?;
    let total_cols = pk_col_names.len() + non_pk_col_names.len();
    let mut result = Vec::new();

    while let Some(row) = rows.next()? {
        let mut vals = Vec::with_capacity(total_cols);
        for i in 0..total_cols {
            vals.push(row.get::<_, SqliteValue>(i)?);
        }
        let (pks, non_pks) = vals.split_at(pk_col_names.len());
        if pk_bucket_id(table_name, pks) == target_bucket_id {
            result.push(BaseSnapshotRow {
                pk_vals: pks.to_vec(),
                non_pk_vals: non_pks.to_vec(),
            });
        }
    }

    Ok(result)
}

/// Reconciles a single divergent Merkle bucket on a quarantined node against a healthy peer's
/// Base Snapshot rows for that bucket, preserving any local writes above `target_frontier`.
#[allow(clippy::too_many_arguments)]
pub fn reconcile_bucket_snapshot(
    tx: &Transaction,
    table_name: &str,
    pk_col_names: &[String],
    non_pk_col_names: &[String],
    local_site_id: &ActorId,
    target_frontier: &GcFrontier,
    target_bucket_id: u16,
    peer_rows: &[BaseSnapshotRow],
) -> Result<GcHash, GcStoreError> {
    let all_cols_sql = pk_col_names
        .iter()
        .chain(non_pk_col_names.iter())
        .map(|c| format!("\"{c}\""))
        .collect::<Vec<_>>()
        .join(", ");

    let placeholders_sql = (1..=(pk_col_names.len() + non_pk_col_names.len()))
        .map(|i| format!("?{i}"))
        .collect::<Vec<_>>()
        .join(", ");

    let where_pk_sql = pk_col_names
        .iter()
        .enumerate()
        .map(|(idx, c)| format!("\"{c}\" = ?{}", idx + 1))
        .collect::<Vec<_>>()
        .join(" AND ");

    // 1. Upsert all Base Snapshot rows received from the healthy peer and strip newly generated
    //    local clocks so they cleanly enter the Base Snapshot without artificial causal bumps.
    for row in peer_rows {
        let mut all_vals: Vec<&dyn rusqlite::ToSql> = Vec::new();
        for v in &row.pk_vals {
            all_vals.push(v as &dyn rusqlite::ToSql);
        }
        for v in &row.non_pk_vals {
            all_vals.push(v as &dyn rusqlite::ToSql);
        }

        tx.execute(
            &format!("INSERT OR REPLACE INTO \"{table_name}\" ({all_cols_sql}) VALUES ({placeholders_sql})"),
            all_vals.as_slice(),
        )?;

        let rusqlite_pks: Vec<&dyn rusqlite::ToSql> = row
            .pk_vals
            .iter()
            .map(|v| v as &dyn rusqlite::ToSql)
            .collect();

        if let Some(key) = tx
            .query_row(
                &format!(
                    "SELECT __crsql_key FROM \"{table_name}__crsql_pks\" WHERE {where_pk_sql}"
                ),
                rusqlite_pks.as_slice(),
                |r| r.get::<_, u64>(0),
            )
            .optional()?
        {
            tx.execute(
                &format!("DELETE FROM \"{table_name}__crsql_clock\" WHERE key = ?1"),
                params![key],
            )?;
            tx.execute(
                &format!("DELETE FROM \"{table_name}__crsql_pks\" WHERE __crsql_key = ?1"),
                params![key],
            )?;
        }
    }

    // 1.5. Purge stale local clock entries strictly below `target_frontier` so old backup rows
    //      deleted before the frontier lose their stale clocks and get pruned in step 2,
    //      while preserving any newer uncommitted local writes above `target_frontier`.
    for (actor_id, &watermark) in &target_frontier.watermarks {
        let site_filter = if actor_id == local_site_id {
            "(site_id = ?1 OR site_id IS NULL OR site_id = 0 OR site_id = X'')"
        } else {
            "site_id = ?1"
        };
        tx.execute(
            &format!(
                "DELETE FROM \"{table_name}__crsql_clock\"
                 WHERE {site_filter} AND db_version < ?2"
            ),
            params![actor_id, watermark],
        )?;
    }

    // 2. Delete local Base Snapshot rows in `target_bucket_id` that do not exist in `peer_rows`
    //    (meaning they were deleted and GC-swept before `target_frontier`).
    let local_snapshot_rows = extract_bucket_snapshot_rows(
        tx,
        table_name,
        pk_col_names,
        non_pk_col_names,
        target_bucket_id,
    )?;

    for local_row in local_snapshot_rows {
        let still_exists = peer_rows.iter().any(|p| p.pk_vals == local_row.pk_vals);
        if !still_exists {
            let rusqlite_pks: Vec<&dyn rusqlite::ToSql> = local_row
                .pk_vals
                .iter()
                .map(|v| v as &dyn rusqlite::ToSql)
                .collect();

            tx.execute(
                &format!("DELETE FROM \"{table_name}\" WHERE {where_pk_sql}"),
                rusqlite_pks.as_slice(),
            )?;

            // Clean up the tombstone generated by the physical delete
            if let Some(key) = tx
                .query_row(
                    &format!(
                        "SELECT __crsql_key FROM \"{table_name}__crsql_pks\" WHERE {where_pk_sql}"
                    ),
                    rusqlite_pks.as_slice(),
                    |r| r.get::<_, u64>(0),
                )
                .optional()?
            {
                tx.execute(
                    &format!("DELETE FROM \"{table_name}__crsql_clock\" WHERE key = ?1"),
                    params![key],
                )?;
                tx.execute(
                    &format!("DELETE FROM \"{table_name}__crsql_pks\" WHERE __crsql_key = ?1"),
                    params![key],
                )?;
            }
        }
    }

    // 3. Recompute exact bucket hash from the reconciled Base Snapshot rows
    let mut new_bucket_hash = [0u8; 32];
    for row in peer_rows {
        let leaf = compute_row_leaf_hash(table_name, &row.pk_vals, &row.non_pk_vals);
        for (b, r) in new_bucket_hash.iter_mut().zip(leaf.iter()) {
            *b ^= *r;
        }
    }

    let mut updates = HashMap::new();
    updates.insert(target_bucket_id, (new_bucket_hash, peer_rows.len() as i64));
    persist_bucket_updates(tx, table_name, &updates)?;

    Ok(new_bucket_hash)
}

/// Removes a Base Snapshot row from its Merkle bucket right before a post-GC `UPDATE` or `DELETE`
/// re-introduces clock metadata for that row. No-op if the row still had active clock metadata.
pub fn evict_row_from_base_snapshot_if_needed(
    tx: &Transaction,
    table_name: &str,
    pk_col_names: &[String],
    non_pk_col_names: &[String],
    pk_vals: &[SqliteValue],
) -> Result<bool, GcStoreError> {
    let pk_join_sql = pk_col_names
        .iter()
        .enumerate()
        .map(|(i, c)| format!("p.\"{c}\" = ?{}", i + 1))
        .collect::<Vec<_>>()
        .join(" AND ");

    let rusqlite_pks: Vec<&dyn rusqlite::ToSql> =
        pk_vals.iter().map(|v| v as &dyn rusqlite::ToSql).collect();

    // Check if the row currently has any active clock entries
    let has_active_clocks: bool = tx
        .query_row(
            &format!(
                "SELECT EXISTS(
                    SELECT 1 FROM \"{table_name}__crsql_pks\" p
                    JOIN \"{table_name}__crsql_clock\" c ON c.key = p.__crsql_key
                    WHERE {pk_join_sql}
                )"
            ),
            rusqlite_pks.as_slice(),
            |r| r.get(0),
        )
        .unwrap_or(false);

    if has_active_clocks {
        // Row is NOT in the Base Snapshot; nothing to evict from Merkle tree
        return Ok(false);
    }

    let all_cols_sql = pk_col_names
        .iter()
        .chain(non_pk_col_names.iter())
        .map(|c| format!("\"{c}\""))
        .collect::<Vec<_>>()
        .join(", ");

    let where_pk_sql = pk_col_names
        .iter()
        .enumerate()
        .map(|(i, c)| format!("\"{c}\" = ?{}", i + 1))
        .collect::<Vec<_>>()
        .join(" AND ");

    let existing_row: Option<Vec<SqliteValue>> = tx
        .query_row(
            &format!("SELECT {all_cols_sql} FROM \"{table_name}\" WHERE {where_pk_sql}"),
            rusqlite_pks.as_slice(),
            |row| {
                let total = pk_col_names.len() + non_pk_col_names.len();
                let mut vals = Vec::with_capacity(total);
                for i in 0..total {
                    vals.push(row.get::<_, SqliteValue>(i)?);
                }
                Ok(vals)
            },
        )
        .optional()?;

    let Some(all_vals) = existing_row else {
        return Ok(false);
    };

    let (pks, non_pks) = all_vals.split_at(pk_col_names.len());
    let bucket_id = pk_bucket_id(table_name, pks);
    let old_leaf_hash = compute_row_leaf_hash(table_name, pks, non_pks);

    let mut tree = load_table_merkle(tx, table_name)?;
    tree.toggle_row(bucket_id, &old_leaf_hash);

    let mut updates = HashMap::new();
    updates.insert(bucket_id, (tree.leaves[bucket_id as usize], -1));
    persist_bucket_updates(tx, table_name, &updates)?;

    Ok(true)
}

/// Recomputes and persists the exact Merkle bucket hash for `bucket_id` from all current
/// Base Snapshot rows (rows with zero remaining `*_clock` entries) in `table_name`.
pub fn recompute_bucket_from_local_snapshot(
    conn: &Connection,
    table_name: &str,
    pk_col_names: &[String],
    non_pk_col_names: &[String],
    bucket_id: u16,
) -> Result<GcHash, GcStoreError> {
    let rows =
        extract_bucket_snapshot_rows(conn, table_name, pk_col_names, non_pk_col_names, bucket_id)?;
    let mut bucket_hash = [0u8; 32];
    for row in &rows {
        let leaf = compute_row_leaf_hash(table_name, &row.pk_vals, &row.non_pk_vals);
        for (b, r) in bucket_hash.iter_mut().zip(leaf.iter()) {
            *b ^= *r;
        }
    }

    conn.execute(
        "INSERT INTO __corro_gc_merkle (table_name, bucket_id, bucket_hash, row_count)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(table_name, bucket_id) DO UPDATE SET
            bucket_hash = excluded.bucket_hash,
            row_count = excluded.row_count",
        params![
            table_name,
            bucket_id,
            bucket_hash.as_slice(),
            rows.len() as i64
        ],
    )?;

    Ok(bucket_hash)
}

/// Post-mutation hook: checks if any replicated table currently has Base Snapshot rows in
/// `__corro_gc_merkle` and refreshes buckets for rows modified in the current transaction.
pub fn sync_merkle_after_tx(
    conn: &Connection,
    schema: &corro_types::schema::Schema,
) -> Result<(), GcStoreError> {
    let has_merkle: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM __corro_gc_merkle WHERE row_count > 0)",
            [],
            |r| r.get(0),
        )
        .unwrap_or(false);

    if !has_merkle {
        return Ok(());
    }

    // Query tables and packed PKs touched in this transaction via `crsql_changes`
    let mut stmt = conn.prepare_cached(
        "SELECT DISTINCT \"table\", pk FROM crsql_changes WHERE db_version = crsql_db_version()",
    )?;
    let touched: Vec<(String, Vec<u8>)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<Vec<_>, _>>()?;

    if touched.is_empty() {
        return Ok(());
    }

    let mut refreshed = std::collections::HashSet::new();
    for (table_name, packed_pk) in touched {
        let Some(tbl) = schema.tables.get(&table_name) else {
            continue;
        };

        let mut pk_cols: Vec<(usize, String)> = tbl
            .pk
            .iter()
            .enumerate()
            .map(|(idx, col)| (idx, col.to_string()))
            .collect();
        pk_cols.sort_by_key(|(idx, _)| *idx);
        let pk_names: Vec<String> = pk_cols.into_iter().map(|(_, n)| n).collect();

        let non_pk_names: Vec<String> = tbl
            .columns
            .keys()
            .filter(|c| !pk_names.iter().any(|pk| pk == c.as_str()))
            .map(|c| c.to_string())
            .collect();

        if let Ok(pk_refs) = corro_types::pubsub::unpack_columns(&packed_pk) {
            let pk_vals: Vec<SqliteValue> = pk_refs.into_iter().map(|r| r.to_owned()).collect();
            let bucket_id = pk_bucket_id(&table_name, &pk_vals);
            if refreshed.insert((table_name.clone(), bucket_id)) {
                recompute_bucket_from_local_snapshot(
                    conn,
                    &table_name,
                    &pk_names,
                    &non_pk_names,
                    bucket_id,
                )?;
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use corro_types::{agent::SplitPool, sqlite::setup_conn};
    use std::sync::Arc;
    use tempfile::tempdir;
    use tokio::{sync::Semaphore, task::block_in_place};

    async fn setup_crr_db(path: std::path::PathBuf) -> eyre::Result<SplitPool> {
        let write_sema = Arc::new(Semaphore::new(1));
        let pool = SplitPool::create(path, write_sema, -1048576).await?;
        let clock = Arc::new(uhlc::HLCBuilder::default().build());
        let mut conn = pool.write_priority().await?;
        block_in_place(|| {
            setup_conn(&conn)?;
            corro_types::agent::migrate(clock, &mut conn)?;
            conn.execute_batch(
                r#"
            CREATE TABLE services (
                id INTEGER NOT NULL PRIMARY KEY,
                name TEXT NOT NULL DEFAULT ""
            ) WITHOUT ROWID;
            SELECT crsql_as_crr('services');
            "#,
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .map_err(|e: rusqlite::Error| eyre::eyre!("{e}"))?;
        Ok(pool)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_active_gc_sweep_and_merkle_backup_reconciliation() -> eyre::Result<()> {
        let tmpdir = tempdir()?;
        let healthy_pool = setup_crr_db(tmpdir.path().join("healthy.db")).await?;
        let backup_pool = setup_crr_db(tmpdir.path().join("backup.db")).await?;

        let pk_cols = vec!["id".to_string()];
        let non_pk_cols = vec!["name".to_string()];

        // 1. Both nodes initially share rows 1 (kept) and 2 (will be deleted on healthy node)
        for pool in [&healthy_pool, &backup_pool] {
            let mut conn = pool.write_priority().await?;
            block_in_place(|| {
                let tx = conn.immediate_transaction()?;
                tx.execute("INSERT INTO services (id, name) VALUES (1, 'api')", [])?;
                tx.execute(
                    "INSERT INTO services (id, name) VALUES (2, 'legacy-worker')",
                    [],
                )?;
                tx.commit()?;
                Ok::<_, rusqlite::Error>(())
            })?;
        }

        // 2. Healthy node deletes row 2, inserts row 3, commits transaction, then runs GC
        let (healthy_frontier, healthy_root) = {
            let mut conn = healthy_pool.write_priority().await?;
            block_in_place(|| {
                {
                    let tx = conn.immediate_transaction()?;
                    tx.execute("DELETE FROM services WHERE id = 2", [])?;
                    tx.execute("INSERT INTO services (id, name) VALUES (3, 'billing')", [])?;
                    tx.commit()?;
                }

                let tx = conn.immediate_transaction()?;
                let site_id: ActorId = tx.query_row("SELECT crsql_site_id()", [], |r| r.get(0))?;
                let max_ver: u64 = tx.query_row("SELECT crsql_db_version()", [], |r| r.get(0))?;

                // Set frontier watermark strictly past max_ver
                let mut watermarks = BTreeMap::new();
                watermarks.insert(site_id, CrsqlDbVersion(max_ver + 1));
                let frontier = GcFrontier::new(1, watermarks);

                store_pending_proposal(&tx, &frontier, 9_999_999_999)?;
                commit_pending_proposal(&tx, 1, &frontier.hash(), 1_000)?;

                let (deleted_clocks, promoted) = sweep_table_under_frontier(
                    &tx,
                    "services",
                    &pk_cols,
                    &non_pk_cols,
                    &site_id,
                    &frontier,
                    100,
                )?;
                assert!(
                    deleted_clocks > 0,
                    "GC must sweep clock entries below frontier"
                );
                assert_eq!(
                    promoted, 2,
                    "Rows 1 and 3 must be promoted to Base Snapshot"
                );

                let tree = load_table_merkle(&tx, "services")?;
                let root = tree.root_hash();
                tx.commit()?;
                Ok::<_, eyre::Error>((frontier, root))
            })?
        };

        // 3. Capture backup node's pre-offline version in `healthy_frontier` (simulating cluster knowledge K_n),
        //    then backup node wakes up stale and receives a new local write (row 99) above the frontier!
        let (backup_site_id, healthy_frontier) = {
            let mut conn = backup_pool.write_priority().await?;
            block_in_place(|| {
                let sid: ActorId = conn.query_row("SELECT crsql_site_id()", [], |r| r.get(0))?;
                let pre_ver: u64 = conn.query_row("SELECT crsql_db_version()", [], |r| r.get(0))?;

                let tx = conn.immediate_transaction()?;
                tx.execute(
                    "INSERT INTO services (id, name) VALUES (99, 'local-new')",
                    [],
                )?;
                tx.commit()?;

                let mut f = healthy_frontier;
                f.watermarks.insert(sid, pre_ver + 1);
                Ok::<_, rusqlite::Error>((sid, f))
            })?
        };

        // 3.5. Quarantine Step 0: Backup node applies `healthy_frontier` sweep locally first
        //      so its own pre-frontier rows populate its local Merkle tree before diffing!
        {
            let mut b_conn = backup_pool.write_priority().await?;
            block_in_place(|| {
                let tx = b_conn.immediate_transaction()?;
                sweep_table_under_frontier(
                    &tx,
                    "services",
                    &pk_cols,
                    &non_pk_cols,
                    &backup_site_id,
                    &healthy_frontier,
                    100,
                )?;
                tx.commit()?;
                Ok::<_, GcStoreError>(())
            })?;
        }

        // 4. Identify divergent buckets between Healthy and Backup nodes
        let (healthy_tree, backup_tree) = {
            let h_conn = healthy_pool.read().await?;
            let b_conn = backup_pool.read().await?;
            block_in_place(|| {
                let ht = load_table_merkle(&h_conn, "services")?;
                let bt = load_table_merkle(&b_conn, "services")?;
                Ok::<_, GcStoreError>((ht, bt))
            })?
        };
        assert_ne!(
            healthy_root,
            backup_tree.root_hash(),
            "Trees must initially diverge"
        );

        let divergent_buckets: Vec<u16> = (0..MERKLE_BUCKET_COUNT)
            .filter(|&i| healthy_tree.leaves[i] != backup_tree.leaves[i])
            .map(|i| i as u16)
            .collect();
        assert!(!divergent_buckets.is_empty());

        // 5. Reconcile divergent buckets from Healthy -> Backup
        for bucket_id in divergent_buckets {
            let peer_rows = {
                let h_conn = healthy_pool.read().await?;
                block_in_place(|| {
                    extract_bucket_snapshot_rows(
                        &h_conn,
                        "services",
                        &pk_cols,
                        &non_pk_cols,
                        bucket_id,
                    )
                })?
            };

            let mut b_conn = backup_pool.write_priority().await?;
            block_in_place(|| {
                let tx = b_conn.immediate_transaction()?;
                reconcile_bucket_snapshot(
                    &tx,
                    "services",
                    &pk_cols,
                    &non_pk_cols,
                    &backup_site_id,
                    &healthy_frontier,
                    bucket_id,
                    &peer_rows,
                )?;
                tx.commit()?;
                Ok::<_, GcStoreError>(())
            })?;
        }

        // 6. Verify mathematical convergence & zero zombie resurrection!
        let b_conn = backup_pool.read().await?;
        block_in_place(|| {
            let reconciled_tree = load_table_merkle(&b_conn, "services")?;
            assert_eq!(
reconciled_tree.root_hash(),
healthy_root,
"Backup Merkle root must match Healthy Merkle root bit-for-bit after reconciliation"
);
            // Row 2 (deleted before GC) MUST NOT exist on Backup
            let row2_exists: i64 =
                b_conn.query_row("SELECT COUNT(*) FROM services WHERE id = 2", [], |r| {
                    r.get(0)
                })?;
            assert_eq!(
                row2_exists, 0,
                "Deleted row 2 must be purged without zombie resurrection"
            );
            // Row 3 (inserted before GC) MUST exist on Backup
            let row3_name: String =
                b_conn.query_row("SELECT name FROM services WHERE id = 3", [], |r| r.get(0))?;
            assert_eq!(row3_name, "billing");
            // Row 99 (local write above frontier) MUST survive intact with active clock metadata!
            let row99_name: String =
                b_conn.query_row("SELECT name FROM services WHERE id = 99", [], |r| r.get(0))?;
            assert_eq!(row99_name, "local-new");
            let _ = healthy_frontier;
            Ok::<_, eyre::Error>(())
        })?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_post_gc_row_mutation_evicts_from_merkle_bucket() -> eyre::Result<()> {
        let tmpdir = tempdir()?;
        let pool = setup_crr_db(tmpdir.path().join("post_gc.db")).await?;

        let pk_cols = vec!["id".to_string()];
        let non_pk_cols = vec!["name".to_string()];

        // 1. Insert row 1 and sweep it into the Base Snapshot via Active GC
        {
            let mut conn = pool.write_priority().await?;
            block_in_place(|| {
                {
                    let tx = conn.immediate_transaction()?;
                    tx.execute("INSERT INTO services (id, name) VALUES (1, 'v1')", [])?;
                    tx.commit()?;
                }
                let tx = conn.immediate_transaction()?;
                let site_id: ActorId = tx.query_row("SELECT crsql_site_id()", [], |r| r.get(0))?;
                let max_ver: u64 = tx.query_row("SELECT crsql_db_version()", [], |r| r.get(0))?;

                let mut watermarks = BTreeMap::new();
                watermarks.insert(site_id, CrsqlDbVersion(max_ver + 1));
                let frontier = GcFrontier::new(1, watermarks);

                store_pending_proposal(&tx, &frontier, 9_999_999_999)?;
                commit_pending_proposal(&tx, 1, &frontier.hash(), 1_000)?;
                let (_del, promoted) = sweep_table_under_frontier(
                    &tx,
                    "services",
                    &pk_cols,
                    &non_pk_cols,
                    &site_id,
                    &frontier,
                    100,
                )?;
                assert_eq!(promoted, 1);
                tx.commit()?;
                Ok::<_, eyre::Error>(())
            })?;
        }

        let bucket_id = pk_bucket_id("services", &[SqliteValue::Integer(1)]);
        {
            let conn = pool.read().await?;
            let tree = block_in_place(|| load_table_merkle(&conn, "services"))?;
            assert_ne!(
                tree.leaves[bucket_id as usize], [0u8; 32],
                "Row 1 must be in Merkle bucket after GC"
            );
        }

        // 2. Mutate row 1 post-GC and recompute bucket: row re-enters clock tracking and leaves Base Snapshot
        {
            let mut conn = pool.write_priority().await?;
            block_in_place(|| {
                let tx = conn.immediate_transaction()?;
                tx.execute("UPDATE services SET name = 'v2' WHERE id = 1", [])?;
                recompute_bucket_from_local_snapshot(
                    &tx,
                    "services",
                    &pk_cols,
                    &non_pk_cols,
                    bucket_id,
                )?;
                tx.commit()?;
                Ok::<_, eyre::Error>(())
            })?;
        }

        {
            let conn = pool.read().await?;
            let tree = block_in_place(|| load_table_merkle(&conn, "services"))?;
            assert_eq!(
                tree.leaves[bucket_id as usize], [0u8; 32],
                "Mutated post-GC row must be evicted from Base Snapshot Merkle bucket"
            );
        }

        Ok(())
    }
}
