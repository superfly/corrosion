use std::{
    collections::BTreeMap,
    net::SocketAddr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use bytes::{BufMut, BytesMut};
use corro_types::{
    actor::ActorId,
    agent::Agent,
    base::CrsqlDbVersion,
    broadcast::{BiPayload, BiPayloadV1},
    gc::{GcControlMsgV1, GcFrontier, MerkleSyncMsgV1, WireSnapshotRow, MERKLE_BUCKET_COUNT},
    schema::Schema,
    sync::{SyncMessage, SyncMessageV1, SyncTraceContextV1},
};
use speedy::Writable;
use tokio::{io::AsyncWriteExt, task::block_in_place, time::interval};
use tokio_util::codec::{Encoder, FramedRead, LengthDelimitedCodec};
use tracing::{debug, error, info, warn};
use tripwire::{Outcome, PreemptibleFutureExt, Tripwire};

use crate::{
    agent::gc_store::{
        commit_pending_proposal, extract_bucket_snapshot_rows, load_or_init_frontier,
        load_table_merkle, query_local_knowledge, reconcile_bucket_snapshot,
        store_pending_proposal, sweep_table_under_frontier, BaseSnapshotRow,
    },
    api::peer::{encode_write_bipayload_msg, read_sync_msg},
    transport::Transport,
};

fn unix_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn gc_interval_secs() -> u64 {
    std::env::var("CORRO_GC_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(60)
}

fn gc_retention_secs() -> u64 {
    std::env::var("CORRO_GC_RETENTION_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3 * 24 * 3600)
}

/// Loads persisted `GcFrontier` from `__corro_gc_state` into `agent.gc_state()` on startup.
pub async fn init_gc_state_from_db(agent: &Agent) -> eyre::Result<()> {
    let mut conn = agent.pool().write_low().await?;
    let frontier = block_in_place(|| {
        let tx = conn.immediate_transaction()?;
        let f = load_or_init_frontier(&tx)?;
        tx.commit()?;
        Ok::<_, crate::agent::gc_store::GcStoreError>(f)
    })?;
    info!(
        epoch = frontier.epoch,
        watermarks = frontier.watermarks.len(),
        "loaded active GC frontier from SQLite"
    );
    agent.gc_state().advance_frontier(frontier);
    Ok(())
}

/// Spawns the Active GC background task (2PC coordinator, batched sweep, and Merkle quarantine recovery).
pub fn spawn_active_gc(
    agent: &Agent,
    transport: Transport,
    mut tripwire: Tripwire,
) -> eyre::Result<()> {
    let agent = agent.clone();
    let interval_secs = gc_interval_secs();

    tokio::spawn(async move {
        if let Err(e) = init_gc_state_from_db(&agent).await {
            error!("failed to initialize GC state from DB: {e}");
        }

        let mut ticker = interval(Duration::from_secs(interval_secs));
        ticker.tick().await;

        loop {
            tokio::select! {
                biased;
                _ = &mut tripwire => break,
                _ = ticker.tick() => {}
            }

            if agent.gc_state().is_quarantined() {
                if let Outcome::Completed(Err(e)) =
                    run_quarantine_reconciliation(&agent, &transport)
                        .preemptible(&mut tripwire)
                        .await
                {
                    warn!("quarantine Merkle reconciliation attempt failed: {e}");
                }
            } else if let Outcome::Completed(Err(e)) = run_active_gc_cycle(&agent, &transport)
                .preemptible(&mut tripwire)
                .await
            {
                warn!("active GC cycle failed: {e}");
            }
        }
    });

    Ok(())
}

fn extract_table_columns(schema: &Schema, table_name: &str) -> Option<(Vec<String>, Vec<String>)> {
    let tbl = schema.tables.get(table_name)?;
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

    Some((pk_names, non_pk_names))
}

/// Sends a single control/Merkle request over a dedicated QUIC bi-directional stream and awaits one reply.
async fn send_gc_rpc(
    agent: &Agent,
    transport: &Transport,
    peer_addr: SocketAddr,
    msg: SyncMessageV1,
) -> eyre::Result<Option<SyncMessageV1>> {
    let mut codec = LengthDelimitedCodec::builder()
        .max_frame_length(100 * 1024 * 1024)
        .new_codec();
    let mut send_buf = BytesMut::new();
    let mut encode_buf = BytesMut::new();

    let (mut tx, rx) = transport.open_bi(peer_addr).await?;
    let mut read = FramedRead::new(
        rx,
        LengthDelimitedCodec::builder()
            .max_frame_length(100 * 1024 * 1024)
            .new_codec(),
    );

    encode_write_bipayload_msg(
        &mut codec,
        &mut encode_buf,
        &mut send_buf,
        BiPayload::V1 {
            data: BiPayloadV1::SyncStart {
                actor_id: agent.actor_id(),
                trace_ctx: SyncTraceContextV1::default(),
            },
            cluster_id: agent.cluster_id(),
            supports_compression: false,
        },
        &mut tx,
    )
    .await?;

    // Clock handshake required by `serve_sync`
    let clock_msg = SyncMessage::V1(SyncMessageV1::Clock(agent.clock().new_timestamp().into()));
    clock_msg.write_to_stream((&mut encode_buf).writer())?;
    codec.encode(encode_buf.split().freeze(), &mut send_buf)?;

    // Actual GC / Merkle message
    let wire_msg = SyncMessage::V1(msg);
    wire_msg.write_to_stream((&mut encode_buf).writer())?;
    codec.encode(encode_buf.split().freeze(), &mut send_buf)?;

    tx.write_chunk(send_buf.split().freeze()).await?;
    tx.flush().await?;

    // Drain initial server State + Clock messages
    let _server_state =
        tokio::time::timeout(Duration::from_secs(3), read_sync_msg(&mut read)).await??;
    let _server_clock =
        tokio::time::timeout(Duration::from_secs(3), read_sync_msg(&mut read)).await??;

    // Read RPC reply
    let reply = tokio::time::timeout(Duration::from_secs(5), read_sync_msg(&mut read)).await??;
    let _ = tx.finish();

    match reply {
        Some(SyncMessage::V1(inner)) => Ok(Some(inner)),
        None => Ok(None),
    }
}

/// Runs one Active GC cycle: deterministic leader proposes a conservative frontier via 2PC,
/// and all nodes sweep clock entries below the committed frontier in low-priority batches.
async fn run_active_gc_cycle(agent: &Agent, transport: &Transport) -> eyre::Result<()> {
    let peers: Vec<(ActorId, SocketAddr)> = {
        let members = agent.members().read();
        members
            .states
            .iter()
            .filter(|(id, _state)| **id != agent.actor_id())
            .map(|(id, state)| (*id, state.addr))
            .collect()
    };

    // Deterministic leader election: lowest ActorId among active members
    let min_peer_id = peers.iter().map(|(id, _)| *id).min();
    let is_leader = min_peer_id.map_or(true, |min_peer| agent.actor_id() < min_peer);

    if is_leader {
        let mut local_knowledge = {
            let conn = agent.pool().read().await?;
            block_in_place(|| query_local_knowledge(&conn))?
        };
        // Also include our own local crsql_db_version()!
        {
            let conn = agent.pool().read().await?;
            let own_ver: u64 =
                block_in_place(|| conn.query_row("SELECT crsql_db_version()", [], |r| r.get(0)))
                    .unwrap_or(0);
            if own_ver > 0 {
                local_knowledge
                    .entry(agent.actor_id())
                    .and_modify(|v| *v = CrsqlDbVersion(v.0.max(own_ver)))
                    .or_insert(CrsqlDbVersion(own_ver));
            }
        }

        let age_bounded: BTreeMap<ActorId, CrsqlDbVersion> = {
            let conn = agent.pool().read().await?;
            let cutoff_ntp = uhlc::NTP64::from(Duration::from_secs(
                (unix_now_secs() as u64).saturating_sub(gc_retention_secs()),
            ));
            block_in_place(|| {
                let mut map = BTreeMap::new();
                for (actor_id, max_known) in &local_knowledge {
                    if gc_retention_secs() == 0 {
                        map.insert(*actor_id, CrsqlDbVersion(max_known.0 + 1));
                    } else {
                        let v: Option<u64> = conn
                            .query_row(
                                "SELECT MAX(db_version) FROM __corro_seq_bookkeeping
                                 WHERE site_id = ?1 AND ts <= ?2",
                                rusqlite::params![actor_id, cutoff_ntp.as_u64().to_string()],
                                |r| r.get(0),
                            )
                            .unwrap_or(None);
                        if let Some(ver) = v {
                            map.insert(*actor_id, CrsqlDbVersion(ver + 1));
                        }
                    }
                }
                Ok::<_, rusqlite::Error>(map)
            })?
        };

        let current_frontier = agent.gc_state().current_frontier();
        let next_epoch = current_frontier.epoch + 1;
        let candidate = GcFrontier::compute_candidate(next_epoch, &age_bounded, &[local_knowledge]);

        if candidate.watermarks != current_frontier.watermarks && !candidate.watermarks.is_empty() {
            let membership_hash = [0u8; 32];
            let mut all_acked = true;

            for (peer_id, peer_addr) in &peers {
                let res = send_gc_rpc(
                    agent,
                    transport,
                    *peer_addr,
                    SyncMessageV1::GcControl(GcControlMsgV1::PrepareGc {
                        epoch: next_epoch,
                        membership_hash,
                        proposed_frontier: candidate.clone(),
                    }),
                )
                .await;

                match res {
                    Ok(Some(SyncMessageV1::GcControl(GcControlMsgV1::AckGc { epoch, .. })))
                        if epoch == next_epoch => {}
                    other => {
                        debug!(%peer_id, ?other, "peer did not ack PrepareGc; stalling GC sweep");
                        all_acked = false;
                        break;
                    }
                }
            }
            if all_acked {
                let frontier_hash = candidate.hash();
                let now = unix_now_secs();
                {
                    let mut conn = agent.pool().write_low().await?;
                    block_in_place(|| {
                        let tx = conn.immediate_transaction()?;
                        store_pending_proposal(&tx, &candidate, now + 30)?;
                        commit_pending_proposal(&tx, next_epoch, &frontier_hash, now)?;
                        tx.commit()?;
                        Ok::<_, crate::agent::gc_store::GcStoreError>(())
                    })?;
                }
                agent.gc_state().advance_frontier(candidate);
                info!(epoch = next_epoch, "committed new active GC frontier");
                for (_peer_id, peer_addr) in &peers {
                    let _ = send_gc_rpc(
                        agent,
                        transport,
                        *peer_addr,
                        SyncMessageV1::GcControl(GcControlMsgV1::CommitGc {
                            epoch: next_epoch,
                            frontier_hash,
                        }),
                    )
                    .await;
                }
            }
        }
    }
    // Sweep clock entries below committed frontier across all replicated tables
    let frontier = agent.gc_state().current_frontier();
    if frontier.watermarks.is_empty() {
        return Ok(());
    }
    let table_specs = {
        let schema = agent.schema().read();
        schema
            .tables
            .keys()
            .filter_map(|t| {
                extract_table_columns(&schema, t)
                    .map(|(pks, non_pks)| (t.to_string(), pks, non_pks))
            })
            .collect::<Vec<_>>()
    };
    let local_site_id = agent.actor_id();
    for (table_name, pk_cols, non_pk_cols) in table_specs {
        let mut conn = agent.pool().write_low().await?;
        let (deleted, promoted) = block_in_place(|| {
            let tx = conn.immediate_transaction()?;
            let res = sweep_table_under_frontier(
                &tx,
                &table_name,
                &pk_cols,
                &non_pk_cols,
                &local_site_id,
                &frontier,
                500,
            )?;
            tx.commit()?;
            Ok::<_, crate::agent::gc_store::GcStoreError>(res)
        })?;
        if deleted > 0 || promoted > 0 {
            info!(
            %table_name,
            epoch = frontier.epoch,
            deleted_clocks = deleted,
            promoted_to_base_snapshot = promoted,
            "active GC swept metadata below frontier"
            );
        }
    }
    Ok(())
}
/// Reconciles a quarantined node's Base Snapshot against a healthy peer via Merkle bucket diffing.
async fn run_quarantine_reconciliation(agent: &Agent, transport: &Transport) -> eyre::Result<()> {
    let peer: Option<(ActorId, SocketAddr)> = {
        let members = agent.members().read();
        members
            .states
            .iter()
            .find(|(id, _state)| **id != agent.actor_id())
            .map(|(id, state)| (*id, state.addr))
    };
    let Some((peer_id, peer_addr)) = peer else {
        return Ok(());
    };
    info!(%peer_id, "starting Merkle Base Snapshot reconciliation while in Admission Quarantine");
    let table_specs: Vec<(String, Vec<String>, Vec<String>)> = {
        let schema = agent.schema().read();
        schema
            .tables
            .keys()
            .filter_map(|t| {
                extract_table_columns(&schema, t)
                    .map(|(pks, non_pks)| (t.to_string(), pks, non_pks))
            })
            .collect()
    };
    let mut all_converged = true;
    for (table_name, pk_cols, non_pk_cols) in &table_specs {
        let reply = send_gc_rpc(
            agent,
            transport,
            peer_addr,
            SyncMessageV1::MerkleSync(MerkleSyncMsgV1::TreeSummaryRequest {
                table_name: table_name.clone(),
                target_epoch: 0,
            }),
        )
        .await?;
        let Some(SyncMessageV1::MerkleSync(MerkleSyncMsgV1::TreeSummaryResponse {
            root_hash: peer_root,
            prefix_hashes: peer_prefixes,
            ..
        })) = reply
        else {
            all_converged = false;
            continue;
        };
        let local_tree = {
            let conn = agent.pool().read().await?;
            block_in_place(|| load_table_merkle(&conn, table_name))?
        };
        if local_tree.root_hash() == peer_root {
            continue;
        }
        all_converged = false;
        let local_prefixes = local_tree.level2_prefixes();
        for (prefix_idx, (lp, pp)) in local_prefixes.iter().zip(peer_prefixes.iter()).enumerate() {
            if lp == pp {
                continue;
            }
            let leaf_reply = send_gc_rpc(
                agent,
                transport,
                peer_addr,
                SyncMessageV1::MerkleSync(MerkleSyncMsgV1::LeafRangeRequest {
                    table_name: table_name.clone(),
                    prefix_index: prefix_idx as u8,
                }),
            )
            .await?;
            if let Some(SyncMessageV1::MerkleSync(MerkleSyncMsgV1::LeafRangeResponse {
                leaf_hashes,
                ..
            })) = leaf_reply
            {
                for (offset, peer_leaf) in leaf_hashes.iter().enumerate() {
                    let bucket_id = ((prefix_idx as u16) << 8) | (offset as u16);
                    if &local_tree.leaves[bucket_id as usize] != peer_leaf {
                        if &local_tree.leaves[bucket_id as usize] != peer_leaf {
                            let rows_reply = send_gc_rpc(
                                agent,
                                transport,
                                peer_addr,
                                SyncMessageV1::MerkleSync(MerkleSyncMsgV1::BucketRowsRequest {
                                    table_name: table_name.clone(),
                                    bucket_id,
                                }),
                            )
                            .await?;

                            if let Some(SyncMessageV1::MerkleSync(
                                MerkleSyncMsgV1::BucketRowsResponse {
                                    rows,
                                    frontier: peer_frontier,
                                    ..
                                },
                            )) = rows_reply
                            {
                                let peer_rows: Vec<BaseSnapshotRow> = rows
                                    .into_iter()
                                    .map(|wr| BaseSnapshotRow {
                                        pk_vals: wr.pk_vals.into_iter().map(Into::into).collect(),
                                        non_pk_vals: wr
                                            .non_pk_vals
                                            .into_iter()
                                            .map(Into::into)
                                            .collect(),
                                    })
                                    .collect();

                                let local_id = agent.actor_id();
                                let mut conn = agent.pool().write_priority().await?;
                                block_in_place(|| {
                                    let tx = conn.immediate_transaction()?;
                                    reconcile_bucket_snapshot(
                                        &tx,
                                        table_name,
                                        pk_cols,
                                        non_pk_cols,
                                        &local_id,
                                        &peer_frontier,
                                        bucket_id,
                                        &peer_rows,
                                    )?;
                                    tx.commit()?;
                                    Ok::<_, crate::agent::gc_store::GcStoreError>(())
                                })?;
                                agent.gc_state().advance_frontier(peer_frontier);
                            }
                        }
                    }
                }
            }
        }
    }
    if all_converged {
        info!("all table Merkle roots converged with cluster; lifting Admission Quarantine");
        agent.gc_state().set_quarantined(false);
    }
    Ok(())
}
/// Handles incoming GcControlMsgV1 RPCs inside serve_sync.
pub async fn handle_gc_control_msg(agent: &Agent, msg: GcControlMsgV1) -> Option<GcControlMsgV1> {
    let now = unix_now_secs();
    match msg {
        GcControlMsgV1::PrepareGc {
            epoch,
            proposed_frontier,
            ..
        } => {
            let mut conn = agent.pool().write_low().await.ok()?;
            let ok = block_in_place(|| {
                let tx = conn.immediate_transaction()?;
                store_pending_proposal(&tx, &proposed_frontier, now + 30)?;
                tx.commit()?;
                Ok::<_, crate::agent::gc_store::GcStoreError>(())
            })
            .is_ok();
            if ok {
                Some(GcControlMsgV1::AckGc {
                    epoch,
                    voter: agent.actor_id(),
                })
            } else {
                None
            }
        }
        GcControlMsgV1::CommitGc {
            epoch,
            frontier_hash,
        } => {
            let mut conn = agent.pool().write_low().await.ok()?;
            if let Ok(committed) = block_in_place(|| {
                let tx = conn.immediate_transaction()?;
                let f = commit_pending_proposal(&tx, epoch, &frontier_hash, now)?;
                tx.commit()?;
                Ok::<_, crate::agent::gc_store::GcStoreError>(f)
            }) {
                agent.gc_state().advance_frontier(committed);
            }
            None
        }
        GcControlMsgV1::AckGc { .. } => None,
    }
}
/// Handles incoming MerkleSyncMsgV1 anti-entropy requests inside serve_sync.
pub async fn handle_merkle_sync_msg(
    agent: &Agent,
    msg: MerkleSyncMsgV1,
) -> Option<MerkleSyncMsgV1> {
    match msg {
        MerkleSyncMsgV1::BucketRowsRequest {
            table_name,
            bucket_id,
        } => {
            let (pk_cols, non_pk_cols) = {
                let schema = agent.schema().read();
                extract_table_columns(&schema, &table_name)?
            };
            let conn = agent.pool().read().await.ok()?;
            let rows = block_in_place(|| {
                extract_bucket_snapshot_rows(&conn, &table_name, &pk_cols, &non_pk_cols, bucket_id)
            })
            .ok()?;

            let wire_rows = rows
                .into_iter()
                .map(|r| WireSnapshotRow {
                    pk_vals: r.pk_vals.iter().map(Into::into).collect(),
                    non_pk_vals: r.non_pk_vals.iter().map(Into::into).collect(),
                })
                .collect();

            Some(MerkleSyncMsgV1::BucketRowsResponse {
                table_name,
                bucket_id,
                rows: wire_rows,
                frontier: agent.gc_state().current_frontier(),
            })
        }
        MerkleSyncMsgV1::TreeSummaryRequest { table_name, .. } => {
            let conn = agent.pool().read().await.ok()?;
            let tree = block_in_place(|| load_table_merkle(&conn, &table_name)).ok()?;
            Some(MerkleSyncMsgV1::TreeSummaryResponse {
                table_name,
                root_hash: tree.root_hash(),
                prefix_hashes: tree.level2_prefixes(),
            })
        }
        MerkleSyncMsgV1::LeafRangeRequest {
            table_name,
            prefix_index,
        } => {
            let conn = agent.pool().read().await.ok()?;
            let tree = block_in_place(|| load_table_merkle(&conn, &table_name)).ok()?;
            let start = (prefix_index as usize) * 256;
            let end = std::cmp::min(start + 256, MERKLE_BUCKET_COUNT);
            Some(MerkleSyncMsgV1::LeafRangeResponse {
                table_name,
                prefix_index,
                leaf_hashes: tree.leaves[start..end].to_vec(),
            })
        }
        _ => None,
    }
}
