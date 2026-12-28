use std::{
    collections::HashMap,
    hash::{Hash, Hasher},
    net::SocketAddr,
    sync::{Arc, Mutex as StdMutex},
    time::{Duration, Instant},
};

use bytes::Bytes;
use corro_types::config::{ClientBinds, GossipConfig};
use metrics::{counter, gauge, histogram};
use quinn::{
    ApplicationClose, Connection, ConnectionError, Endpoint, RecvStream, SendDatagramError,
    SendStream, WriteError,
};
use quinn_proto::ConnectionStats;
use tokio::{
    sync::{mpsc, Mutex, RwLock},
    time::error::Elapsed,
};
use tracing::{debug, debug_span, info, trace, warn, Instrument};

use crate::api::peer::gossip_client_endpoint;

#[derive(Debug, Clone)]
pub struct Transport(Arc<TransportInner>);

#[derive(Debug)]
struct TransportInner {
    endpoints: ClientEndpoints,
    conns: RwLock<HashMap<SocketAddr, Arc<Peer>>>,
    rtt_tx: mpsc::Sender<(SocketAddr, Duration)>,
    path_snapshots: StdMutex<HashMap<SocketAddr, PathSnapshot>>,
    /// Last `path.latest_rtt` pushed per peer by [`Transport::sample_rtts`],
    /// used to skip re-pushing a measurement that has not moved.
    rtt_marks: StdMutex<HashMap<SocketAddr, Duration>>,
}

#[derive(Debug, Default)]
struct Peer {
    // Serialize handshakes separately so metrics can still sample a live
    // connection while another task is using it.
    connecting: Mutex<()>,
    connection: parking_lot::RwLock<Option<Connection>>,
}

impl Peer {
    fn try_connection(&self) -> Option<Connection> {
        self.connection.try_read()?.clone()
    }
}

#[derive(Debug)]
enum ClientEndpoints {
    Single(Vec<Endpoint>),
    ByFamily {
        v4: Vec<Endpoint>,
        v6: Vec<Endpoint>,
    },
}

#[derive(Debug, Clone, Copy)]
struct PathSnapshot {
    cwnd: u64,
    congestion_events: u64,
    black_holes_detected: u64,
}

#[derive(Debug, Clone, Copy)]
enum TrafficClass {
    Sync,
    Broadcast,
    Foca,
}

impl TrafficClass {
    fn as_str(self) -> &'static str {
        match self {
            Self::Sync => "sync",
            Self::Broadcast => "broadcast",
            Self::Foca => "foca",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error(transparent)]
    Connect(#[from] quinn::ConnectError),
    #[error(transparent)]
    Connection(#[from] quinn::ConnectionError),
    #[error(transparent)]
    Datagram(#[from] SendDatagramError),
    #[error(transparent)]
    SendStreamWrite(#[from] WriteError),
    #[error(transparent)]
    TimedOut(#[from] Elapsed),
    #[error(transparent)]
    Stopped(#[from] quinn::StoppedError),
    #[error("no {family} client socket bound for destination {addr}")]
    NoClientSocket {
        family: &'static str,
        addr: SocketAddr,
    },
}

impl Transport {
    pub async fn new(
        config: &GossipConfig,
        rtt_tx: mpsc::Sender<(SocketAddr, Duration)>,
    ) -> eyre::Result<Self> {
        let endpoints = match config.client_binds()? {
            ClientBinds::Single(addr) => {
                ClientEndpoints::Single(bind_client_pool(config, addr, "client").await?)
            }
            ClientBinds::ByFamily { v4, v6 } => {
                let v4 = match v4 {
                    Some(addr) => bind_client_pool(config, addr, "IPv4").await?,
                    None => Vec::new(),
                };
                let v6 = match v6 {
                    Some(addr) => bind_client_pool(config, addr, "IPv6").await?,
                    None => Vec::new(),
                };
                ClientEndpoints::ByFamily { v4, v6 }
            }
        };
        Ok(Self(Arc::new(TransportInner {
            endpoints,
            conns: Default::default(),
            rtt_tx,
            path_snapshots: Default::default(),
            rtt_marks: Default::default(),
        })))
    }

    fn endpoints_for(&self, addr: SocketAddr) -> Result<&[Endpoint], TransportError> {
        match &self.0.endpoints {
            ClientEndpoints::Single(endpoints) => Ok(endpoints),
            ClientEndpoints::ByFamily { v4, v6 } => {
                let (endpoints, family) = match addr {
                    SocketAddr::V4(_) => (v4, "IPv4"),
                    SocketAddr::V6(_) => (v6, "IPv6"),
                };

                if endpoints.is_empty() {
                    Err(TransportError::NoClientSocket { family, addr })
                } else {
                    Ok(endpoints.as_slice())
                }
            }
        }
    }

    #[tracing::instrument(skip(self, data), fields(buf_size = data.len()), level = "debug", err)]
    pub async fn send_datagram(&self, addr: SocketAddr, data: Bytes) -> Result<(), TransportError> {
        let conn = self.connect(addr, TrafficClass::Foca).await?;
        trace!("connected to {addr}");

        match conn.send_datagram(data.clone()) {
            Ok(()) => {
                trace!("sent datagram to {addr}");
            }
            Err(SendDatagramError::ConnectionLost(e)) => {
                debug!("retryable error attempting to send datagram: {e}");

                let conn = self.connect(addr, TrafficClass::Foca).await?;
                debug!("re-connected to {addr}");
                conn.send_datagram(data.clone())?;
            }
            Err(e) => {
                counter!(
                    "corro.transport.send_datagram.errors.v2",
                    "traffic" => TrafficClass::Foca.as_str(),
                    "kind" => datagram_error_kind(&e)
                )
                .increment(1);
                if matches!(e, SendDatagramError::TooLarge) {
                    warn!(%addr, "attempted to send a larger-than-PMTU datagram. len: {}, pmtu: {:?}", data.len(), conn.max_datagram_size());
                }
                return Err(e.into());
            }
        }

        counter!(
            "corro.transport.tx.datagrams.v2.total",
            "traffic" => TrafficClass::Foca.as_str()
        )
        .increment(1);
        counter!(
            "corro.transport.tx.bytes.v2.total",
            "traffic" => TrafficClass::Foca.as_str()
        )
        .increment(data.len() as u64);

        Ok(())
    }

    #[tracing::instrument(skip(self, data), fields(buf_size = data.len()), level = "debug", err)]
    pub async fn send_uni(&self, addr: SocketAddr, data: Bytes) -> Result<(), TransportError> {
        let len = data.len();
        let conn = self.connect(addr, TrafficClass::Broadcast).await?;

        let mut stream = match conn
            .open_uni()
            .instrument(debug_span!("quic_open_uni"))
            .await
        {
            Ok(stream) => stream,
            Err(e @ ConnectionError::VersionMismatch) => {
                return Err(e.into());
            }
            Err(e) => {
                debug!("retryable error attempting to open unidirectional stream: {e}");
                let conn = self.connect(addr, TrafficClass::Broadcast).await?;
                conn.open_uni()
                    .instrument(debug_span!("quic_open_uni"))
                    .await?
            }
        };

        stream
            .write_chunk(data)
            .instrument(debug_span!("quic_write_chunk"))
            .await?;

        stream
            .finish()
            .expect("unreachable, the stream does not leave this method");

        stream
            .stopped()
            .instrument(debug_span!("quic_stopped"))
            .await?;

        counter!(
            "corro.transport.tx.bytes.v2.total",
            "traffic" => TrafficClass::Broadcast.as_str()
        )
        .increment(len as u64);

        Ok(())
    }

    #[tracing::instrument(skip(self), level = "debug", err)]
    pub async fn open_bi(
        &self,
        addr: SocketAddr,
    ) -> Result<(SendStream, RecvStream), TransportError> {
        let conn = self.connect(addr, TrafficClass::Sync).await?;
        match conn.open_bi().instrument(debug_span!("quic_open_bi")).await {
            Ok(send_recv) => return Ok(send_recv),
            Err(e @ ConnectionError::VersionMismatch) => {
                return Err(e.into());
            }
            Err(e) => {
                debug!("retryable error attempting to open bidirectional stream: {e}");
            }
        }

        // retry, it should reconnect!
        let conn = self.connect(addr, TrafficClass::Sync).await?;
        Ok(conn
            .open_bi()
            .instrument(debug_span!("quic_open_bi"))
            .await?)
    }

    async fn measured_connect(
        &self,
        addr: SocketAddr,
        server_name: String,
        traffic: TrafficClass,
    ) -> Result<Connection, TransportError> {
        let start = Instant::now();

        let endpoints = match self.endpoints_for(addr) {
            Ok(endpoints) => endpoints,
            Err(e) => {
                counter!(
                    "corro.transport.connect.errors.v2",
                    "traffic" => traffic.as_str(),
                    "kind" => "no_client_socket"
                )
                .increment(1);
                return Err(e);
            }
        };

        let mut hasher = seahash::SeaHasher::new();
        addr.hash(&mut hasher);
        let endpoint_idx = (hasher.finish() % endpoints.len() as u64) as usize;
        let endpoint = endpoints[endpoint_idx].clone();

        async {
            match tokio::time::timeout(
                Duration::from_secs(5),
                endpoint.connect(addr, &server_name)?,
            )
            .await
            {
                Ok(Ok(conn)) => {
                    histogram!(
                        "corro.transport.connect.time.v2.seconds",
                        "traffic" => traffic.as_str()
                    )
                    .record(start.elapsed().as_secs_f64());
                    tracing::Span::current().record("rtt", conn.rtt().as_secs_f64());
                    Ok(conn)
                }
                Ok(Err(e)) => {
                    counter!(
                        "corro.transport.connect.errors.v2",
                        "traffic" => traffic.as_str(),
                        "kind" => "connect_error"
                    )
                    .increment(1);
                    Err(e.into())
                }
                Err(e) => {
                    counter!(
                        "corro.transport.connect.errors.v2",
                        "traffic" => traffic.as_str(),
                        "kind" => "timed_out"
                    )
                    .increment(1);
                    Err(e.into())
                }
            }
        }
        .instrument(debug_span!("quic_connect", %addr, rtt = tracing::field::Empty))
        .await
    }

    /// Push an RTT sample for each live cached connection that has a new
    /// measurement since the last sweep.
    ///
    /// `Connection::rtt` is a smoothed cache, so we sample `path.latest_rtt`
    /// and let the ring's median window absorb the jitter. Repeats of the same
    /// millisecond are skipped: re-pushing an unchanged value would overweight
    /// it in that window and stop the ring tracking the current path.
    pub async fn sample_rtts(&self) {
        // Arc handles only; the map lock is released before any per-connection
        // lock is taken.
        let conns = self.0.conns.read().await.clone();

        let mut marks = self
            .0
            .rtt_marks
            .lock()
            .expect("rtt marks lock should not be poisoned");
        marks.retain(|addr, _| conns.contains_key(addr));

        for (addr, peer) in conns {
            let rtt = {
                let Some(conn) = peer.try_connection() else {
                    continue;
                };

                if conn.close_reason().is_some() {
                    continue;
                }

                let stats = conn.stats();
                // No ACK yet: the estimate is still INITIAL_RTT, not a measurement.
                if stats.frame_rx.acks == 0 {
                    continue;
                }

                if stats.path.min_rtt.is_zero() {
                    continue;
                }

                stats.path.min_rtt
            };

            let measured = marks
                .get(&addr)
                .is_none_or(|prev| prev.as_millis() != rtt.as_millis());

            if !measured {
                counter!("corro.transport.rtt.samples", "result" => "skipped").increment(1);
                continue;
            }

            if let Err(e) = self.0.rtt_tx.try_send((addr, rtt)) {
                debug!("could not send RTT for connection through sender: {e}");
                counter!("corro.transport.rtt.samples", "result" => "dropped").increment(1);
            } else {
                marks.insert(addr, rtt);
                counter!("corro.transport.rtt.samples", "result" => "sent").increment(1);
            }
        }
    }

    // this shouldn't block for long...
    async fn get_peer(&self, addr: SocketAddr) -> Arc<Peer> {
        {
            let r = self.0.conns.read().await;
            if let Some(peer) = r.get(&addr) {
                return peer.clone();
            }
        }

        let mut w = self.0.conns.write().await;
        w.entry(addr).or_default().clone()
    }

    #[tracing::instrument(skip(self), fields(tid = ?std::thread::current().id()), level = "debug", err)]
    async fn connect(
        &self,
        addr: SocketAddr,
        traffic: TrafficClass,
    ) -> Result<Connection, TransportError> {
        let peer = self.get_peer(addr).await;
        let cached = peer.connection.read().clone();
        if let Some(conn) = cached.filter(|conn| conn.close_reason().is_none()) {
            return Ok(conn);
        }

        // Another sender may have connected while we waited.
        let _connecting = peer.connecting.lock().await;
        let cached = peer.connection.read().clone();
        if let Some(conn) = cached.filter(test_conn) {
            return Ok(conn);
        }

        let stale = peer.connection.write().take();
        drop(stale);
        let conn = self
            .measured_connect(addr, addr.ip().to_string(), traffic)
            .await?;
        *peer.connection.write() = Some(conn.clone());
        Ok(conn)
    }

    pub fn emit_metrics(&self) {
        // Snapshot handles only. Never hold the map lock while inspecting a peer.
        let peers = self.0.conns.blocking_read().clone();
        let mut active = Vec::new();
        // make aggregate stats for all connections... so as to not overload a metrics server
        let stats = peers
            .into_iter()
            .filter_map(|(addr, peer)| {
                let conn = peer.try_connection()?;
                Some((addr, conn.stats()))
            })
            .fold(ConnectionStats::default(), |mut acc, (addr, stats)| {
                active.push(addr);
                let current = PathSnapshot {
                    cwnd: stats.path.cwnd,
                    congestion_events: stats.path.congestion_events,
                    black_holes_detected: stats.path.black_holes_detected,
                };
                let mut snapshots = self
                    .0
                    .path_snapshots
                    .lock()
                    .expect("path snapshots lock should not be poisoned");
                if let Some(previous) = snapshots.insert(addr, current) {
                    let cwnd_delta = current.cwnd.saturating_sub(previous.cwnd);
                    let congestion_events_delta = current
                        .congestion_events
                        .saturating_sub(previous.congestion_events);
                    let black_holes_detected_delta = current
                        .black_holes_detected
                        .saturating_sub(previous.black_holes_detected);

                    if cwnd_delta > 0
                        || congestion_events_delta > 0
                        || black_holes_detected_delta > 0
                    {
                        info!(
                            %addr,
                            cwnd_delta,
                            congestion_events_delta,
                            black_holes_detected_delta,
                            "transport path metrics increased"
                        );
                    }
                }

                acc.path.lost_packets += stats.path.lost_packets;
                acc.path.lost_bytes += stats.path.lost_bytes;
                acc.path.sent_packets += stats.path.sent_packets;
                acc.path.sent_plpmtud_probes += stats.path.sent_plpmtud_probes;
                acc.path.lost_plpmtud_probes += stats.path.lost_plpmtud_probes;

                acc.frame_rx.acks += stats.frame_rx.acks;
                acc.frame_rx.crypto += stats.frame_rx.crypto;
                acc.frame_rx.connection_close += stats.frame_rx.connection_close;
                acc.frame_rx.data_blocked += stats.frame_rx.data_blocked;
                acc.frame_rx.datagram += stats.frame_rx.datagram;
                acc.frame_rx.handshake_done += stats.frame_rx.handshake_done;
                acc.frame_rx.max_data += stats.frame_rx.max_data;
                acc.frame_rx.max_stream_data += stats.frame_rx.max_stream_data;
                acc.frame_rx.max_streams_bidi += stats.frame_rx.max_streams_bidi;
                acc.frame_rx.max_streams_uni += stats.frame_rx.max_streams_uni;
                acc.frame_rx.new_connection_id += stats.frame_rx.new_connection_id;
                acc.frame_rx.new_token += stats.frame_rx.new_token;
                acc.frame_rx.path_challenge += stats.frame_rx.path_challenge;
                acc.frame_rx.path_response += stats.frame_rx.path_response;
                acc.frame_rx.ping += stats.frame_rx.ping;
                acc.frame_rx.reset_stream += stats.frame_rx.reset_stream;
                acc.frame_rx.retire_connection_id += stats.frame_rx.retire_connection_id;
                acc.frame_rx.stream_data_blocked += stats.frame_rx.stream_data_blocked;
                acc.frame_rx.streams_blocked_bidi += stats.frame_rx.streams_blocked_bidi;
                acc.frame_rx.streams_blocked_uni += stats.frame_rx.streams_blocked_uni;
                acc.frame_rx.stop_sending += stats.frame_rx.stop_sending;
                acc.frame_rx.stream += stats.frame_rx.stream;

                acc.frame_tx.acks += stats.frame_tx.acks;
                acc.frame_tx.crypto += stats.frame_tx.crypto;
                acc.frame_tx.connection_close += stats.frame_tx.connection_close;
                acc.frame_tx.data_blocked += stats.frame_tx.data_blocked;
                acc.frame_tx.datagram += stats.frame_tx.datagram;
                acc.frame_tx.handshake_done += stats.frame_tx.handshake_done;
                acc.frame_tx.max_data += stats.frame_tx.max_data;
                acc.frame_tx.max_stream_data += stats.frame_tx.max_stream_data;
                acc.frame_tx.max_streams_bidi += stats.frame_tx.max_streams_bidi;
                acc.frame_tx.max_streams_uni += stats.frame_tx.max_streams_uni;
                acc.frame_tx.new_connection_id += stats.frame_tx.new_connection_id;
                acc.frame_tx.new_token += stats.frame_tx.new_token;
                acc.frame_tx.path_challenge += stats.frame_tx.path_challenge;
                acc.frame_tx.path_response += stats.frame_tx.path_response;
                acc.frame_tx.ping += stats.frame_tx.ping;
                acc.frame_tx.reset_stream += stats.frame_tx.reset_stream;
                acc.frame_tx.retire_connection_id += stats.frame_tx.retire_connection_id;
                acc.frame_tx.stream_data_blocked += stats.frame_tx.stream_data_blocked;
                acc.frame_tx.streams_blocked_bidi += stats.frame_tx.streams_blocked_bidi;
                acc.frame_tx.streams_blocked_uni += stats.frame_tx.streams_blocked_uni;
                acc.frame_tx.stop_sending += stats.frame_tx.stop_sending;
                acc.frame_tx.stream += stats.frame_tx.stream;

                acc.udp_rx.bytes += stats.udp_rx.bytes;
                acc.udp_rx.datagrams += stats.udp_rx.datagrams;
                acc.udp_rx.ios += stats.udp_rx.ios;

                acc.udp_tx.bytes += stats.udp_tx.bytes;
                acc.udp_tx.datagrams += stats.udp_tx.datagrams;
                acc.udp_tx.ios += stats.udp_tx.ios;

                acc
            });
        {
            let mut snapshots = self
                .0
                .path_snapshots
                .lock()
                .expect("path snapshots lock should not be poisoned");
            snapshots.retain(|addr, _| active.contains(addr));
        }
        gauge!("corro.transport.connections").set(active.len() as f64);
        gauge!("corro.transport.path.lost_packets").set(stats.path.lost_packets as f64);
        gauge!("corro.transport.path.lost_bytes").set(stats.path.lost_bytes as f64);
        gauge!("corro.transport.path.sent_packets").set(stats.path.sent_packets as f64);
        gauge!("corro.transport.path.sent_plpmtud_probes")
            .set(stats.path.sent_plpmtud_probes as f64);
        gauge!("corro.transport.path.lost_plpmtud_probes")
            .set(stats.path.lost_plpmtud_probes as f64);

        gauge!("corro.transport.frame_rx", "type" => "acks").set(stats.frame_rx.acks as f64);
        gauge!("corro.transport.frame_rx", "type" => "crypto").set(stats.frame_rx.crypto as f64);
        gauge!("corro.transport.frame_rx", "type" => "connection_close")
            .set(stats.frame_rx.connection_close as f64);
        gauge!("corro.transport.frame_rx", "type" => "data_blocked")
            .set(stats.frame_rx.data_blocked as f64);
        gauge!("corro.transport.frame_rx", "type" => "datagram")
            .set(stats.frame_rx.datagram as f64);
        gauge!("corro.transport.frame_rx", "type" => "handshake_done")
            .set(stats.frame_rx.handshake_done as f64);
        gauge!("corro.transport.frame_rx", "type" => "max_data")
            .set(stats.frame_rx.max_data as f64);
        gauge!("corro.transport.frame_rx", "type" => "max_stream_data")
            .set(stats.frame_rx.max_stream_data as f64);
        gauge!("corro.transport.frame_rx", "type" => "max_streams_bidi")
            .set(stats.frame_rx.max_streams_bidi as f64);
        gauge!("corro.transport.frame_rx", "type" => "max_streams_uni")
            .set(stats.frame_rx.max_streams_uni as f64);
        gauge!("corro.transport.frame_rx", "type" => "new_connection_id")
            .set(stats.frame_rx.new_connection_id as f64);
        gauge!("corro.transport.frame_rx", "type" => "new_token")
            .set(stats.frame_rx.new_token as f64);
        gauge!("corro.transport.frame_rx", "type" => "path_challenge")
            .set(stats.frame_rx.path_challenge as f64);
        gauge!("corro.transport.frame_rx", "type" => "path_response")
            .set(stats.frame_rx.path_response as f64);
        gauge!("corro.transport.frame_rx", "type" => "ping").set(stats.frame_rx.ping as f64);
        gauge!("corro.transport.frame_rx", "type" => "reset_stream")
            .set(stats.frame_rx.reset_stream as f64);
        gauge!("corro.transport.frame_rx", "type" => "retire_connection_id")
            .set(stats.frame_rx.retire_connection_id as f64);
        gauge!("corro.transport.frame_rx", "type" => "stream_data_blocked")
            .set(stats.frame_rx.stream_data_blocked as f64);
        gauge!("corro.transport.frame_rx", "type" => "streams_blocked_bidi")
            .set(stats.frame_rx.streams_blocked_bidi as f64);
        gauge!("corro.transport.frame_rx", "type" => "streams_blocked_uni")
            .set(stats.frame_rx.streams_blocked_uni as f64);
        gauge!("corro.transport.frame_rx", "type" => "stop_sending")
            .set(stats.frame_rx.stop_sending as f64);
        gauge!("corro.transport.frame_rx", "type" => "stream").set(stats.frame_rx.stream as f64);

        gauge!("corro.transport.frame_tx", "type" => "acks").set(stats.frame_tx.acks as f64);
        gauge!("corro.transport.frame_tx", "type" => "crypto").set(stats.frame_tx.crypto as f64);
        gauge!("corro.transport.frame_tx", "type" => "connection_close")
            .set(stats.frame_tx.connection_close as f64);
        gauge!("corro.transport.frame_tx", "type" => "data_blocked")
            .set(stats.frame_tx.data_blocked as f64);
        gauge!("corro.transport.frame_tx", "type" => "datagram")
            .set(stats.frame_tx.datagram as f64);
        gauge!("corro.transport.frame_tx", "type" => "handshake_done")
            .set(stats.frame_tx.handshake_done as f64);
        gauge!("corro.transport.frame_tx", "type" => "max_data")
            .set(stats.frame_tx.max_data as f64);
        gauge!("corro.transport.frame_tx", "type" => "max_stream_data")
            .set(stats.frame_tx.max_stream_data as f64);
        gauge!("corro.transport.frame_tx", "type" => "max_streams_bidi")
            .set(stats.frame_tx.max_streams_bidi as f64);
        gauge!("corro.transport.frame_tx", "type" => "max_streams_uni")
            .set(stats.frame_tx.max_streams_uni as f64);
        gauge!("corro.transport.frame_tx", "type" => "new_connection_id")
            .set(stats.frame_tx.new_connection_id as f64);
        gauge!("corro.transport.frame_tx", "type" => "new_token")
            .set(stats.frame_tx.new_token as f64);
        gauge!("corro.transport.frame_tx", "type" => "path_challenge")
            .set(stats.frame_tx.path_challenge as f64);
        gauge!("corro.transport.frame_tx", "type" => "path_response")
            .set(stats.frame_tx.path_response as f64);
        gauge!("corro.transport.frame_tx", "type" => "ping").set(stats.frame_tx.ping as f64);
        gauge!("corro.transport.frame_tx", "type" => "reset_stream")
            .set(stats.frame_tx.reset_stream as f64);
        gauge!("corro.transport.frame_tx", "type" => "retire_connection_id")
            .set(stats.frame_tx.retire_connection_id as f64);
        gauge!("corro.transport.frame_tx", "type" => "stream_data_blocked")
            .set(stats.frame_tx.stream_data_blocked as f64);
        gauge!("corro.transport.frame_tx", "type" => "streams_blocked_bidi")
            .set(stats.frame_tx.streams_blocked_bidi as f64);
        gauge!("corro.transport.frame_tx", "type" => "streams_blocked_uni")
            .set(stats.frame_tx.streams_blocked_uni as f64);
        gauge!("corro.transport.frame_tx", "type" => "stop_sending")
            .set(stats.frame_tx.stop_sending as f64);
        gauge!("corro.transport.frame_tx", "type" => "stream").set(stats.frame_tx.stream as f64);

        gauge!("corro.transport.udp_rx.bytes").set(stats.udp_rx.bytes as f64);
        gauge!("corro.transport.udp_rx.datagrams").set(stats.udp_rx.datagrams as f64);
        gauge!("corro.transport.udp_rx.transmits").set(stats.udp_rx.ios as f64);

        gauge!("corro.transport.udp_tx.bytes").set(stats.udp_tx.bytes as f64);
        gauge!("corro.transport.udp_tx.datagrams").set(stats.udp_tx.datagrams as f64);
        gauge!("corro.transport.udp_tx.transmits").set(stats.udp_tx.ios as f64);
    }
}

/// QUIC application error codes, used for CONNECTION_CLOSE and for
/// STOP_SENDING / RESET_STREAM on individual streams.
pub(crate) const NO_ERROR: quinn::VarInt = quinn::VarInt::from_u32(0);
/// Stream refused because we're over capacity.
pub(crate) const STREAM_OVERLOADED: quinn::VarInt = quinn::VarInt::from_u32(1);
/// Stream stopped because the peer didn't send in time.
pub(crate) const STREAM_TIMED_OUT: quinn::VarInt = quinn::VarInt::from_u32(2);

async fn bind_client_pool(
    config: &GossipConfig,
    bind_addr: SocketAddr,
    label: &str,
) -> eyre::Result<Vec<Endpoint>> {
    let count = if bind_addr.port() == 0 {
        // zero port means we'll use whatever is available,
        // corrosion can use multiple sockets and reduce the risk of filling kernel buffers
        8
    } else {
        // non-zero client addr port means we can only use 1
        1
    };
    let mut endpoints = Vec::with_capacity(count);
    for i in 0..count {
        let ep = gossip_client_endpoint(config, bind_addr).await?;
        info!(
            "Transport ({i}) {label} outgoing connections bound to socket {}",
            ep.local_addr().unwrap()
        );
        endpoints.push(ep);
    }
    Ok(endpoints)
}

fn datagram_error_kind(e: &SendDatagramError) -> &'static str {
    match e {
        SendDatagramError::UnsupportedByPeer => "unsupported_by_peer",
        SendDatagramError::Disabled => "disabled",
        SendDatagramError::TooLarge => "too_large",
        SendDatagramError::ConnectionLost(_) => "connection_lost",
    }
}

fn test_conn(conn: &Connection) -> bool {
    match conn.close_reason() {
        None => true,
        Some(
            ConnectionError::TimedOut
            | ConnectionError::Reset
            | ConnectionError::LocallyClosed
            | ConnectionError::ApplicationClosed(ApplicationClose {
                error_code: NO_ERROR,
                ..
            }),
        ) => {
            // don't log, pretty normal stuff
            false
        }
        Some(e) => {
            warn!("cached connection was closed abnormally, reconnecting: {e}");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use corro_tests::test_config;

    async fn transport_and_server() -> eyre::Result<(Transport, Endpoint)> {
        let (_tmpdir, conf) = test_config(|c| c.build())?;
        let (tx, _rx) = mpsc::channel(1);
        let transport = Transport::new(&conf.gossip, tx).await?;
        let server = Endpoint::server(quinn_plaintext::server_config(), "127.0.0.1:0".parse()?)?;
        Ok((transport, server))
    }

    #[tokio::test]
    async fn emit_metrics_samples_readers_and_prunes_skipped_peers() -> eyre::Result<()> {
        let (transport, server) = transport_and_server().await?;
        let addr = server.local_addr()?;
        let (sent, _conn) = tokio::join!(
            transport.send_datagram(addr, Bytes::from_static(b"ping")),
            async { server.accept().await.unwrap().await.unwrap() }
        );
        sent?;
        let peer = transport.get_peer(addr).await;
        tokio::task::spawn_blocking(move || {
            let snapshots = &transport.0.path_snapshots;
            let sampled = || snapshots.lock().unwrap().contains_key(&addr);
            {
                let _reader = peer.connection.read();
                transport.emit_metrics();
                assert!(sampled());
            }
            {
                let _writer = peer.connection.write();
                transport.emit_metrics();
                assert!(!sampled());
            }
            transport.emit_metrics();
            assert!(sampled());
        })
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_sends_share_one_handshake() -> eyre::Result<()> {
        let (transport, server) = transport_and_server().await?;
        let addr = server.local_addr()?;
        let endpoints = transport.endpoints_for(addr)?;
        let handshakes = || {
            endpoints
                .iter()
                .map(|ep| ep.stats().outgoing_handshakes)
                .sum::<u64>()
        };

        // Both senders must see a cold cache before the server accepts.
        let first = transport.send_datagram(addr, Bytes::from_static(b"first"));
        let second = transport.send_datagram(addr, Bytes::from_static(b"second"));
        tokio::pin!(first, second);
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        assert_eq!(handshakes(), 1);

        let (sent, conn) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(first, async {
                server.accept().await.unwrap().await.unwrap()
            })
        })
        .await?;
        sent?;
        let sent = tokio::time::timeout(Duration::from_secs(1), second).await;
        assert_eq!(handshakes(), 1);
        sent??;

        let mut received = tokio::time::timeout(Duration::from_secs(1), async {
            [
                conn.read_datagram().await.unwrap(),
                conn.read_datagram().await.unwrap(),
            ]
        })
        .await?;
        received.sort();
        assert_eq!(
            received,
            [Bytes::from_static(b"first"), Bytes::from_static(b"second")]
        );
        Ok(())
    }

    #[tokio::test]
    async fn emit_metrics_skips_pending_handshake() -> eyre::Result<()> {
        let (transport, server) = transport_and_server().await?;
        let addr = server.local_addr()?;
        let (sent, _conn) = tokio::join!(
            transport.send_datagram(addr, Bytes::from_static(b"ping")),
            async { server.accept().await.unwrap().await.unwrap() }
        );

        sent?;

        // Keep a handshake pending against a socket that never responds.
        let silent = std::net::UdpSocket::bind("127.0.0.1:0")?;
        let send = transport.send_datagram(silent.local_addr()?, Bytes::from_static(b"ping"));
        tokio::pin!(send);
        assert!(futures::poll!(send).is_pending());

        let metrics = transport.clone();
        let sweep = tokio::task::spawn_blocking(move || metrics.emit_metrics());
        tokio::time::timeout(Duration::from_millis(500), sweep).await??;
        let snapshots = transport.0.path_snapshots.lock().unwrap();
        assert_eq!(snapshots.len(), 1);
        assert!(snapshots.contains_key(&addr));
        Ok(())
    }
}
