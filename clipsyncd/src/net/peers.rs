//! Peer connection manager.
//!
//! Owns exactly one live [`net::noise::SecureChannel`] per known peer,
//! dialing out or accepting inbound Noise connections as appropriate, and
//! surfaces a single [`PeerEvent`] stream to the rest of the daemon.
//!
//! # Topology
//!
//! A single "manager" task owns all shared state (the connected-peer map and
//! the known-address map) and is the only task that ever touches that state,
//! so no locking is needed around it. Each live connection is driven by its
//! own task that owns the [`SecureChannel`] exclusively; the manager talks to
//! it only through a bounded `mpsc` channel of outbound [`Message`]s.
//!
//! # Dial rule
//!
//! To avoid both sides of a pair opening a redundant TCP connection at
//! once, only the device with the lower [`DeviceId`] ever dials: on
//! [`PeerManagerHandle::add_peer_addr`], the manager checks `self_id <
//! peer_id`; if true, it spawns a persistent dial-loop task for that peer
//! (reconnecting with exponential backoff on every failure/disconnect,
//! capped at 30s, reset on success). If false, the address is recorded but
//! never dialed — that side is expected to be dialed by the peer instead.
//! Both sides always accept inbound connections regardless of this rule.
//!
//! # Duplicate connections / simultaneous-dial races
//!
//! Even with the rule above, races are possible (e.g. a stale connection on
//! one side overlapping a fresh one on the other). Policy: **newest wins**.
//! Every established connection is tagged with a monotonically increasing
//! generation number from a shared counter. All three connection events are
//! generation-gated against the live map entry, so ordering races between
//! two connections for the same peer resolve deterministically in favor of
//! the higher generation:
//!
//! * `Established` only replaces the live entry if its generation is
//!   strictly greater; a lower-or-equal generation (an out-of-order
//!   Establishment from a connection that already lost) is rejected by
//!   dropping its outbound `Sender`, which winds that losing connection
//!   down without disturbing the incumbent. Replacing the entry likewise
//!   drops the superseded connection's `Sender`, winding *it* down.
//! * `Received` is delivered only if it carries the live generation, so a
//!   losing connection's in-flight messages can't leak through mid-handover.
//! * `Closed` is honored only if it carries the live generation, so a late
//!   close from a connection that already lost a race can't evict the entry
//!   that beat it.
//!
//! # Pairing seam (consumed by Task 10)
//!
//! Every accepted TCP stream is peeked (not consumed) for a 4-byte `PAIR`
//! marker before Noise `accept()` is attempted. A stream that starts with
//! literal `PAIR` is handed, whole, down an internal channel exposed via
//! [`PeerManagerHandle::next_pairing_stream`]; everything else goes through
//! the normal Noise accept path. Task 10's pairing session is expected to
//! poll that method in a loop.
//!
//! # Shutdown
//!
//! Dropping every clone of the [`PeerManagerHandle`] closes the manager's
//! command channel, which the manager task treats as a shutdown signal: it
//! stops its select loop and aborts every background task it ever spawned
//! (dial loops and per-connection tasks alike). This is best-effort — a
//! background task blocked deep inside a single I/O call is aborted, not
//! given a chance to run further cleanup — but it guarantees nothing spins
//! forever after the handle is gone.

use crate::identity::Identity;
use crate::net::noise::{accept as noise_accept, connect as noise_connect, SecureChannel};
use crate::roster::Roster;
use anyhow::{anyhow, Result};
use clipsync_proto::{DeviceId, Message};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::task::JoinHandle;
use tokio::time::Instant;

const PROD_PING_INTERVAL: Duration = Duration::from_secs(10);
const PROD_SILENCE_TIMEOUT: Duration = Duration::from_secs(30);
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const TRANSPORT_WRITE_TIMEOUT: Duration = Duration::from_millis(100);
const SEND_TO_TIMEOUT: Duration = Duration::from_millis(200);

/// Events surfaced to the rest of the daemon. `Ping`/`Pong` are handled
/// internally by the connection task and never appear here.
#[derive(Debug)]
pub enum PeerEvent {
    Connected(DeviceId),
    Disconnected(DeviceId),
    Received { from: DeviceId, msg: Message },
}

/// Marker type: all real state lives in the manager task's private `Inner`,
/// which is moved into the spawned task by `start`/`start_with_timing`. This
/// type exists only to host those associated functions per the interface.
pub struct PeerManager;

/// Clonable handle used to drive a running [`PeerManager`].
#[derive(Clone)]
pub struct PeerManagerHandle {
    cmd_tx: mpsc::Sender<Command>,
    pairing_rx: Arc<Mutex<mpsc::Receiver<TcpStream>>>,
    bytes_sent: Arc<AtomicU64>,
}

impl PeerManager {
    /// Binds a TCP listener; returns the bound port, a handle, and the event stream.
    /// Uses production timing (10s ping / 30s silence).
    pub async fn start(
        id: Identity,
        roster: Arc<Mutex<Roster>>,
        listen: SocketAddr,
    ) -> Result<(u16, PeerManagerHandle, mpsc::Receiver<PeerEvent>)> {
        Self::start_with_timing(
            id,
            roster,
            listen,
            PROD_PING_INTERVAL,
            PROD_SILENCE_TIMEOUT,
            INITIAL_BACKOFF,
        )
        .await
    }

    /// Like [`PeerManager::start`] but with injectable ping/silence timing
    /// and initial reconnect backoff, for fast tests.
    pub async fn start_with_timing(
        id: Identity,
        roster: Arc<Mutex<Roster>>,
        listen: SocketAddr,
        ping_interval: Duration,
        silence_timeout: Duration,
        initial_backoff: Duration,
    ) -> Result<(u16, PeerManagerHandle, mpsc::Receiver<PeerEvent>)> {
        let listener = TcpListener::bind(listen).await?;
        let port = listener.local_addr()?.port();
        let my_id = id.device_id();

        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (events_tx, events_rx) = mpsc::channel(256);
        let (conn_evt_tx, conn_evt_rx) = mpsc::channel(256);
        let (pairing_tx, pairing_rx) = mpsc::channel(8);
        let bytes_sent = Arc::new(AtomicU64::new(0));

        let inner = Inner {
            my_id,
            identity: id,
            roster,
            peers: HashMap::new(),
            addrs: HashMap::new(),
            dialing: HashMap::new(),
            revoked: HashSet::new(),
            retired_generations: HashMap::new(),
            events_tx,
            conn_evt_tx,
            pairing_tx,
            ping_interval,
            silence_timeout,
            initial_backoff,
            gen_counter: Arc::new(AtomicU64::new(0)),
            bytes_sent: bytes_sent.clone(),
            background_tasks: Vec::new(),
        };

        tokio::spawn(run_manager(inner, listener, cmd_rx, conn_evt_rx));

        let handle = PeerManagerHandle {
            cmd_tx,
            pairing_rx: Arc::new(Mutex::new(pairing_rx)),
            bytes_sent,
        };
        Ok((port, handle, events_rx))
    }
}

impl PeerManagerHandle {
    /// Broadcasts `msg` to all currently connected peers. Best-effort: a
    /// peer whose outbound queue is full is skipped rather than blocking.
    pub async fn broadcast(&self, msg: Message) {
        let _ = self.cmd_tx.try_send(Command::Broadcast(msg));
    }

    /// Sends `msg` to a single connected peer.
    pub async fn send_to(&self, peer: DeviceId, msg: Message) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        tokio::time::timeout(SEND_TO_TIMEOUT, async {
            self.cmd_tx
                .send(Command::SendTo(peer, msg, tx))
                .await
                .map_err(|_| anyhow!("peer manager has shut down"))?;
            rx.await
                .map_err(|_| anyhow!("peer manager has shut down"))?
        })
        .await
        .map_err(|_| anyhow!("sending to peer {} timed out", hex::encode(peer)))?
    }

    /// Tells the manager about a candidate address for `peer` (typically
    /// from discovery). Triggers a dial only if we are the lower-`DeviceId`
    /// side of the pair; otherwise the address is recorded but unused.
    pub async fn add_peer_addr(&self, peer: DeviceId, addr: SocketAddr) {
        let _ = self.cmd_tx.send(Command::AddPeerAddr(peer, addr)).await;
    }

    pub async fn remove_peer(&self, peer: DeviceId) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::RemovePeer(peer, tx))
            .await
            .map_err(|_| anyhow!("peer manager has shut down"))?;
        rx.await.map_err(|_| anyhow!("peer manager has shut down"))
    }

    /// Currently connected peers.
    pub async fn connected(&self) -> Vec<DeviceId> {
        let (tx, rx) = oneshot::channel();
        if self.cmd_tx.send(Command::Connected(tx)).await.is_err() {
            return Vec::new();
        }
        rx.await.unwrap_or_default()
    }

    /// Pairing seam (Task 10): returns the next inbound TCP stream whose
    /// first 4 bytes were the literal `PAIR` marker, or `None` once the
    /// manager has shut down. Unused until Task 10.
    pub async fn next_pairing_stream(&self) -> Option<TcpStream> {
        self.pairing_rx.lock().await.recv().await
    }

    pub fn bytes_sent(&self) -> u64 {
        self.bytes_sent.load(Ordering::Relaxed)
    }
}

/// Commands sent from a [`PeerManagerHandle`] to the manager task.
enum Command {
    Broadcast(Message),
    SendTo(DeviceId, Message, oneshot::Sender<Result<()>>),
    AddPeerAddr(DeviceId, SocketAddr),
    RemovePeer(DeviceId, oneshot::Sender<()>),
    Connected(oneshot::Sender<Vec<DeviceId>>),
}

/// Events sent from per-connection tasks (dial-loop or accept-spawned) to
/// the manager task.
enum ConnEvent {
    Established {
        peer: DeviceId,
        outbound_tx: mpsc::Sender<OutboundMessage>,
        generation: u64,
    },
    Received {
        peer: DeviceId,
        generation: u64,
        msg: Message,
    },
    Closed {
        peer: DeviceId,
        generation: u64,
    },
}

/// State for one currently-connected peer, as tracked by the manager task.
struct PeerState {
    outbound_tx: mpsc::Sender<OutboundMessage>,
    generation: u64,
}

struct OutboundMessage {
    message: Message,
    completion: Option<oneshot::Sender<Result<()>>>,
}

/// All state owned exclusively by the manager task.
struct Inner {
    my_id: DeviceId,
    identity: Identity,
    roster: Arc<Mutex<Roster>>,
    peers: HashMap<DeviceId, PeerState>,
    /// Latest candidate address for each peer. A changed address restarts the
    /// responsible side's dial loop with the new destination.
    addrs: HashMap<DeviceId, SocketAddr>,
    /// Peers for which a dial-loop task has already been spawned, so a
    /// repeated `add_peer_addr` doesn't spawn a second one.
    dialing: HashMap<DeviceId, JoinHandle<()>>,
    revoked: HashSet<DeviceId>,
    retired_generations: HashMap<DeviceId, u64>,
    events_tx: mpsc::Sender<PeerEvent>,
    conn_evt_tx: mpsc::Sender<ConnEvent>,
    pairing_tx: mpsc::Sender<TcpStream>,
    ping_interval: Duration,
    silence_timeout: Duration,
    /// Delay before the first reconnect attempt after a failed or dropped
    /// connection; doubles each subsequent failure up to [`MAX_BACKOFF`] and
    /// resets to this value on every successful handshake.
    initial_backoff: Duration,
    /// Shared globally-unique connection generation counter; incremented by
    /// whichever task (dial loop or accept handler) completes a handshake.
    gen_counter: Arc<AtomicU64>,
    bytes_sent: Arc<AtomicU64>,
    /// Every background task ever spawned by this manager (dial loops and
    /// per-connection accept handlers), so shutdown can abort all of them.
    /// Not pruned as tasks finish on their own — acceptable for a
    /// process-lifetime daemon; see module docs on shutdown.
    background_tasks: Vec<JoinHandle<()>>,
}

impl Inner {
    /// Records a spawned background task so it can be aborted at shutdown,
    /// first pruning handles for tasks that have already finished on their
    /// own so the vector can't grow without bound over the daemon's life.
    fn track_task(&mut self, handle: JoinHandle<()>) {
        self.background_tasks.retain(|h| !h.is_finished());
        self.background_tasks.push(handle);
    }

    async fn handle_command(&mut self, cmd: Command) {
        match cmd {
            Command::Broadcast(msg) => {
                for state in self.peers.values() {
                    let _ = state.outbound_tx.try_send(OutboundMessage {
                        message: msg.clone(),
                        completion: None,
                    });
                }
            }
            Command::SendTo(peer, msg, reply) => {
                let Some(state) = self.peers.get(&peer) else {
                    let _ = reply.send(Err(anyhow!("peer {} is not connected", hex::encode(peer))));
                    return;
                };
                if let Err(error) = state.outbound_tx.try_send(OutboundMessage {
                    message: msg,
                    completion: Some(reply),
                }) {
                    if let Some(reply) = error.into_inner().completion {
                        let _ = reply.send(Err(anyhow!(
                            "outbound queue to peer {} is full or closing",
                            hex::encode(peer)
                        )));
                    }
                }
            }
            Command::AddPeerAddr(peer, addr) => self.handle_add_peer_addr(peer, addr).await,
            Command::RemovePeer(peer, reply) => {
                self.handle_remove_peer(peer).await;
                let _ = reply.send(());
            }
            Command::Connected(reply) => {
                let _ = reply.send(self.peers.keys().copied().collect());
            }
        }
    }

    async fn handle_add_peer_addr(&mut self, peer: DeviceId, addr: SocketAddr) {
        let previous = self.addrs.insert(peer, addr);
        self.revoked.remove(&peer);
        let address_changed = previous.is_some_and(|previous| previous != addr);
        if address_changed {
            if let Some(task) = self.dialing.remove(&peer) {
                task.abort();
            }
            if let Some(state) = self.peers.remove(&peer) {
                self.retired_generations
                    .entry(peer)
                    .and_modify(|generation| *generation = (*generation).max(state.generation))
                    .or_insert(state.generation);
                let _ = self.events_tx.send(PeerEvent::Disconnected(peer)).await;
            }
        }
        if peer == self.my_id || self.my_id > peer {
            // Either bogus (our own id) or we're the higher-id side of this
            // pair: per the dial rule, we wait to be dialed instead.
            return;
        }
        if previous == Some(addr) && self.dialing.contains_key(&peer) {
            return;
        }
        if let Some(task) = self.dialing.remove(&peer) {
            task.abort();
        }
        let handle = tokio::spawn(run_dial_loop(
            peer,
            addr,
            self.identity.clone(),
            self.roster.clone(),
            self.conn_evt_tx.clone(),
            self.ping_interval,
            self.silence_timeout,
            self.initial_backoff,
            self.gen_counter.clone(),
            self.bytes_sent.clone(),
        ));
        self.dialing.insert(peer, handle);
    }

    async fn handle_remove_peer(&mut self, peer: DeviceId) {
        self.revoked.insert(peer);
        self.addrs.remove(&peer);
        if let Some(task) = self.dialing.remove(&peer) {
            task.abort();
        }
        if self.peers.remove(&peer).is_some() {
            let _ = self.events_tx.send(PeerEvent::Disconnected(peer)).await;
        }
    }

    fn spawn_incoming(&mut self, stream: TcpStream) {
        let identity = self.identity.clone();
        let roster = self.roster.clone();
        let conn_evt_tx = self.conn_evt_tx.clone();
        let pairing_tx = self.pairing_tx.clone();
        let ping_interval = self.ping_interval;
        let silence_timeout = self.silence_timeout;
        let gen_counter = self.gen_counter.clone();
        let bytes_sent = self.bytes_sent.clone();

        let handle = tokio::spawn(async move {
            let marker = peek_marker(&stream).await;
            if &marker == b"PAIR" {
                let _ = pairing_tx.send(stream).await;
                return;
            }

            // Copy verifier data before I/O so a stalled handshake cannot
            // block roster reads or control operations.
            let trusted_devices = roster.lock().await.trusted_device_ids();
            let accepted =
                bounded_noise_accept(stream, &identity, trusted_devices, HANDSHAKE_TIMEOUT).await;

            match accepted {
                Ok((channel, peer)) => {
                    let generation = gen_counter.fetch_add(1, Ordering::Relaxed);
                    run_connection(
                        channel,
                        peer,
                        generation,
                        conn_evt_tx,
                        ping_interval,
                        silence_timeout,
                        bytes_sent,
                    )
                    .await;
                }
                Err(e) => {
                    tracing::warn!(error = %e, "inbound connection rejected");
                }
            }
        });
        self.track_task(handle);
    }

    async fn handle_conn_event(&mut self, evt: ConnEvent) {
        match evt {
            ConnEvent::Established {
                peer,
                outbound_tx,
                generation,
            } => {
                if self.revoked.contains(&peer) {
                    drop(outbound_tx);
                    return;
                }
                if self
                    .retired_generations
                    .get(&peer)
                    .is_some_and(|retired| generation <= *retired)
                {
                    drop(outbound_tx);
                    return;
                }
                match self.peers.get(&peer) {
                    None => {
                        // Brand-new peer: store it and surface Connected.
                        self.peers.insert(
                            peer,
                            PeerState {
                                outbound_tx,
                                generation,
                            },
                        );
                        let _ = self.events_tx.send(PeerEvent::Connected(peer)).await;
                    }
                    Some(existing) if generation > existing.generation => {
                        // Newest wins: this connection supersedes the live
                        // one. Overwriting drops the old `outbound_tx`, which
                        // winds the losing (older) connection task down. The
                        // peer is already Connected from the app's view, so no
                        // duplicate event is emitted.
                        self.peers.insert(
                            peer,
                            PeerState {
                                outbound_tx,
                                generation,
                            },
                        );
                    }
                    Some(_) => {
                        // Out-of-order Establishment from a connection that
                        // already lost the race (its generation is <= the
                        // live one). Reject it: dropping `outbound_tx` here
                        // winds the losing connection down and leaves the
                        // incumbent untouched, so a stale connection can never
                        // silently reinstate itself.
                        drop(outbound_tx);
                    }
                }
            }
            ConnEvent::Received {
                peer,
                generation,
                msg,
            } => {
                // Only surface traffic from the connection that currently owns
                // this peer, so a losing/superseded connection's in-flight
                // messages don't leak through mid-handover.
                let live = matches!(self.peers.get(&peer), Some(s) if s.generation == generation);
                if live {
                    if self.revoked.contains(&peer) {
                        return;
                    }
                    let _ = self
                        .events_tx
                        .send(PeerEvent::Received { from: peer, msg })
                        .await;
                }
            }
            ConnEvent::Closed { peer, generation } => {
                let still_current =
                    matches!(self.peers.get(&peer), Some(s) if s.generation == generation);
                if still_current {
                    self.peers.remove(&peer);
                    let _ = self.events_tx.send(PeerEvent::Disconnected(peer)).await;
                }
            }
        }
    }
}

async fn run_manager(
    mut inner: Inner,
    listener: TcpListener,
    mut cmd_rx: mpsc::Receiver<Command>,
    mut conn_evt_rx: mpsc::Receiver<ConnEvent>,
) {
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _addr)) => inner.spawn_incoming(stream),
                    Err(e) => tracing::warn!(error = %e, "listener accept error"),
                }
            }
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(cmd) => inner.handle_command(cmd).await,
                    None => break, // every handle dropped: shut down
                }
            }
            evt = conn_evt_rx.recv() => {
                match evt {
                    Some(evt) => inner.handle_conn_event(evt).await,
                    None => unreachable!("Inner holds a conn_evt_tx clone for its own lifetime"),
                }
            }
        }
    }

    tracing::debug!("peer manager shutting down; aborting background tasks");
    for task in inner.background_tasks.drain(..) {
        task.abort();
    }
    for (_, task) in inner.dialing.drain() {
        task.abort();
    }
}

async fn bounded_noise_accept<S>(
    stream: S,
    identity: &Identity,
    trusted_devices: HashSet<DeviceId>,
    timeout: Duration,
) -> Result<(SecureChannel<S>, DeviceId)>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    tokio::time::timeout(timeout, noise_accept(stream, identity, &trusted_devices))
        .await
        .map_err(|_| anyhow!("Noise accept handshake timed out"))?
}

async fn bounded_transport_write<F>(timeout: Duration, write: F) -> Result<()>
where
    F: std::future::Future<Output = Result<()>>,
{
    tokio::time::timeout(timeout, write)
        .await
        .map_err(|_| anyhow!("transport write timed out"))?
}

/// Per-message write deadline: the base latency budget plus an allowance that
/// scales with the payload size, so a multi-megabyte clipboard transfer isn't
/// torn down mid-flight on a normal (non-loopback) link, while a genuinely
/// wedged socket still fails in bounded time. The allowance is ~1 MiB/s, so a
/// full `MAX_CONTENT_BYTES` payload gets roughly a 16 s ceiling.
fn transport_write_timeout(payload_len: usize) -> Duration {
    TRANSPORT_WRITE_TIMEOUT + Duration::from_millis((payload_len / 1024) as u64)
}

/// Peeks (without consuming) up to the first 4 bytes of `stream`, retrying
/// briefly if they haven't all arrived yet. Used to route `PAIR`-prefixed
/// streams to the pairing seam before Noise `accept()` ever touches the
/// stream. Returns whatever was peeked (possibly all zeroes) if the peer
/// never sends 4 bytes or the stream errors.
async fn peek_marker(stream: &TcpStream) -> [u8; 4] {
    let mut buf = [0u8; 4];
    for _ in 0..25 {
        match stream.peek(&mut buf).await {
            Ok(n) if n >= 4 => return buf,
            Ok(_) => tokio::time::sleep(Duration::from_millis(5)).await,
            Err(_) => break,
        }
    }
    buf
}

/// Drives one live connection until it dies (I/O error, or the manager
/// dropping our outbound sender because a newer connection superseded us).
/// Handles `Ping`/`Pong` internally; everything else is forwarded to the
/// manager. Reports itself established, then closed, via `conn_evt_tx`.
async fn run_connection<S>(
    mut channel: SecureChannel<S>,
    peer: DeviceId,
    generation: u64,
    conn_evt_tx: mpsc::Sender<ConnEvent>,
    ping_interval: Duration,
    silence_timeout: Duration,
    bytes_sent: Arc<AtomicU64>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (outbound_tx, mut outbound_rx) = mpsc::channel::<OutboundMessage>(64);
    if conn_evt_tx
        .send(ConnEvent::Established {
            peer,
            outbound_tx,
            generation,
        })
        .await
        .is_err()
    {
        return; // manager already gone
    }

    // Two independent clocks:
    // * `last_recv` drives silence detection and is bumped only by *received*
    //   traffic — a peer that has gone quiet is dead regardless of what we're
    //   sending it.
    // * `last_traffic` drives the keepalive ping and is bumped by traffic in
    //   *either* direction, so a busy channel never accrues a full idle
    //   interval and therefore never gets a spurious ping; we ping only after
    //   a complete `ping_interval` with no traffic at all.
    let mut last_recv = Instant::now();
    let mut last_traffic = Instant::now();

    loop {
        let ping_at = last_traffic + ping_interval;
        let silence_at = last_recv + silence_timeout;

        tokio::select! {
            maybe_msg = outbound_rx.recv() => {
                match maybe_msg {
                    Some(outbound) => {
                        // Encode once here: the byte counter needs the length,
                        // the size-scaled write timeout needs it too, and
                        // `send_encoded` reuses these same bytes for framing.
                        let payload = clipsync_proto::encode(&outbound.message);
                        let payload_len = payload.len() as u64;
                        let timeout = transport_write_timeout(payload.len());
                        match bounded_transport_write(timeout, channel.send_encoded(&payload)).await {
                            Ok(()) => {
                                bytes_sent.fetch_add(payload_len, Ordering::Relaxed);
                                last_traffic = Instant::now();
                                if let Some(completion) = outbound.completion {
                                    let _ = completion.send(Ok(()));
                                }
                            }
                            Err(error) => {
                                if let Some(completion) = outbound.completion {
                                    let _ = completion.send(Err(anyhow!(
                                        "sending to peer {} failed: {error}",
                                        hex::encode(peer)
                                    )));
                                }
                                break;
                            }
                        }
                    }
                    None => break, // superseded or manager shut down
                }
            }
            recv_result = channel.recv() => {
                match recv_result {
                    Ok(Message::Ping) => {
                        last_recv = Instant::now();
                        if bounded_transport_write(TRANSPORT_WRITE_TIMEOUT, channel.send(&Message::Pong)).await.is_err() {
                            break;
                        }
                        bytes_sent.fetch_add(
                            clipsync_proto::encode(&Message::Pong).len() as u64,
                            Ordering::Relaxed,
                        );
                        last_traffic = Instant::now();
                    }
                    Ok(Message::Pong) => {
                        let now = Instant::now();
                        last_recv = now;
                        last_traffic = now;
                    }
                    Ok(msg) => {
                        let now = Instant::now();
                        last_recv = now;
                        last_traffic = now;
                        if conn_evt_tx
                            .send(ConnEvent::Received { peer, generation, msg })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(e) => {
                        tracing::debug!(?peer, error = %e, "connection closed");
                        break;
                    }
                }
            }
            _ = tokio::time::sleep_until(silence_at) => {
                tracing::info!(?peer, "no traffic within silence timeout; disconnecting");
                break;
            }
            _ = tokio::time::sleep_until(ping_at) => {
                if bounded_transport_write(TRANSPORT_WRITE_TIMEOUT, channel.send(&Message::Ping)).await.is_err() {
                    break;
                }
                bytes_sent.fetch_add(
                    clipsync_proto::encode(&Message::Ping).len() as u64,
                    Ordering::Relaxed,
                );
                last_traffic = Instant::now();
            }
        }
    }

    outbound_rx.close();
    while let Some(outbound) = outbound_rx.recv().await {
        if let Some(completion) = outbound.completion {
            let _ = completion.send(Err(anyhow!(
                "connection to peer {} closed before send",
                hex::encode(peer)
            )));
        }
    }

    let _ = conn_evt_tx
        .send(ConnEvent::Closed { peer, generation })
        .await;
}

/// Persistent per-peer task for the side responsible for dialing (the
/// lower `DeviceId`). Loops forever: connect, handshake, run the connection
/// until it dies, then reconnect with exponential backoff (reset to 1s on
/// every successful handshake). Only stops when aborted by the manager at
/// shutdown.
#[allow(clippy::too_many_arguments)]
async fn run_dial_loop(
    peer: DeviceId,
    addr: SocketAddr,
    identity: Identity,
    roster: Arc<Mutex<Roster>>,
    conn_evt_tx: mpsc::Sender<ConnEvent>,
    ping_interval: Duration,
    silence_timeout: Duration,
    initial_backoff: Duration,
    gen_counter: Arc<AtomicU64>,
    bytes_sent: Arc<AtomicU64>,
) {
    let mut backoff = initial_backoff;
    loop {
        let remote_public = {
            let guard = roster.lock().await;
            guard.get(&peer).map(|rec| rec.public_key)
        };
        let Some(remote_public) = remote_public else {
            tracing::warn!(?peer, "dial loop: peer not in roster; will retry");
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
            continue;
        };

        match TcpStream::connect(addr).await {
            Ok(stream) => match tokio::time::timeout(
                HANDSHAKE_TIMEOUT,
                noise_connect(stream, &identity, remote_public),
            )
            .await
            .map_err(|_| anyhow!("Noise connect handshake timed out"))
            .and_then(|result| result)
            {
                Ok(channel) => {
                    // A completed handshake is a success: reset the backoff
                    // so that if this connection later dies we reconnect
                    // starting from `initial_backoff` again. Crucially we do
                    // NOT skip the post-disconnect sleep below — a flapping or
                    // hostile peer that repeatedly connects then drops must
                    // still be dialed no faster than the backoff schedule,
                    // never in a zero-delay hot loop.
                    backoff = initial_backoff;
                    let generation = gen_counter.fetch_add(1, Ordering::Relaxed);
                    run_connection(
                        channel,
                        peer,
                        generation,
                        conn_evt_tx.clone(),
                        ping_interval,
                        silence_timeout,
                        bytes_sent.clone(),
                    )
                    .await;
                }
                Err(e) => tracing::warn!(?peer, error = %e, "noise handshake failed dialing peer"),
            },
            Err(e) => tracing::warn!(?peer, error = %e, "tcp connect to peer failed"),
        }
        // Applies after every path that reached here: TCP failure, handshake
        // failure, or a previously-live connection dropping.
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::roster::PeerRecord;
    use std::time::Duration as StdDuration;

    fn single_entry_roster(owner: &Identity) -> Arc<Mutex<Roster>> {
        let dir = tempfile::tempdir().unwrap().keep();
        let path = dir.join("known_peers.json");
        let mut roster = Roster::load_or_empty(path).unwrap();
        roster
            .add(PeerRecord {
                device_id: owner.device_id(),
                name: "peer".into(),
                public_key: owner.public(),
            })
            .unwrap();
        Arc::new(Mutex::new(roster))
    }

    /// Builds two rosters, each knowing only about the other identity.
    fn rosters_knowing_each_other(
        a: &Identity,
        b: &Identity,
    ) -> (Arc<Mutex<Roster>>, Arc<Mutex<Roster>>) {
        (single_entry_roster(b), single_entry_roster(a))
    }

    async fn next(rx: &mut mpsc::Receiver<PeerEvent>) -> PeerEvent {
        tokio::time::timeout(StdDuration::from_secs(5), rx.recv())
            .await
            .expect("timed out waiting for a PeerEvent")
            .expect("event channel closed unexpectedly")
    }

    #[tokio::test]
    async fn managers_connect_and_broadcast() {
        let (x, y) = (Identity::generate(), Identity::generate());
        // Deterministic roles: `a` is always the lower-DeviceId side, so it's
        // always the one that dials per the manager's dial rule, regardless
        // of which of `x`/`y` happened to generate the lower id.
        let (a_id, b_id) = if x.device_id() < y.device_id() {
            (x, y)
        } else {
            (y, x)
        };
        let (roster_a, roster_b) = rosters_knowing_each_other(&a_id, &b_id);
        let b_dev = b_id.device_id();
        let (port_b, _hb, mut evs_b) =
            PeerManager::start(b_id.clone(), roster_b, "127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
        let (_pa, ha, mut evs_a) =
            PeerManager::start(a_id, roster_a, "127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
        ha.add_peer_addr(b_dev, ([127, 0, 0, 1], port_b).into())
            .await;
        assert!(matches!(next(&mut evs_a).await, PeerEvent::Connected(_)));
        assert!(matches!(next(&mut evs_b).await, PeerEvent::Connected(_)));
        ha.broadcast(Message::Announce {
            seq: 1,
            timestamp_ms: 1,
            content_hash: [0; 32],
            size: 0,
        })
        .await;
        assert!(matches!(
            next(&mut evs_b).await,
            PeerEvent::Received {
                msg: Message::Announce { .. },
                ..
            }
        ));
    }

    #[tokio::test]
    async fn silent_peer_is_disconnected_after_timeout() {
        // Real manager under test (`b`), fast timing so the test stays quick.
        let a_id = Identity::generate();
        let b_id = Identity::generate();
        let roster_b = single_entry_roster(&a_id);
        let (port_b, _hb, mut evs_b) = PeerManager::start_with_timing(
            b_id.clone(),
            roster_b,
            "127.0.0.1:0".parse().unwrap(),
            StdDuration::from_millis(50),
            StdDuration::from_millis(150),
            StdDuration::from_millis(50),
        )
        .await
        .unwrap();

        // Fake peer: completes the Noise handshake as initiator, then goes
        // completely silent (no reads, no writes, socket stays open) —
        // exactly the "hung peer" scenario liveness detection exists for.
        let stream = TcpStream::connect(("127.0.0.1", port_b)).await.unwrap();
        let _channel = noise_connect(stream, &a_id, b_id.public()).await.unwrap();

        assert!(matches!(next(&mut evs_b).await, PeerEvent::Connected(_)));
        assert!(matches!(next(&mut evs_b).await, PeerEvent::Disconnected(_)));
        // Keep the fake peer's channel alive until after assertions so the
        // socket isn't closed out from under the manager mid-test (that
        // would test EOF handling instead of silence-timeout handling).
        drop(_channel);
    }

    #[tokio::test]
    async fn reconnect_waits_backoff_after_disconnect() {
        // The manager under test must be the dialing side, so give it the
        // lower DeviceId.
        let (p, q) = (Identity::generate(), Identity::generate());
        let (m_id, peer_id) = if p.device_id() < q.device_id() {
            (p, q)
        } else {
            (q, p)
        };

        // Fake peer listener: accepts, completes the Noise handshake as
        // responder, then immediately drops the connection — a peer that
        // keeps flapping. Records the wall-clock time of every inbound accept
        // so the test can measure the delay between successive dials.
        let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_port = peer_listener.local_addr().unwrap().port();
        let roster_knowing_m = single_entry_roster(&m_id);
        let peer_identity = peer_id.clone();
        let (acc_tx, mut acc_rx) = mpsc::channel::<std::time::Instant>(8);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = peer_listener.accept().await else {
                    break;
                };
                let _ = acc_tx.send(std::time::Instant::now()).await;
                let trusted = roster_knowing_m.lock().await.trusted_device_ids();
                let res = noise_accept(stream, &peer_identity, &trusted).await;
                drop(res); // drop channel + stream => peer disconnects
            }
        });

        let initial_backoff = StdDuration::from_millis(200);
        let (_port_m, hm, _evs) = PeerManager::start_with_timing(
            m_id,
            single_entry_roster(&peer_id),
            "127.0.0.1:0".parse().unwrap(),
            StdDuration::from_secs(10), // ping — irrelevant to this test
            StdDuration::from_secs(30), // silence — irrelevant to this test
            initial_backoff,
        )
        .await
        .unwrap();

        hm.add_peer_addr(peer_id.device_id(), ([127, 0, 0, 1], peer_port).into())
            .await;

        let t1 = tokio::time::timeout(StdDuration::from_secs(5), acc_rx.recv())
            .await
            .expect("timed out waiting for first dial")
            .expect("accept channel closed");
        let t2 = tokio::time::timeout(StdDuration::from_secs(5), acc_rx.recv())
            .await
            .expect("timed out waiting for reconnect dial")
            .expect("accept channel closed");

        let gap = t2.duration_since(t1);
        assert!(
            gap >= StdDuration::from_millis(150),
            "reconnect must wait ~initial_backoff after a disconnect; gap was {gap:?}"
        );
    }

    #[tokio::test]
    async fn pair_prefixed_stream_is_routed_to_pairing_channel() {
        let id = Identity::generate();
        let roster = single_entry_roster(&Identity::generate());
        let (port, handle, mut evs) = PeerManager::start_with_timing(
            id,
            roster,
            "127.0.0.1:0".parse().unwrap(),
            StdDuration::from_secs(10),
            StdDuration::from_secs(30),
            StdDuration::from_secs(1),
        )
        .await
        .unwrap();

        let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        use tokio::io::AsyncWriteExt;
        client.write_all(b"PAIRxxxx").await.unwrap();

        let routed = tokio::time::timeout(StdDuration::from_secs(5), handle.next_pairing_stream())
            .await
            .expect("timed out waiting for pairing stream")
            .expect("manager shut down without routing the stream");
        drop(routed);

        // Never surfaced as a PeerEvent.
        let res = tokio::time::timeout(StdDuration::from_millis(100), evs.recv()).await;
        assert!(res.is_err(), "PAIR stream must not produce a PeerEvent");
    }

    #[tokio::test]
    async fn removing_peer_revokes_live_channel_and_dial_state() {
        let identity = Identity::generate();
        let peer = Identity::generate();
        let roster = single_entry_roster(&peer);
        let (events_tx, mut events_rx) = mpsc::channel(8);
        let (conn_evt_tx, _conn_evt_rx) = mpsc::channel(8);
        let (pairing_tx, _pairing_rx) = mpsc::channel(1);
        let (outbound_tx, mut outbound_rx) = mpsc::channel(1);
        let dial = tokio::spawn(std::future::pending::<()>());
        let mut inner = Inner {
            my_id: identity.device_id(),
            identity,
            roster,
            peers: HashMap::from([(
                peer.device_id(),
                PeerState {
                    outbound_tx,
                    generation: 1,
                },
            )]),
            addrs: HashMap::from([(peer.device_id(), "127.0.0.1:9".parse().unwrap())]),
            dialing: HashMap::from([(peer.device_id(), dial)]),
            revoked: HashSet::new(),
            retired_generations: HashMap::new(),
            events_tx,
            conn_evt_tx,
            pairing_tx,
            ping_interval: PROD_PING_INTERVAL,
            silence_timeout: PROD_SILENCE_TIMEOUT,
            initial_backoff: INITIAL_BACKOFF,
            gen_counter: Arc::new(AtomicU64::new(2)),
            bytes_sent: Arc::new(AtomicU64::new(0)),
            background_tasks: Vec::new(),
        };

        inner.handle_remove_peer(peer.device_id()).await;

        assert!(!inner.peers.contains_key(&peer.device_id()));
        assert!(!inner.addrs.contains_key(&peer.device_id()));
        assert!(!inner.dialing.contains_key(&peer.device_id()));
        assert!(inner.revoked.contains(&peer.device_id()));
        assert!(outbound_rx.recv().await.is_none());
        assert!(matches!(
            events_rx.recv().await,
            Some(PeerEvent::Disconnected(id)) if id == peer.device_id()
        ));
    }

    #[tokio::test]
    async fn changed_address_restarts_existing_dial_loop() {
        let (identity, peer) = loop {
            let a = Identity::generate();
            let b = Identity::generate();
            if a.device_id() < b.device_id() {
                break (a, b);
            }
        };
        let roster = single_entry_roster(&peer);
        let (events_tx, _events_rx) = mpsc::channel(8);
        let (conn_evt_tx, _conn_evt_rx) = mpsc::channel(8);
        let (pairing_tx, _pairing_rx) = mpsc::channel(1);
        let mut inner = Inner {
            my_id: identity.device_id(),
            identity,
            roster,
            peers: HashMap::new(),
            addrs: HashMap::new(),
            dialing: HashMap::new(),
            revoked: HashSet::new(),
            retired_generations: HashMap::new(),
            events_tx,
            conn_evt_tx,
            pairing_tx,
            ping_interval: PROD_PING_INTERVAL,
            silence_timeout: PROD_SILENCE_TIMEOUT,
            initial_backoff: INITIAL_BACKOFF,
            gen_counter: Arc::new(AtomicU64::new(0)),
            bytes_sent: Arc::new(AtomicU64::new(0)),
            background_tasks: Vec::new(),
        };

        inner
            .handle_add_peer_addr(peer.device_id(), "127.0.0.1:9".parse().unwrap())
            .await;
        let first = inner.dialing[&peer.device_id()].abort_handle();
        inner
            .handle_add_peer_addr(peer.device_id(), "127.0.0.1:10".parse().unwrap())
            .await;
        tokio::task::yield_now().await;

        assert_eq!(
            inner.addrs[&peer.device_id()],
            "127.0.0.1:10".parse().unwrap()
        );
        assert!(first.is_finished());
        assert!(inner.dialing.contains_key(&peer.device_id()));
    }

    #[tokio::test]
    async fn stalled_noise_accept_is_bounded_without_holding_roster_lock() {
        let identity = Identity::generate();
        let roster = single_entry_roster(&Identity::generate());
        let trusted = {
            let guard = roster.lock().await;
            guard.trusted_device_ids()
        };
        let (_client, server) = tokio::io::duplex(64);

        let result =
            bounded_noise_accept(server, &identity, trusted, Duration::from_millis(10)).await;
        let Err(error) = result else {
            panic!("stalled handshake unexpectedly succeeded")
        };
        assert!(error.to_string().contains("timed out"));
        assert!(roster.try_lock().is_ok());
    }

    #[tokio::test]
    async fn send_to_waits_for_transport_write_result() {
        let identity = Identity::generate();
        let peer = Identity::generate();
        let roster = single_entry_roster(&peer);
        let (events_tx, _events_rx) = mpsc::channel(8);
        let (conn_evt_tx, _conn_evt_rx) = mpsc::channel(8);
        let (pairing_tx, _pairing_rx) = mpsc::channel(1);
        let (outbound_tx, mut outbound_rx) = mpsc::channel(1);
        let mut inner = Inner {
            my_id: identity.device_id(),
            identity,
            roster,
            peers: HashMap::from([(
                peer.device_id(),
                PeerState {
                    outbound_tx,
                    generation: 1,
                },
            )]),
            addrs: HashMap::new(),
            dialing: HashMap::new(),
            revoked: HashSet::new(),
            retired_generations: HashMap::new(),
            events_tx,
            conn_evt_tx,
            pairing_tx,
            ping_interval: PROD_PING_INTERVAL,
            silence_timeout: PROD_SILENCE_TIMEOUT,
            initial_backoff: INITIAL_BACKOFF,
            gen_counter: Arc::new(AtomicU64::new(0)),
            bytes_sent: Arc::new(AtomicU64::new(0)),
            background_tasks: Vec::new(),
        };
        let (reply_tx, mut reply_rx) = oneshot::channel();

        inner
            .handle_command(Command::SendTo(peer.device_id(), Message::Ping, reply_tx))
            .await;

        assert!(matches!(
            reply_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        let outbound = outbound_rx.recv().await.unwrap();
        assert_eq!(outbound.message, Message::Ping);
        outbound.completion.unwrap().send(Ok(())).unwrap();
        assert!(reply_rx.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn stalled_transport_completion_is_bounded_for_core_caller() {
        let (cmd_tx, mut cmd_rx) = mpsc::channel(1);
        let (_pairing_tx, pairing_rx) = mpsc::channel(1);
        let handle = PeerManagerHandle {
            cmd_tx,
            pairing_rx: Arc::new(Mutex::new(pairing_rx)),
            bytes_sent: Arc::new(AtomicU64::new(0)),
        };
        let manager = tokio::spawn(async move {
            let Some(Command::SendTo(_, _, completion)) = cmd_rx.recv().await else {
                panic!("expected SendTo")
            };
            let _completion = completion;
            std::future::pending::<()>().await;
        });

        let result = tokio::time::timeout(
            Duration::from_millis(300),
            handle.send_to([7; 32], Message::Ping),
        )
        .await;
        manager.abort();

        let result = result.expect("send_to exceeded the clipboard fetch budget");
        assert!(result.unwrap_err().to_string().contains("timed out"));
    }

    #[tokio::test]
    async fn broadcast_does_not_wait_on_saturated_manager_queue() {
        let (cmd_tx, _cmd_rx) = mpsc::channel(1);
        cmd_tx.try_send(Command::Broadcast(Message::Ping)).unwrap();
        let (_pairing_tx, pairing_rx) = mpsc::channel(1);
        let handle = PeerManagerHandle {
            cmd_tx,
            pairing_rx: Arc::new(Mutex::new(pairing_rx)),
            bytes_sent: Arc::new(AtomicU64::new(0)),
        };

        tokio::time::timeout(Duration::from_millis(50), handle.broadcast(Message::Ping))
            .await
            .expect("broadcast blocked on manager backpressure");
    }

    #[tokio::test]
    async fn stalled_keepalive_write_returns_to_liveness_loop() {
        let result = bounded_transport_write(
            TRANSPORT_WRITE_TIMEOUT,
            std::future::pending::<Result<()>>(),
        )
        .await;
        assert!(result.unwrap_err().to_string().contains("timed out"));
    }

    #[tokio::test]
    async fn live_address_change_emits_disconnect_then_connected_generation() {
        let (identity, peer) = loop {
            let a = Identity::generate();
            let b = Identity::generate();
            if a.device_id() < b.device_id() {
                break (a, b);
            }
        };
        let roster = single_entry_roster(&peer);
        let (events_tx, mut events_rx) = mpsc::channel(8);
        let (conn_evt_tx, _conn_evt_rx) = mpsc::channel(8);
        let (pairing_tx, _pairing_rx) = mpsc::channel(1);
        let (old_tx, mut old_rx) = mpsc::channel(1);
        let dial = tokio::spawn(std::future::pending::<()>());
        let mut inner = Inner {
            my_id: identity.device_id(),
            identity,
            roster,
            peers: HashMap::from([(
                peer.device_id(),
                PeerState {
                    outbound_tx: old_tx,
                    generation: 1,
                },
            )]),
            addrs: HashMap::from([(peer.device_id(), "127.0.0.1:9".parse().unwrap())]),
            dialing: HashMap::from([(peer.device_id(), dial)]),
            revoked: HashSet::new(),
            retired_generations: HashMap::new(),
            events_tx,
            conn_evt_tx,
            pairing_tx,
            ping_interval: PROD_PING_INTERVAL,
            silence_timeout: PROD_SILENCE_TIMEOUT,
            initial_backoff: INITIAL_BACKOFF,
            gen_counter: Arc::new(AtomicU64::new(2)),
            bytes_sent: Arc::new(AtomicU64::new(0)),
            background_tasks: Vec::new(),
        };

        inner
            .handle_add_peer_addr(peer.device_id(), "127.0.0.1:10".parse().unwrap())
            .await;
        assert!(old_rx.recv().await.is_none());
        assert!(matches!(
            events_rx.recv().await,
            Some(PeerEvent::Disconnected(id)) if id == peer.device_id()
        ));

        let (stale_tx, _stale_rx) = mpsc::channel(1);
        inner
            .handle_conn_event(ConnEvent::Established {
                peer: peer.device_id(),
                outbound_tx: stale_tx,
                generation: 1,
            })
            .await;
        assert!(!inner.peers.contains_key(&peer.device_id()));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), events_rx.recv())
                .await
                .is_err()
        );

        let (new_tx, _new_rx) = mpsc::channel(1);
        inner
            .handle_conn_event(ConnEvent::Established {
                peer: peer.device_id(),
                outbound_tx: new_tx,
                generation: 2,
            })
            .await;
        assert!(matches!(
            events_rx.recv().await,
            Some(PeerEvent::Connected(id)) if id == peer.device_id()
        ));
        assert_eq!(inner.peers[&peer.device_id()].generation, 2);
    }
}
