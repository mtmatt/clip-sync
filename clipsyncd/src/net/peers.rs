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
//! generation number from a shared counter. When a new connection for a
//! peer supersedes an old one, the manager simply replaces the map entry;
//! the old connection task notices its outbound channel has been dropped
//! (its `Sender` was the one just replaced) and winds itself down. A
//! `Closed` notification from a connection is only honored if its
//! generation still matches the live entry, so a late notification from a
//! connection that already lost a race can't clobber the entry that beat
//! it.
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
}

impl PeerManager {
    /// Binds a TCP listener; returns the bound port, a handle, and the event stream.
    /// Uses production timing (10s ping / 30s silence).
    pub async fn start(
        id: Identity,
        roster: Arc<Mutex<Roster>>,
        listen: SocketAddr,
    ) -> Result<(u16, PeerManagerHandle, mpsc::Receiver<PeerEvent>)> {
        Self::start_with_timing(id, roster, listen, PROD_PING_INTERVAL, PROD_SILENCE_TIMEOUT).await
    }

    /// Like [`PeerManager::start`] but with injectable ping/silence timing,
    /// for fast tests.
    pub async fn start_with_timing(
        id: Identity,
        roster: Arc<Mutex<Roster>>,
        listen: SocketAddr,
        ping_interval: Duration,
        silence_timeout: Duration,
    ) -> Result<(u16, PeerManagerHandle, mpsc::Receiver<PeerEvent>)> {
        let listener = TcpListener::bind(listen).await?;
        let port = listener.local_addr()?.port();
        let my_id = id.device_id();

        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (events_tx, events_rx) = mpsc::channel(256);
        let (conn_evt_tx, conn_evt_rx) = mpsc::channel(256);
        let (pairing_tx, pairing_rx) = mpsc::channel(8);

        let inner = Inner {
            my_id,
            identity: id,
            roster,
            peers: HashMap::new(),
            addrs: HashMap::new(),
            dialing: HashSet::new(),
            events_tx,
            conn_evt_tx,
            pairing_tx,
            ping_interval,
            silence_timeout,
            gen_counter: Arc::new(AtomicU64::new(0)),
            background_tasks: Vec::new(),
        };

        tokio::spawn(run_manager(inner, listener, cmd_rx, conn_evt_rx));

        let handle = PeerManagerHandle {
            cmd_tx,
            pairing_rx: Arc::new(Mutex::new(pairing_rx)),
        };
        Ok((port, handle, events_rx))
    }
}

impl PeerManagerHandle {
    /// Broadcasts `msg` to all currently connected peers. Best-effort: a
    /// peer whose outbound queue is full is skipped rather than blocking.
    pub async fn broadcast(&self, msg: Message) {
        let _ = self.cmd_tx.send(Command::Broadcast(msg)).await;
    }

    /// Sends `msg` to a single connected peer.
    pub async fn send_to(&self, peer: DeviceId, msg: Message) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::SendTo(peer, msg, tx))
            .await
            .map_err(|_| anyhow!("peer manager has shut down"))?;
        rx.await
            .map_err(|_| anyhow!("peer manager has shut down"))?
    }

    /// Tells the manager about a candidate address for `peer` (typically
    /// from discovery). Triggers a dial only if we are the lower-`DeviceId`
    /// side of the pair; otherwise the address is recorded but unused.
    pub async fn add_peer_addr(&self, peer: DeviceId, addr: SocketAddr) {
        let _ = self.cmd_tx.send(Command::AddPeerAddr(peer, addr)).await;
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
}

/// Commands sent from a [`PeerManagerHandle`] to the manager task.
enum Command {
    Broadcast(Message),
    SendTo(DeviceId, Message, oneshot::Sender<Result<()>>),
    AddPeerAddr(DeviceId, SocketAddr),
    Connected(oneshot::Sender<Vec<DeviceId>>),
}

/// Events sent from per-connection tasks (dial-loop or accept-spawned) to
/// the manager task.
enum ConnEvent {
    Established {
        peer: DeviceId,
        outbound_tx: mpsc::Sender<Message>,
        generation: u64,
    },
    Received {
        peer: DeviceId,
        msg: Message,
    },
    Closed {
        peer: DeviceId,
        generation: u64,
    },
}

/// State for one currently-connected peer, as tracked by the manager task.
struct PeerState {
    outbound_tx: mpsc::Sender<Message>,
    generation: u64,
}

/// All state owned exclusively by the manager task.
struct Inner {
    my_id: DeviceId,
    identity: Identity,
    roster: Arc<Mutex<Roster>>,
    peers: HashMap<DeviceId, PeerState>,
    /// Known candidate addresses, recorded from `add_peer_addr`. Currently
    /// write-mostly: the dial decision is made (and the address captured
    /// into the spawned dial loop) at the moment `add_peer_addr` first
    /// arrives for a peer we're responsible for dialing. Kept as manager
    /// state per the plan ("central task owns ... the known-address map")
    /// and as the natural place a future address-refresh policy would read
    /// from.
    addrs: HashMap<DeviceId, SocketAddr>,
    /// Peers for which a dial-loop task has already been spawned, so a
    /// repeated `add_peer_addr` doesn't spawn a second one.
    dialing: HashSet<DeviceId>,
    events_tx: mpsc::Sender<PeerEvent>,
    conn_evt_tx: mpsc::Sender<ConnEvent>,
    pairing_tx: mpsc::Sender<TcpStream>,
    ping_interval: Duration,
    silence_timeout: Duration,
    /// Shared globally-unique connection generation counter; incremented by
    /// whichever task (dial loop or accept handler) completes a handshake.
    gen_counter: Arc<AtomicU64>,
    /// Every background task ever spawned by this manager (dial loops and
    /// per-connection accept handlers), so shutdown can abort all of them.
    /// Not pruned as tasks finish on their own — acceptable for a
    /// process-lifetime daemon; see module docs on shutdown.
    background_tasks: Vec<JoinHandle<()>>,
}

impl Inner {
    fn handle_command(&mut self, cmd: Command) {
        match cmd {
            Command::Broadcast(msg) => {
                for state in self.peers.values() {
                    let _ = state.outbound_tx.try_send(msg.clone());
                }
            }
            Command::SendTo(peer, msg, reply) => {
                let result = match self.peers.get(&peer) {
                    Some(state) => state.outbound_tx.try_send(msg).map_err(|_| {
                        anyhow!(
                            "outbound queue to peer {} is full or closing",
                            hex::encode(peer)
                        )
                    }),
                    None => Err(anyhow!("peer {} is not connected", hex::encode(peer))),
                };
                let _ = reply.send(result);
            }
            Command::AddPeerAddr(peer, addr) => self.handle_add_peer_addr(peer, addr),
            Command::Connected(reply) => {
                let _ = reply.send(self.peers.keys().copied().collect());
            }
        }
    }

    fn handle_add_peer_addr(&mut self, peer: DeviceId, addr: SocketAddr) {
        self.addrs.insert(peer, addr);
        if peer == self.my_id || self.my_id > peer {
            // Either bogus (our own id) or we're the higher-id side of this
            // pair: per the dial rule, we wait to be dialed instead.
            return;
        }
        if !self.dialing.insert(peer) {
            return; // a dial loop for this peer is already running
        }
        let handle = tokio::spawn(run_dial_loop(
            peer,
            addr,
            self.identity.clone(),
            self.roster.clone(),
            self.conn_evt_tx.clone(),
            self.ping_interval,
            self.silence_timeout,
            self.gen_counter.clone(),
        ));
        self.background_tasks.push(handle);
    }

    fn spawn_incoming(&mut self, stream: TcpStream) {
        let identity = self.identity.clone();
        let roster = self.roster.clone();
        let conn_evt_tx = self.conn_evt_tx.clone();
        let pairing_tx = self.pairing_tx.clone();
        let ping_interval = self.ping_interval;
        let silence_timeout = self.silence_timeout;
        let gen_counter = self.gen_counter.clone();

        let handle = tokio::spawn(async move {
            let marker = peek_marker(&stream).await;
            if &marker == b"PAIR" {
                let _ = pairing_tx.send(stream).await;
                return;
            }

            // Held for the duration of the handshake (accept()'s signature
            // takes a plain `&Roster`, so the lock can't be released
            // mid-call). A slow or malicious inbound connection therefore
            // delays other roster readers for as long as its handshake
            // takes; see task report for discussion.
            let roster_guard = roster.lock().await;
            let accepted = noise_accept(stream, &identity, &roster_guard).await;
            drop(roster_guard);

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
                    )
                    .await;
                }
                Err(e) => {
                    tracing::warn!(error = %e, "inbound connection rejected");
                }
            }
        });
        self.background_tasks.push(handle);
    }

    async fn handle_conn_event(&mut self, evt: ConnEvent) {
        match evt {
            ConnEvent::Established {
                peer,
                outbound_tx,
                generation,
            } => {
                let is_new = !self.peers.contains_key(&peer);
                // Replacing the map entry drops the old `outbound_tx` (if
                // any), which signals the superseded connection task to
                // shut itself down — see module docs.
                self.peers.insert(
                    peer,
                    PeerState {
                        outbound_tx,
                        generation,
                    },
                );
                if is_new {
                    let _ = self.events_tx.send(PeerEvent::Connected(peer)).await;
                }
            }
            ConnEvent::Received { peer, msg } => {
                let _ = self
                    .events_tx
                    .send(PeerEvent::Received { from: peer, msg })
                    .await;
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
                    Some(cmd) => inner.handle_command(cmd),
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
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (outbound_tx, mut outbound_rx) = mpsc::channel::<Message>(64);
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

    let mut last_activity = Instant::now();
    let mut ticker = tokio::time::interval(ping_interval);
    ticker.tick().await; // consume the immediate first tick

    loop {
        tokio::select! {
            maybe_msg = outbound_rx.recv() => {
                match maybe_msg {
                    Some(msg) => {
                        if channel.send(&msg).await.is_err() {
                            break;
                        }
                    }
                    None => break, // superseded or manager shut down
                }
            }
            recv_result = channel.recv() => {
                match recv_result {
                    Ok(Message::Ping) => {
                        last_activity = Instant::now();
                        if channel.send(&Message::Pong).await.is_err() {
                            break;
                        }
                    }
                    Ok(Message::Pong) => {
                        last_activity = Instant::now();
                    }
                    Ok(msg) => {
                        last_activity = Instant::now();
                        if conn_evt_tx.send(ConnEvent::Received { peer, msg }).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        tracing::debug!(?peer, error = %e, "connection closed");
                        break;
                    }
                }
            }
            _ = ticker.tick() => {
                if last_activity.elapsed() >= silence_timeout {
                    tracing::info!(?peer, "no traffic within silence timeout; disconnecting");
                    break;
                }
                if channel.send(&Message::Ping).await.is_err() {
                    break;
                }
            }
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
    gen_counter: Arc<AtomicU64>,
) {
    let mut backoff = INITIAL_BACKOFF;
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
            Ok(stream) => match noise_connect(stream, &identity, remote_public).await {
                Ok(channel) => {
                    backoff = INITIAL_BACKOFF;
                    let generation = gen_counter.fetch_add(1, Ordering::Relaxed);
                    run_connection(
                        channel,
                        peer,
                        generation,
                        conn_evt_tx.clone(),
                        ping_interval,
                        silence_timeout,
                    )
                    .await;
                    continue;
                }
                Err(e) => tracing::warn!(?peer, error = %e, "noise handshake failed dialing peer"),
            },
            Err(e) => tracing::warn!(?peer, error = %e, "tcp connect to peer failed"),
        }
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
    async fn pair_prefixed_stream_is_routed_to_pairing_channel() {
        let id = Identity::generate();
        let roster = single_entry_roster(&Identity::generate());
        let (port, handle, mut evs) = PeerManager::start_with_timing(
            id,
            roster,
            "127.0.0.1:0".parse().unwrap(),
            StdDuration::from_secs(10),
            StdDuration::from_secs(30),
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
}
