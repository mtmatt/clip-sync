use crate::backend::{BackendCmd, BackendEvent, ClipboardBackend};
use crate::config::Config;
use crate::control::{self, ControlBackend, ControlRequest};
use crate::discovery::{Discovery, DiscoveryEvent};
use crate::engine::{Action, AnnounceData, Engine, RemoteAnnounceDisposition};
use crate::identity::Identity;
use crate::net::pairing::{generate_code, pair_host, pair_join, PairPayload};
use crate::net::peers::{PeerEvent, PeerManager, PeerManagerHandle};
use crate::roster::{PeerRecord, Roster};
use anyhow::{anyhow, Context, Result};
use clipsync_proto::{DeviceId, Message};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::task::JoinHandle;

const FETCH_BUDGET: Duration = Duration::from_millis(300);
const PAIRING_WINDOW: Duration = Duration::from_secs(120);
const MAX_PAIRING_FAILURES: u8 = 3;
const PAIR_OPERATION_TIMEOUT: Duration = Duration::from_secs(6);
const BACKEND_READ_TIMEOUT: Duration = Duration::from_secs(1);

pub struct DaemonBuilder<B = ()> {
    config: Config,
    backend: Option<B>,
    disable_mdns: bool,
    fetch_budget: Duration,
}

impl DaemonBuilder<()> {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            backend: None,
            disable_mdns: false,
            fetch_budget: FETCH_BUDGET,
        }
    }
}

impl<B> DaemonBuilder<B> {
    pub fn backend<C: ClipboardBackend>(self, backend: C) -> DaemonBuilder<C> {
        DaemonBuilder {
            config: self.config,
            backend: Some(backend),
            disable_mdns: self.disable_mdns,
            fetch_budget: self.fetch_budget,
        }
    }

    pub fn no_mdns(mut self) -> Self {
        self.disable_mdns = true;
        self
    }

    /// Overrides the paste-fetch timeout. Production uses the default
    /// [`FETCH_BUDGET`]; tests that transfer large payloads over a loaded CI
    /// runner raise it so a legitimately slow fetch isn't mistaken for a dead
    /// peer, and tests exercising the timeout itself lower it.
    pub fn fetch_budget(mut self, budget: Duration) -> Self {
        self.fetch_budget = budget;
        self
    }
}

impl<B: ClipboardBackend> DaemonBuilder<B> {
    pub async fn run(self) -> Result<DaemonHandle> {
        let backend = self
            .backend
            .ok_or_else(|| anyhow!("backend not configured"))?;
        std::fs::create_dir_all(&self.config.data_dir)
            .with_context(|| format!("creating {}", self.config.data_dir.display()))?;
        let identity = Identity::load_or_generate(&self.config.data_dir.join("identity.key"))?;
        let device_id = identity.device_id();
        let fingerprint = identity.fingerprint();
        let roster = Arc::new(Mutex::new(Roster::load_or_empty(
            self.config.data_dir.join("known_peers.json"),
        )?));
        let control_listener = control::bind_control_socket(&self.config.socket_path).await?;
        let (backend_tx, backend_rx) = backend.start();
        let listen_addr = SocketAddr::from(([0, 0, 0, 0], self.config.listen_port));
        let (port, peer_handle, peer_rx) =
            PeerManager::start(identity.clone(), roster.clone(), listen_addr).await?;
        let (discovery, discovery_rx) = if self.disable_mdns {
            (None, None)
        } else {
            let (discovery, rx) = Discovery::start(device_id, &self.config.device_name, port)?;
            (Some(discovery), Some(rx))
        };
        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (control_tx, control_rx) = mpsc::channel(64);
        let control_cmd_tx = cmd_tx.clone();
        let control_task = tokio::spawn(async move {
            let result = control::serve_bound(
                control_listener,
                ControlBackend {
                    requests: control_tx,
                },
            )
            .await;
            if let Err(error) = &result {
                let _ = control_cmd_tx
                    .send(DaemonCommand::ControlFailed(error.to_string()))
                    .await;
            }
            result
        });
        let pairing_bridge = spawn_pairing_bridge(peer_handle.clone(), cmd_tx.clone());
        let core = Core {
            config: self.config,
            identity,
            fingerprint,
            roster,
            backend_tx,
            backend_rx,
            peer_handle: peer_handle.clone(),
            peer_rx,
            discovery,
            discovery_rx,
            control_rx,
            cmd_rx,
            cmd_tx: cmd_tx.clone(),
            engine: Engine::new(device_id),
            connected: HashSet::new(),
            discovered: HashMap::new(),
            last_sync: None,
            last_error: None,
            pairing: None,
            active_join: None,
            host_pairing_in_flight: false,
            next_pairing_generation: 0,
            fetch_budget: self.fetch_budget,
        };
        let (fatal_tx, fatal_rx) = mpsc::channel(1);
        let core_task = tokio::spawn(async move {
            let result = core.run().await;
            if let Err(error) = &result {
                let _ = fatal_tx.send(error.to_string()).await;
            }
            result
        });

        Ok(DaemonHandle {
            port,
            device_id,
            cmd_tx,
            peer_handle,
            fatal_rx,
            tasks: vec![control_task, pairing_bridge, core_task],
        })
    }
}

pub struct DaemonHandle {
    pub port: u16,
    pub device_id: DeviceId,
    cmd_tx: mpsc::Sender<DaemonCommand>,
    peer_handle: PeerManagerHandle,
    fatal_rx: mpsc::Receiver<String>,
    tasks: Vec<JoinHandle<Result<()>>>,
}

impl DaemonHandle {
    pub async fn add_peer_addr(&self, id: DeviceId, addr: SocketAddr) {
        let _ = self.cmd_tx.send(DaemonCommand::AddPeerAddr(id, addr)).await;
    }

    pub fn bytes_sent(&self) -> u64 {
        self.peer_handle.bytes_sent()
    }

    pub async fn wait_for_failure(&mut self) -> String {
        self.fatal_rx
            .recv()
            .await
            .unwrap_or_else(|| "daemon core stopped unexpectedly".to_owned())
    }

    pub async fn shutdown(mut self) {
        let (tx, rx) = oneshot::channel();
        let _ = self.cmd_tx.send(DaemonCommand::Shutdown(tx)).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), rx).await;
        for task in self.tasks.drain(..) {
            task.abort();
        }
    }
}

#[derive(Debug, Clone)]
struct DiscoveredPeer {
    name: String,
    addr: SocketAddr,
    pairing: bool,
}

#[derive(Debug, Clone)]
struct LastSync {
    time_ms: u64,
    direction: &'static str,
    peer: String,
}

struct PairingSession {
    generation: u64,
    code: String,
    deadline: tokio::time::Instant,
    failed_attempts: u8,
}

impl PairingSession {
    fn accepts_completion(&self, generation: u64, now: tokio::time::Instant) -> bool {
        self.generation == generation && now < self.deadline
    }
}

struct PairingOperation {
    generation: u64,
    deadline: tokio::time::Instant,
}

impl PairingOperation {
    fn accepts_completion(&self, generation: u64, now: tokio::time::Instant) -> bool {
        self.generation == generation && now < self.deadline
    }
}

enum DaemonCommand {
    AddPeerAddr(DeviceId, SocketAddr),
    PairingStream(TcpStream),
    PairJoinFinished {
        generation: u64,
        device_id: DeviceId,
        addr: SocketAddr,
        result: Result<PairPayload>,
        reply: oneshot::Sender<Value>,
    },
    PairHostFinished {
        generation: u64,
        result: Result<PairPayload>,
    },
    FetchTimeout(u64),
    ControlFailed(String),
    Shutdown(oneshot::Sender<()>),
}

impl DaemonCommand {
    fn fatal_error(&self) -> Option<anyhow::Error> {
        match self {
            Self::ControlFailed(message) => Some(anyhow!("control listener failed: {message}")),
            _ => None,
        }
    }
}

struct Core {
    config: Config,
    identity: Identity,
    fingerprint: String,
    roster: Arc<Mutex<Roster>>,
    backend_tx: mpsc::Sender<BackendCmd>,
    backend_rx: mpsc::Receiver<BackendEvent>,
    peer_handle: PeerManagerHandle,
    peer_rx: mpsc::Receiver<PeerEvent>,
    discovery: Option<Discovery>,
    discovery_rx: Option<mpsc::Receiver<DiscoveryEvent>>,
    control_rx: mpsc::Receiver<(ControlRequest, oneshot::Sender<Value>)>,
    cmd_rx: mpsc::Receiver<DaemonCommand>,
    cmd_tx: mpsc::Sender<DaemonCommand>,
    engine: Engine,
    connected: HashSet<DeviceId>,
    discovered: HashMap<DeviceId, DiscoveredPeer>,
    last_sync: Option<LastSync>,
    last_error: Option<String>,
    pairing: Option<PairingSession>,
    active_join: Option<PairingOperation>,
    /// True while a host-side pairing attempt is running. Because each inbound
    /// `PAIR` connection spawns its own task sharing the session code, without
    /// this guard an attacker could open many connections at once and run far
    /// more than `MAX_PAIRING_FAILURES` concurrent guesses before any of them
    /// reports back and increments `failed_attempts`.
    host_pairing_in_flight: bool,
    next_pairing_generation: u64,
    /// Wall-clock budget for a paste-triggered fetch before the daemon gives
    /// up and serves local fallback content. Configurable so tests can widen
    /// it (large transfers on slow CI) or narrow it (exercising the timeout).
    fetch_budget: Duration,
}

impl Core {
    async fn run(mut self) -> Result<()> {
        loop {
            tokio::select! {
                event = self.backend_rx.recv() => {
                    if let Some(event) = event {
                        self.handle_backend_event(event).await;
                    } else {
                        break;
                    }
                }
                event = self.peer_rx.recv() => {
                    if let Some(event) = event {
                        self.handle_peer_event(event).await;
                    } else {
                        break;
                    }
                }
                event = recv_discovery(self.discovery_rx.as_mut()) => {
                    if let Some(event) = event {
                        self.handle_discovery_event(event).await;
                    }
                }
                request = self.control_rx.recv() => {
                    if let Some((request, reply)) = request {
                        if let ControlRequest::PairJoin { device_id, code } = request {
                            self.start_join_pairing(device_id, code, reply).await;
                        } else {
                            let _ = reply.send(self.handle_control(request).await);
                        }
                    } else {
                        break;
                    }
                }
                command = self.cmd_rx.recv() => {
                    match command {
                        Some(DaemonCommand::AddPeerAddr(id, addr)) => self.add_peer_addr(id, addr).await,
                        Some(DaemonCommand::PairingStream(stream)) => self.start_host_pairing(stream).await,
                        Some(DaemonCommand::PairJoinFinished { generation, device_id, addr, result, reply }) => {
                            let response = self.finish_join_pairing(generation, device_id, addr, result).await;
                            let _ = reply.send(response);
                        }
                        Some(DaemonCommand::PairHostFinished { generation, result }) => {
                            self.finish_host_pairing(generation, result).await
                        },
                        Some(DaemonCommand::FetchTimeout(generation)) => {
                            if self.engine.pending_fetch_generation() == Some(generation) {
                                let actions = self.engine.on_fetch_timeout_for(generation, now_ms());
                                let served = actions.iter().any(|action| matches!(action, Action::ServePaste(_)));
                                if let Err(error) = self.execute_actions(actions).await {
                                    self.last_error = Some(error.to_string());
                                } else if served {
                                    self.last_error = Some("clipboard fetch timed out; served local fallback".to_owned());
                                } else {
                                    self.last_error = Some("clipboard fetch timed out without fallback content".to_owned());
                                }
                            }
                        }
                        Some(command @ DaemonCommand::ControlFailed(_)) => {
                            return Err(command
                                .fatal_error()
                                .expect("ControlFailed must be classified as fatal"));
                        }
                        Some(DaemonCommand::Shutdown(reply)) => {
                            let _ = reply.send(());
                            break;
                        }
                        None => break,
                    }
                }
            }
            self.expire_pairing_if_needed();
        }
        Ok(())
    }

    async fn handle_backend_event(&mut self, event: BackendEvent) {
        match event {
            BackendEvent::Changed { content } => {
                let change = process_backend_change(&mut self.engine, content, now_ms());
                if let Some(error) = change.size_error {
                    self.last_error = Some(error);
                }
                if let Err(error) = self.execute_actions(change.actions).await {
                    self.last_error = Some(error.to_string());
                }
            }
            BackendEvent::PasteRequested => {
                let actions = self.engine.on_paste_request();
                if actions.iter().any(|a| matches!(a, Action::Fetch { .. })) {
                    let generation = self
                        .engine
                        .pending_fetch_generation()
                        .expect("Fetch action must have a generation");
                    let cmd_tx = self.cmd_tx.clone();
                    let fetch_budget = self.fetch_budget;
                    tokio::spawn(async move {
                        tokio::time::sleep(fetch_budget).await;
                        let _ = cmd_tx.send(DaemonCommand::FetchTimeout(generation)).await;
                    });
                }
                if let Err(error) = self.execute_actions(actions).await {
                    self.last_error = Some(error.to_string());
                }
            }
            BackendEvent::Degraded(message) => self.last_error = Some(message),
        }
    }

    async fn handle_peer_event(&mut self, event: PeerEvent) {
        match event {
            PeerEvent::Connected(id) => {
                self.connected.insert(id);
                if let Some(announcement) = self.engine.current_announcement() {
                    if let Err(error) = self.peer_handle.send_to(id, announcement).await {
                        self.last_error = Some(error.to_string());
                    }
                }
            }
            PeerEvent::Disconnected(id) => {
                self.connected.remove(&id);
            }
            PeerEvent::Received { from, msg } => match msg {
                Message::Announce {
                    seq,
                    timestamp_ms,
                    content_hash,
                    size,
                } => {
                    let announcement = AnnounceData {
                        seq,
                        timestamp_ms,
                        content_hash,
                        size,
                    };
                    let disposition = self.engine.remote_announce_disposition(from, &announcement);
                    if disposition != RemoteAnnounceDisposition::Ignore {
                        let snapshot = if disposition == RemoteAnnounceDisposition::CaptureSnapshot
                        {
                            self.read_current().await
                        } else {
                            None
                        };
                        let actions = self.engine.on_remote_announce(from, announcement, snapshot);
                        if let Err(error) = self.execute_actions(actions).await {
                            self.last_error = Some(error.to_string());
                        }
                    }
                }
                Message::Fetch { seq } => {
                    let reply = self.engine.on_fetch(seq);
                    let sent_content = matches!(
                        &reply,
                        Message::FetchReply {
                            content: Some(_),
                            ..
                        }
                    );
                    match self.peer_handle.send_to(from, reply).await {
                        Ok(()) if sent_content => {
                            self.last_sync = Some(LastSync {
                                time_ms: now_ms(),
                                direction: "out",
                                peer: self.peer_name(&from).await,
                            });
                            self.last_error = None;
                        }
                        Ok(()) => {}
                        Err(error) => self.last_error = Some(error.to_string()),
                    }
                }
                Message::FetchReply { seq, content } => {
                    let remote_content = content.as_ref().is_some_and(|value| {
                        clipsync_proto::validate_content_len(value.len()).is_ok()
                    });
                    let actions = self
                        .engine
                        .on_fetch_reply_from(from, seq, content, now_ms());
                    let served = actions.iter().any(|a| matches!(a, Action::ServePaste(_)));
                    let execution = self.execute_actions(actions).await;
                    if served && remote_content && execution.is_ok() {
                        self.last_sync = Some(LastSync {
                            time_ms: now_ms(),
                            direction: "in",
                            peer: self.peer_name(&from).await,
                        });
                        self.last_error = None;
                    } else if let Err(error) = execution {
                        self.last_error = Some(error.to_string());
                    } else if served {
                        self.last_error = Some("peer could not provide requested clipboard content; served local fallback".to_owned());
                    }
                }
                Message::Removal { device_id } => {
                    // A removal notice is only authoritative for the peer that
                    // sent it: a device announcing its own departure. Ignore
                    // any attempt to evict a third party, or an authenticated
                    // peer could forget/disconnect unrelated trusted devices.
                    if device_id != from {
                        return;
                    }
                    match self.roster.lock().await.remove(&device_id) {
                        Ok(_) => {
                            if let Err(error) = self.peer_handle.remove_peer(device_id).await {
                                self.last_error = Some(error.to_string());
                            } else {
                                self.connected.remove(&device_id);
                            }
                        }
                        Err(error) => self.last_error = Some(error.to_string()),
                    }
                }
                Message::Ping | Message::Pong => {}
            },
        }
    }

    async fn handle_discovery_event(&mut self, event: DiscoveryEvent) {
        match event {
            DiscoveryEvent::Found {
                device_id,
                name,
                addr,
                pairing,
            } => {
                self.discovered.insert(
                    device_id,
                    DiscoveredPeer {
                        name,
                        addr,
                        pairing,
                    },
                );
                self.add_peer_addr(device_id, addr).await;
            }
            DiscoveryEvent::Lost { device_id } => {
                self.discovered.remove(&device_id);
            }
        }
    }

    async fn handle_control(&mut self, request: ControlRequest) -> Value {
        match request {
            ControlRequest::Status => self.status_json().await,
            ControlRequest::Enable => {
                let actions = self.engine.set_enabled(true);
                match self.execute_actions(actions).await {
                    Ok(()) => json!({ "ok": true }),
                    Err(error) => json!({ "ok": false, "error": error.to_string() }),
                }
            }
            ControlRequest::Disable => {
                let actions = self.engine.set_enabled(false);
                match self.execute_actions(actions).await {
                    Ok(()) => json!({ "ok": true }),
                    Err(error) => json!({ "ok": false, "error": error.to_string() }),
                }
            }
            ControlRequest::PairStart => self.start_pairing().await,
            ControlRequest::PairJoin { .. } => unreachable!("pair join is dispatched as a task"),
            ControlRequest::Devices => self.devices_json().await,
            ControlRequest::Forget { device_id } => {
                if let Err(error) = self.roster.lock().await.remove(&device_id) {
                    self.last_error = Some(error.to_string());
                    return json!({ "ok": false, "error": error.to_string() });
                }
                if let Err(error) = self.peer_handle.remove_peer(device_id).await {
                    self.last_error = Some(error.to_string());
                    return json!({ "ok": false, "error": error.to_string() });
                }
                self.connected.remove(&device_id);
                self.peer_handle
                    .broadcast(Message::Removal { device_id })
                    .await;
                json!({ "ok": true })
            }
        }
    }

    async fn execute_actions(&mut self, actions: Vec<Action>) -> Result<()> {
        for action in actions {
            match action {
                Action::Broadcast(msg) => self.peer_handle.broadcast(msg).await,
                Action::PlacePromise => {
                    self.backend_tx
                        .send(BackendCmd::PlacePromise)
                        .await
                        .map_err(|_| anyhow!("clipboard backend unavailable"))?;
                }
                Action::ClearPromise => {
                    self.backend_tx
                        .send(BackendCmd::ClearPromise)
                        .await
                        .map_err(|_| anyhow!("clipboard backend unavailable"))?;
                }
                Action::Fetch { peer, seq } => {
                    self.peer_handle
                        .send_to(peer, Message::Fetch { seq })
                        .await?;
                }
                Action::ServePaste(content) => {
                    self.backend_tx
                        .send(BackendCmd::ServePaste(content))
                        .await
                        .map_err(|_| anyhow!("clipboard backend unavailable"))?;
                }
            }
        }
        Ok(())
    }

    async fn read_current(&self) -> Option<Vec<u8>> {
        let (tx, rx) = oneshot::channel();
        if self
            .backend_tx
            .send(BackendCmd::ReadCurrent(tx))
            .await
            .is_err()
        {
            return None;
        }
        // Bound the wait: this runs inline in the Core event loop, so a wedged
        // or slow clipboard backend must not stall peer/control/discovery
        // processing indefinitely. Fall back to no snapshot on timeout.
        match tokio::time::timeout(BACKEND_READ_TIMEOUT, rx).await {
            Ok(result) => result.unwrap_or(None),
            Err(_) => None,
        }
    }

    async fn add_peer_addr(&mut self, id: DeviceId, addr: SocketAddr) {
        let fallback_name = self
            .peer_name_from_roster(&id)
            .unwrap_or_else(|| hex::encode(&id[..4]));
        self.discovered.entry(id).or_insert_with(|| DiscoveredPeer {
            name: fallback_name,
            addr,
            pairing: false,
        });
        if self.roster.lock().await.get(&id).is_some() {
            self.peer_handle.add_peer_addr(id, addr).await;
        }
    }

    async fn status_json(&self) -> Value {
        let peers_total = self.roster.lock().await.peers().len();
        json!({
            "ok": true,
            "enabled": self.engine.enabled(),
            "peers_connected": self.connected.len(),
            "peers_total": peers_total,
            "last_sync": self.last_sync.as_ref().map(|s| json!({
                "time_ms": s.time_ms,
                "direction": s.direction,
                "peer": s.peer,
            })),
            "last_error": self.last_error,
            "fingerprint": self.fingerprint,
        })
    }

    async fn devices_json(&self) -> Value {
        let connected = &self.connected;
        let roster = self.roster.lock().await;
        let mut ids: Vec<DeviceId> = roster.peers().iter().map(|p| p.device_id).collect();
        for id in self.discovered.keys() {
            if !ids.contains(id) {
                ids.push(*id);
            }
        }
        let devices: Vec<Value> = ids
            .into_iter()
            .map(|id| {
                let paired = roster.get(&id);
                let discovered = self.discovered.get(&id);
                json!({
                    "id": hex::encode(id),
                    "name": paired.map(|p| p.name.clone()).or_else(|| discovered.map(|d| d.name.clone())).unwrap_or_else(|| hex::encode(&id[..4])),
                    "connected": connected.contains(&id),
                    "paired": paired.is_some(),
                    "discovered": discovered.is_some(),
                    "pairing": discovered.map(|d| d.pairing).unwrap_or(false),
                })
            })
            .collect();
        json!({ "ok": true, "devices": devices })
    }

    async fn start_pairing(&mut self) -> Value {
        let code = generate_code();
        let generation = self.next_pairing_generation();
        self.pairing = Some(PairingSession {
            generation,
            code: code.clone(),
            deadline: tokio::time::Instant::now() + PAIRING_WINDOW,
            failed_attempts: 0,
        });
        if let Some(discovery) = &self.discovery {
            if let Err(err) = discovery.set_pairing_mode(true) {
                self.last_error = Some(err.to_string());
            }
        }
        json!({ "ok": true, "code": code })
    }

    async fn start_join_pairing(
        &mut self,
        device_id: DeviceId,
        code: String,
        reply: oneshot::Sender<Value>,
    ) {
        let Some(peer) = self.discovered.get(&device_id).cloned() else {
            let _ = reply.send(json!({ "ok": false, "error": "device not discovered" }));
            return;
        };
        let generation = self.next_pairing_generation();
        let deadline = tokio::time::Instant::now() + PAIR_OPERATION_TIMEOUT;
        self.active_join = Some(PairingOperation {
            generation,
            deadline,
        });
        let payload = self.pair_payload().await;
        let cmd_tx = self.cmd_tx.clone();
        tokio::spawn(async move {
            let timeout = deadline.saturating_duration_since(tokio::time::Instant::now());
            let result = tokio::time::timeout(timeout, async {
                let mut stream = TcpStream::connect(peer.addr).await?;
                use tokio::io::AsyncWriteExt;
                stream.write_all(b"PAIR").await?;
                Ok::<_, anyhow::Error>(pair_join(stream, &code, payload).await?)
            })
            .await
            .map_err(|_| anyhow!("pairing operation timed out"))
            .and_then(|result| result);
            let _ = cmd_tx
                .send(DaemonCommand::PairJoinFinished {
                    generation,
                    device_id,
                    addr: peer.addr,
                    result,
                    reply,
                })
                .await;
        });
    }

    async fn finish_join_pairing(
        &mut self,
        generation: u64,
        device_id: DeviceId,
        addr: SocketAddr,
        result: Result<PairPayload>,
    ) -> Value {
        let now = tokio::time::Instant::now();
        if self
            .active_join
            .as_ref()
            .is_none_or(|operation| !operation.accepts_completion(generation, now))
        {
            return json!({ "ok": false, "error": "pairing operation was superseded or expired" });
        }
        self.active_join = None;
        match result {
            Ok(remote) => match self.add_paired_payload(remote.clone()).await {
                Ok(()) => {
                    self.peer_handle.add_peer_addr(device_id, addr).await;
                    json!({ "ok": true, "paired": remote.name })
                }
                Err(error) => json!({ "ok": false, "error": error.to_string() }),
            },
            Err(err) => json!({ "ok": false, "error": err.to_string() }),
        }
    }

    async fn start_host_pairing(&mut self, mut stream: TcpStream) {
        self.expire_pairing_if_needed();
        let Some(session) = &self.pairing else {
            return;
        };
        // Only one host attempt may run at a time; otherwise concurrent inbound
        // connections would each get an independent SPAKE2 guess, defeating the
        // `MAX_PAIRING_FAILURES` brute-force bound. The flag is cleared in
        // `finish_host_pairing`, which the spawned task always reaches (it
        // sends `PairHostFinished` on success, failure, and timeout).
        if self.host_pairing_in_flight {
            return;
        }
        let generation = session.generation;
        let deadline = session.deadline;
        let code = session.code.clone();
        let payload = self.pair_payload().await;
        self.host_pairing_in_flight = true;
        let cmd_tx = self.cmd_tx.clone();
        tokio::spawn(async move {
            let timeout = PAIR_OPERATION_TIMEOUT
                .min(deadline.saturating_duration_since(tokio::time::Instant::now()));
            let result = tokio::time::timeout(timeout, async {
                let mut marker = [0u8; 4];
                stream.read_exact(&mut marker).await?;
                if &marker != b"PAIR" {
                    return Err(anyhow!("invalid pairing stream marker"));
                }
                Ok::<_, anyhow::Error>(pair_host(stream, &code, payload).await?)
            })
            .await
            .map_err(|_| anyhow!("pairing operation timed out"))
            .and_then(|result| result);
            let _ = cmd_tx
                .send(DaemonCommand::PairHostFinished { generation, result })
                .await;
        });
    }

    async fn finish_host_pairing(&mut self, generation: u64, result: Result<PairPayload>) {
        // The single in-flight host task has reported back; free the slot so a
        // later attempt in this pairing window can run.
        self.host_pairing_in_flight = false;
        let now = tokio::time::Instant::now();
        if self
            .pairing
            .as_ref()
            .is_none_or(|session| !session.accepts_completion(generation, now))
        {
            return;
        }
        match result {
            Ok(remote) => {
                if let Err(err) = self.add_paired_payload(remote).await {
                    self.last_error = Some(err.to_string());
                }
                self.pairing = None;
                if let Some(discovery) = &self.discovery {
                    let _ = discovery.set_pairing_mode(false);
                }
            }
            Err(err) => {
                self.last_error = Some(err.to_string());
                if let Some(session) = &mut self.pairing {
                    session.failed_attempts += 1;
                    if session.failed_attempts >= MAX_PAIRING_FAILURES {
                        self.pairing = None;
                        if let Some(discovery) = &self.discovery {
                            let _ = discovery.set_pairing_mode(false);
                        }
                    }
                }
            }
        }
    }

    async fn pair_payload(&self) -> PairPayload {
        PairPayload {
            name: self.config.device_name.clone(),
            public_key: self.identity.public(),
            roster: self.roster.lock().await.peers().to_vec(),
        }
    }

    async fn add_paired_payload(&mut self, payload: PairPayload) -> Result<()> {
        let device_id = blake3::hash(&payload.public_key).as_bytes().to_owned();
        let self_id = self.identity.device_id();
        let mut records = vec![PeerRecord {
            device_id,
            name: payload.name,
            public_key: payload.public_key,
        }];
        // Only import forwarded records whose id actually derives from their
        // key; a paired peer must not be able to inject roster entries with a
        // spoofed (device_id, public_key) pairing. Also drop any entry for
        // ourselves.
        for record in payload.roster {
            let expected = blake3::hash(&record.public_key).as_bytes().to_owned();
            if record.device_id == expected && record.device_id != self_id {
                records.push(record);
            }
        }
        // One clone + one file write regardless of how many records the peer
        // forwarded, rather than a full rewrite per record.
        self.roster.lock().await.add_many(records)?;
        if let Some(peer) = self.discovered.get(&device_id) {
            self.peer_handle.add_peer_addr(device_id, peer.addr).await;
        }
        Ok(())
    }

    fn expire_pairing_if_needed(&mut self) {
        if self
            .pairing
            .as_ref()
            .map(|p| tokio::time::Instant::now() >= p.deadline)
            .unwrap_or(false)
        {
            self.pairing = None;
            if let Some(discovery) = &self.discovery {
                let _ = discovery.set_pairing_mode(false);
            }
        }
        if self
            .active_join
            .as_ref()
            .is_some_and(|operation| tokio::time::Instant::now() >= operation.deadline)
        {
            self.active_join = None;
        }
    }

    fn next_pairing_generation(&mut self) -> u64 {
        self.next_pairing_generation = self.next_pairing_generation.wrapping_add(1);
        self.next_pairing_generation
    }

    async fn peer_name(&self, id: &DeviceId) -> String {
        self.peer_name_from_roster(id)
            .unwrap_or_else(|| hex::encode(&id[..4]))
    }

    fn peer_name_from_roster(&self, id: &DeviceId) -> Option<String> {
        self.roster
            .try_lock()
            .ok()
            .and_then(|roster| roster.get(id).map(|p| p.name.clone()))
    }
}

async fn recv_discovery(
    discovery_rx: Option<&mut mpsc::Receiver<DiscoveryEvent>>,
) -> Option<DiscoveryEvent> {
    match discovery_rx {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

fn spawn_pairing_bridge(
    peer_handle: PeerManagerHandle,
    cmd_tx: mpsc::Sender<DaemonCommand>,
) -> JoinHandle<Result<()>> {
    tokio::spawn(async move {
        while let Some(stream) = peer_handle.next_pairing_stream().await {
            if cmd_tx
                .send(DaemonCommand::PairingStream(stream))
                .await
                .is_err()
            {
                break;
            }
        }
        Ok(())
    })
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

struct BackendChange {
    actions: Vec<Action>,
    size_error: Option<String>,
}

fn process_backend_change(engine: &mut Engine, content: Vec<u8>, now_ms: u64) -> BackendChange {
    let size_error = clipsync_proto::validate_content_len(content.len())
        .err()
        .map(|error| error.to_string());
    let actions = engine.on_local_copy(content, now_ms);
    BackendChange {
        actions,
        size_error,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::FakeClipboard;
    use crate::config::Config;
    use crate::identity::Identity;
    use crate::roster::{PeerRecord, Roster};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    fn config(dir: &tempfile::TempDir, name: &str) -> Config {
        Config {
            device_name: name.to_string(),
            listen_port: 0,
            data_dir: dir.path().join("data"),
            socket_path: dir.path().join("clipsync.sock"),
        }
    }

    fn write_identity_and_roster(cfg: &Config, id: &Identity, peer: &Identity, peer_name: &str) {
        std::fs::create_dir_all(&cfg.data_dir).unwrap();
        std::fs::write(cfg.data_dir.join("identity.key"), id.secret_bytes()).unwrap();
        let mut roster = Roster::load_or_empty(cfg.data_dir.join("known_peers.json")).unwrap();
        roster
            .add(PeerRecord {
                device_id: peer.device_id(),
                name: peer_name.to_string(),
                public_key: peer.public(),
            })
            .unwrap();
    }

    #[test]
    fn pairing_session_ignores_late_old_success_and_failure() {
        let now = tokio::time::Instant::now();
        let current = PairingSession {
            generation: 2,
            code: "ABC234".into(),
            deadline: now + Duration::from_secs(30),
            failed_attempts: 0,
        };

        assert!(!current.accepts_completion(1, now), "late old success");
        assert!(!current.accepts_completion(1, now), "late old failure");
        assert!(current.accepts_completion(2, now));
        assert!(!current.accepts_completion(2, current.deadline));
    }

    #[test]
    fn control_listener_failure_is_a_fatal_core_command() {
        let command = DaemonCommand::ControlFailed("listener stopped".into());
        let error = command
            .fatal_error()
            .expect("control failure must be fatal");
        assert!(error.to_string().contains("listener stopped"));
    }

    #[test]
    fn oversized_backend_change_revokes_shareable_state_and_records_error() {
        let mut engine = Engine::new([9; 32]);
        engine.on_local_copy(b"old-shareable".to_vec(), 1000);
        engine.on_remote_announce(
            [5; 32],
            AnnounceData {
                seq: 7,
                timestamp_ms: 2000,
                content_hash: [1; 32],
                size: 6,
            },
            Some(b"old-shareable".to_vec()),
        );
        engine.on_paste_request();

        let change = process_backend_change(
            &mut engine,
            vec![0; clipsync_proto::MAX_CONTENT_BYTES + 1],
            3000,
        );

        assert!(
            change.actions.is_empty(),
            "oversized bytes must not announce"
        );
        assert!(change
            .size_error
            .as_deref()
            .is_some_and(|error| error.contains("exceeds maximum")));
        assert_eq!(engine.current_announcement(), None);
        assert_eq!(engine.pending_fetch_generation(), None);
        assert_eq!(
            engine.on_fetch(1),
            Message::FetchReply {
                seq: 2,
                content: None
            }
        );
    }

    async fn control_request(
        socket_path: &std::path::Path,
        request: serde_json::Value,
    ) -> serde_json::Value {
        let stream = UnixStream::connect(socket_path).await.unwrap();
        let (read_half, mut write_half) = stream.into_split();
        write_half
            .write_all(serde_json::to_string(&request).unwrap().as_bytes())
            .await
            .unwrap();
        write_half.write_all(b"\n").await.unwrap();
        let mut reader = BufReader::new(read_half);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        serde_json::from_str(&line).unwrap()
    }

    async fn status(socket_path: &std::path::Path) -> serde_json::Value {
        control_request(socket_path, json!({ "cmd": "status" })).await
    }

    async fn wait_connected(socket_path: &std::path::Path) {
        for _ in 0..100 {
            let response = status(socket_path).await;
            if response["peers_connected"] == 1 {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        panic!("peer did not connect");
    }

    #[tokio::test]
    async fn two_daemons_sync_pull_on_paste_and_report_status() {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let cfg_a = config(&dir_a, "a");
        let cfg_b = config(&dir_b, "b");
        let id_a = Identity::generate();
        let id_b = Identity::generate();
        write_identity_and_roster(&cfg_a, &id_a, &id_b, "b");
        write_identity_and_roster(&cfg_b, &id_b, &id_a, "a");
        let (backend_a, handle_a) = FakeClipboard::new();
        let (backend_b, handle_b) = FakeClipboard::new();

        let daemon_a = DaemonBuilder::new(cfg_a.clone())
            .backend(backend_a)
            .no_mdns()
            .run()
            .await
            .unwrap();
        let daemon_b = DaemonBuilder::new(cfg_b.clone())
            .backend(backend_b)
            .no_mdns()
            .run()
            .await
            .unwrap();

        daemon_a
            .add_peer_addr(daemon_b.device_id, ([127, 0, 0, 1], daemon_b.port).into())
            .await;
        daemon_b
            .add_peer_addr(daemon_a.device_id, ([127, 0, 0, 1], daemon_a.port).into())
            .await;

        wait_connected(&cfg_a.socket_path).await;
        wait_connected(&cfg_b.socket_path).await;
        handle_a.copy(b"from a");
        for _ in 0..100 {
            if handle_b.has_promise() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert!(handle_b.has_promise());
        let pasted = tokio::time::timeout(std::time::Duration::from_secs(5), handle_b.paste())
            .await
            .unwrap();
        assert_eq!(pasted, b"from a");

        let response = status(&cfg_b.socket_path).await;
        assert_eq!(response["ok"], true);
        assert_eq!(response["peers_connected"], 1);
        assert!(response["last_sync"].is_object());

        daemon_a.shutdown().await;
        daemon_b.shutdown().await;
    }

    #[tokio::test]
    async fn forgetting_live_peer_revokes_fetch_and_reports_fallback_failure() {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let cfg_a = config(&dir_a, "a");
        let cfg_b = config(&dir_b, "b");
        let id_a = Identity::generate();
        let id_b = Identity::generate();
        write_identity_and_roster(&cfg_a, &id_a, &id_b, "b");
        write_identity_and_roster(&cfg_b, &id_b, &id_a, "a");
        let (backend_a, handle_a) = FakeClipboard::new();
        let (backend_b, handle_b) = FakeClipboard::new();
        let daemon_a = DaemonBuilder::new(cfg_a.clone())
            .backend(backend_a)
            .no_mdns()
            .run()
            .await
            .unwrap();
        let daemon_b = DaemonBuilder::new(cfg_b.clone())
            .backend(backend_b)
            .no_mdns()
            .run()
            .await
            .unwrap();
        daemon_a
            .add_peer_addr(daemon_b.device_id, ([127, 0, 0, 1], daemon_b.port).into())
            .await;
        daemon_b
            .add_peer_addr(daemon_a.device_id, ([127, 0, 0, 1], daemon_a.port).into())
            .await;
        wait_connected(&cfg_b.socket_path).await;

        handle_b.copy(b"fallback");
        tokio::time::sleep(Duration::from_millis(20)).await;
        handle_a.copy(b"remote-secret");
        for _ in 0..100 {
            if handle_b.has_promise() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(handle_b.has_promise());

        let response = control_request(
            &cfg_b.socket_path,
            json!({ "cmd": "forget", "device_id": hex::encode(daemon_a.device_id) }),
        )
        .await;
        assert_eq!(response["ok"], true);
        assert_eq!(handle_b.paste().await, b"fallback");
        let response = status(&cfg_b.socket_path).await;
        assert_eq!(response["peers_connected"], 0);
        assert!(response["last_sync"].is_null());
        assert!(response["last_error"].is_string());

        daemon_a.shutdown().await;
        daemon_b.shutdown().await;
    }

    #[tokio::test]
    async fn second_daemon_cannot_replace_active_control_socket() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(&dir, "owner");
        let (first_backend, _first_handle) = FakeClipboard::new();
        let first = DaemonBuilder::new(cfg.clone())
            .backend(first_backend)
            .no_mdns()
            .run()
            .await
            .unwrap();
        let (second_backend, _second_handle) = FakeClipboard::new();

        let result = DaemonBuilder::new(cfg)
            .backend(second_backend)
            .no_mdns()
            .run()
            .await;
        let Err(error) = result else {
            panic!("second daemon unexpectedly replaced active owner")
        };
        assert!(error.to_string().contains("already active"));
        assert_eq!(status(&dir.path().join("clipsync.sock")).await["ok"], true);

        first.shutdown().await;
    }
}
