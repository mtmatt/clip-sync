use crate::backend::{BackendCmd, BackendEvent, ClipboardBackend};
use crate::config::Config;
use crate::control::{self, ControlBackend, ControlRequest};
use crate::discovery::{Discovery, DiscoveryEvent};
use crate::engine::{Action, AnnounceData, Engine};
use crate::identity::Identity;
use crate::net::pairing::{generate_code, pair_host, pair_join, PairPayload};
use crate::net::peers::{PeerEvent, PeerManager, PeerManagerHandle};
use crate::roster::{PeerRecord, Roster};
use anyhow::{anyhow, Context, Result};
use clipsync_proto::{DeviceId, Message};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::task::JoinHandle;

const FETCH_BUDGET: Duration = Duration::from_millis(300);
const PAIRING_WINDOW: Duration = Duration::from_secs(120);
const MAX_PAIRING_FAILURES: u8 = 3;

pub struct DaemonBuilder<B = ()> {
    config: Config,
    backend: Option<B>,
    disable_mdns: bool,
}

impl DaemonBuilder<()> {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            backend: None,
            disable_mdns: false,
        }
    }
}

impl<B> DaemonBuilder<B> {
    pub fn backend<C: ClipboardBackend>(self, backend: C) -> DaemonBuilder<C> {
        DaemonBuilder {
            config: self.config,
            backend: Some(backend),
            disable_mdns: self.disable_mdns,
        }
    }

    pub fn no_mdns(mut self) -> Self {
        self.disable_mdns = true;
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
        let (control_tx, control_rx) = mpsc::channel(64);
        let control_task = tokio::spawn(control::serve(
            self.config.socket_path.clone(),
            ControlBackend {
                requests: control_tx,
            },
        ));
        wait_for_socket(&self.config.socket_path).await;

        let (cmd_tx, cmd_rx) = mpsc::channel(64);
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
        };
        let core_task = tokio::spawn(async move { core.run().await });

        Ok(DaemonHandle {
            port,
            device_id,
            cmd_tx,
            peer_handle,
            tasks: vec![control_task, pairing_bridge, core_task],
        })
    }
}

pub struct DaemonHandle {
    pub port: u16,
    pub device_id: DeviceId,
    cmd_tx: mpsc::Sender<DaemonCommand>,
    peer_handle: PeerManagerHandle,
    tasks: Vec<JoinHandle<Result<()>>>,
}

impl DaemonHandle {
    pub async fn add_peer_addr(&self, id: DeviceId, addr: SocketAddr) {
        let _ = self.cmd_tx.send(DaemonCommand::AddPeerAddr(id, addr)).await;
    }

    pub fn bytes_sent(&self) -> u64 {
        self.peer_handle.bytes_sent()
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
    code: String,
    deadline: tokio::time::Instant,
    failed_attempts: u8,
}

enum DaemonCommand {
    AddPeerAddr(DeviceId, SocketAddr),
    PairingStream(TcpStream),
    FetchTimeout,
    Shutdown(oneshot::Sender<()>),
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
                        let _ = reply.send(self.handle_control(request).await);
                    } else {
                        break;
                    }
                }
                command = self.cmd_rx.recv() => {
                    match command {
                        Some(DaemonCommand::AddPeerAddr(id, addr)) => self.add_peer_addr(id, addr).await,
                        Some(DaemonCommand::PairingStream(stream)) => self.handle_pairing_stream(stream).await,
                        Some(DaemonCommand::FetchTimeout) => {
                            let actions = self.engine.on_fetch_timeout();
                            self.execute_actions(actions, None).await;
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
                let actions = self.engine.on_local_copy(content, now_ms());
                self.execute_actions(actions, None).await;
            }
            BackendEvent::PasteRequested => {
                let actions = self.engine.on_paste_request();
                if actions.iter().any(|a| matches!(a, Action::Fetch { .. })) {
                    let cmd_tx = self.cmd_tx.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(FETCH_BUDGET).await;
                        let _ = cmd_tx.send(DaemonCommand::FetchTimeout).await;
                    });
                }
                self.execute_actions(actions, None).await;
            }
            BackendEvent::Degraded(message) => self.last_error = Some(message),
        }
    }

    async fn handle_peer_event(&mut self, event: PeerEvent) {
        match event {
            PeerEvent::Connected(id) => {
                self.connected.insert(id);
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
                    let snapshot = self.read_current().await;
                    let actions = self.engine.on_remote_announce(
                        from,
                        AnnounceData {
                            seq,
                            timestamp_ms,
                            content_hash,
                            size,
                        },
                        snapshot,
                    );
                    self.execute_actions(actions, Some(from)).await;
                }
                Message::Fetch { seq } => {
                    let reply = self.engine.on_fetch(seq);
                    if let Message::FetchReply {
                        content: Some(_), ..
                    } = &reply
                    {
                        self.last_sync = Some(LastSync {
                            time_ms: now_ms(),
                            direction: "out",
                            peer: self.peer_name(&from).await,
                        });
                    }
                    let _ = self.peer_handle.send_to(from, reply).await;
                }
                Message::FetchReply { seq, content } => {
                    let actions = self.engine.on_fetch_reply(seq, content);
                    let served = actions.iter().any(|a| matches!(a, Action::ServePaste(_)));
                    self.execute_actions(actions, Some(from)).await;
                    if served {
                        self.last_sync = Some(LastSync {
                            time_ms: now_ms(),
                            direction: "in",
                            peer: self.peer_name(&from).await,
                        });
                    }
                }
                Message::Removal { device_id } => {
                    let _ = self.roster.lock().await.remove(&device_id);
                    self.connected.remove(&device_id);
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
                self.execute_actions(actions, None).await;
                json!({ "ok": true })
            }
            ControlRequest::Disable => {
                let actions = self.engine.set_enabled(false);
                self.execute_actions(actions, None).await;
                json!({ "ok": true })
            }
            ControlRequest::PairStart => self.start_pairing().await,
            ControlRequest::PairJoin { device_id, code } => {
                self.join_pairing(device_id, code).await
            }
            ControlRequest::Devices => self.devices_json().await,
            ControlRequest::Forget { device_id } => {
                let _ = self.roster.lock().await.remove(&device_id);
                self.connected.remove(&device_id);
                self.peer_handle
                    .broadcast(Message::Removal { device_id })
                    .await;
                json!({ "ok": true })
            }
        }
    }

    async fn execute_actions(&mut self, actions: Vec<Action>, _peer_context: Option<DeviceId>) {
        for action in actions {
            match action {
                Action::Broadcast(msg) => self.peer_handle.broadcast(msg).await,
                Action::PlacePromise => {
                    let _ = self.backend_tx.send(BackendCmd::PlacePromise).await;
                }
                Action::ClearPromise => {
                    let _ = self.backend_tx.send(BackendCmd::ClearPromise).await;
                }
                Action::Fetch { peer, seq } => {
                    let _ = self.peer_handle.send_to(peer, Message::Fetch { seq }).await;
                }
                Action::ServePaste(content) => {
                    let _ = self.backend_tx.send(BackendCmd::ServePaste(content)).await;
                }
            }
        }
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
        rx.await.unwrap_or(None)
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
                    "discovered": discovered.is_some(),
                    "pairing": discovered.map(|d| d.pairing).unwrap_or(false),
                })
            })
            .collect();
        json!({ "ok": true, "devices": devices })
    }

    async fn start_pairing(&mut self) -> Value {
        let code = generate_code();
        self.pairing = Some(PairingSession {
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

    async fn join_pairing(&mut self, device_id: DeviceId, code: String) -> Value {
        let Some(peer) = self.discovered.get(&device_id).cloned() else {
            return json!({ "ok": false, "error": "device not discovered" });
        };
        let result = async {
            let mut stream = TcpStream::connect(peer.addr).await?;
            use tokio::io::AsyncWriteExt;
            stream.write_all(b"PAIR").await?;
            let payload = self.pair_payload().await;
            let remote = pair_join(stream, &code, payload).await?;
            self.add_paired_payload(remote.clone()).await?;
            self.peer_handle.add_peer_addr(device_id, peer.addr).await;
            Ok::<_, anyhow::Error>(remote.name)
        }
        .await;
        match result {
            Ok(name) => json!({ "ok": true, "paired": name }),
            Err(err) => json!({ "ok": false, "error": err.to_string() }),
        }
    }

    async fn handle_pairing_stream(&mut self, mut stream: TcpStream) {
        self.expire_pairing_if_needed();
        let Some(session) = &self.pairing else {
            return;
        };
        let code = session.code.clone();
        let mut marker = [0u8; 4];
        if stream.read_exact(&mut marker).await.is_err() || &marker != b"PAIR" {
            return;
        }
        let payload = self.pair_payload().await;
        match pair_host(stream, &code, payload).await {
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
        self.roster.lock().await.add(PeerRecord {
            device_id,
            name: payload.name,
            public_key: payload.public_key,
        })?;
        for record in payload.roster {
            if record.device_id != self.identity.device_id() {
                let _ = self.roster.lock().await.add(record);
            }
        }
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

async fn wait_for_socket(path: &Path) {
    for _ in 0..50 {
        if path.exists() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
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

    async fn status(socket_path: &std::path::Path) -> serde_json::Value {
        let stream = UnixStream::connect(socket_path).await.unwrap();
        let (read_half, mut write_half) = stream.into_split();
        write_half.write_all(br#"{"cmd":"status"}"#).await.unwrap();
        write_half.write_all(b"\n").await.unwrap();
        let mut reader = BufReader::new(read_half);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        serde_json::from_str(&line).unwrap()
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
}
