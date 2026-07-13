use clipsyncd::backend::FakeClipboard;
use clipsyncd::config::Config;
use clipsyncd::daemon::{DaemonBuilder, DaemonHandle};
use clipsyncd::identity::Identity;
use clipsyncd::roster::{PeerRecord, Roster};
use serde_json::{json, Value};
use std::path::Path;
use std::time::{Duration, Instant};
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

fn write_identity(cfg: &Config, id: &Identity) {
    std::fs::create_dir_all(&cfg.data_dir).unwrap();
    std::fs::write(cfg.data_dir.join("identity.key"), id.secret_bytes()).unwrap();
}

fn write_peer(cfg: &Config, peer: &Identity, name: &str) {
    let mut roster = Roster::load_or_empty(cfg.data_dir.join("known_peers.json")).unwrap();
    roster
        .add(PeerRecord {
            device_id: peer.device_id(),
            name: name.to_string(),
            public_key: peer.public(),
        })
        .unwrap();
}

async fn request(socket_path: &Path, request: Value) -> Value {
    let stream = UnixStream::connect(socket_path).await.unwrap();
    let (read_half, mut write_half) = stream.into_split();
    write_half
        .write_all(format!("{request}\n").as_bytes())
        .await
        .unwrap();
    let mut line = String::new();
    BufReader::new(read_half)
        .read_line(&mut line)
        .await
        .unwrap();
    serde_json::from_str(&line).unwrap()
}

async fn wait_connected(socket_path: &Path) {
    for _ in 0..100 {
        let status = request(socket_path, json!({"cmd":"status"})).await;
        if status["peers_connected"] == 1 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("peer did not connect");
}

async fn wait_promise(handle: &clipsyncd::backend::FakeHandle) {
    for _ in 0..100 {
        if handle.has_promise() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("promise was not placed");
}

/// Budget generous enough that a legitimate paste-fetch completes even when a
/// multi-megabyte payload is transferred on a slow, loaded CI runner, so the
/// fetch is never mistaken for a dead peer and falls back.
const GENEROUS_FETCH_BUDGET: Duration = Duration::from_secs(10);

async fn start_pair(
    name_a: &str,
    name_b: &str,
    prepopulate_roster: bool,
    fetch_budget: Duration,
) -> (
    tempfile::TempDir,
    tempfile::TempDir,
    Config,
    Config,
    DaemonHandle,
    DaemonHandle,
    clipsyncd::backend::FakeHandle,
    clipsyncd::backend::FakeHandle,
) {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let cfg_a = config(&dir_a, name_a);
    let cfg_b = config(&dir_b, name_b);
    let id_a = Identity::generate();
    let id_b = Identity::generate();
    write_identity(&cfg_a, &id_a);
    write_identity(&cfg_b, &id_b);
    if prepopulate_roster {
        write_peer(&cfg_a, &id_b, name_b);
        write_peer(&cfg_b, &id_a, name_a);
    }
    let (backend_a, fake_a) = FakeClipboard::new();
    let (backend_b, fake_b) = FakeClipboard::new();
    let daemon_a = DaemonBuilder::new(cfg_a.clone())
        .backend(backend_a)
        .no_mdns()
        .fetch_budget(fetch_budget)
        .run()
        .await
        .unwrap();
    let daemon_b = DaemonBuilder::new(cfg_b.clone())
        .backend(backend_b)
        .no_mdns()
        .fetch_budget(fetch_budget)
        .run()
        .await
        .unwrap();
    daemon_a
        .add_peer_addr(daemon_b.device_id, ([127, 0, 0, 1], daemon_b.port).into())
        .await;
    daemon_b
        .add_peer_addr(daemon_a.device_id, ([127, 0, 0, 1], daemon_a.port).into())
        .await;
    (
        dir_a, dir_b, cfg_a, cfg_b, daemon_a, daemon_b, fake_a, fake_b,
    )
}

#[tokio::test]
async fn pair_then_copy_paste_both_directions() {
    let (_da, _db, cfg_a, cfg_b, daemon_a, daemon_b, fake_a, fake_b) =
        start_pair("a", "b", false, GENEROUS_FETCH_BUDGET).await;

    let started = request(&cfg_a.socket_path, json!({"cmd":"pair_start"})).await;
    let code = started["code"].as_str().unwrap();
    let joined = request(
        &cfg_b.socket_path,
        json!({"cmd":"pair_join","device_id":hex::encode(daemon_a.device_id),"code":code}),
    )
    .await;
    assert_eq!(joined["ok"], true);

    wait_connected(&cfg_a.socket_path).await;
    wait_connected(&cfg_b.socket_path).await;

    fake_a.copy(b"a to b");
    wait_promise(&fake_b).await;
    assert_eq!(fake_b.paste().await, b"a to b");

    fake_b.copy(b"b to a");
    wait_promise(&fake_a).await;
    assert_eq!(fake_a.paste().await, b"b to a");

    daemon_a.shutdown().await;
    daemon_b.shutdown().await;
}

#[tokio::test]
async fn dead_peer_falls_back_to_snapshot_within_budget() {
    // Short fetch budget: this test *wants* the fetch from the dead peer to
    // time out quickly so the snapshot fallback is served well within a second.
    let (_da, _db, cfg_a, cfg_b, daemon_a, daemon_b, fake_a, fake_b) =
        start_pair("a", "b", true, Duration::from_millis(300)).await;
    wait_connected(&cfg_a.socket_path).await;
    wait_connected(&cfg_b.socket_path).await;

    fake_b.copy(b"snapshot");
    // Ensure A's copy is strictly newer than B's: announce disposition
    // tie-breaks equal millisecond timestamps by device id, so without a gap
    // B ignores A's announce ~half the time (whenever A's id sorts lower) and
    // never places the promise this test is waiting on.
    tokio::time::sleep(Duration::from_millis(5)).await;
    fake_a.copy(b"remote");
    wait_promise(&fake_b).await;
    daemon_a.shutdown().await;

    let started = Instant::now();
    assert_eq!(fake_b.paste().await, b"snapshot");
    assert!(started.elapsed() < Duration::from_secs(1));

    daemon_b.shutdown().await;
}

#[tokio::test]
async fn no_content_bytes_cross_before_fetch() {
    let (_da, _db, cfg_a, cfg_b, daemon_a, daemon_b, fake_a, fake_b) =
        start_pair("a", "b", true, GENEROUS_FETCH_BUDGET).await;
    wait_connected(&cfg_a.socket_path).await;
    wait_connected(&cfg_b.socket_path).await;

    fake_a.copy(&vec![b'x'; 1024 * 1024]);
    wait_promise(&fake_b).await;
    assert!(
        daemon_a.bytes_sent() < 4 * 1024,
        "announce path should not send clipboard bytes"
    );

    assert_eq!(fake_b.paste().await.len(), 1024 * 1024);
    for _ in 0..100 {
        if daemon_a.bytes_sent() > 1024 * 1024 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(daemon_a.bytes_sent() > 1024 * 1024);

    daemon_a.shutdown().await;
    daemon_b.shutdown().await;
}

#[tokio::test]
async fn wrong_pairing_code_three_times_aborts_session() {
    let (_da, _db, cfg_a, cfg_b, daemon_a, daemon_b, _fake_a, _fake_b) =
        start_pair("a", "b", false, GENEROUS_FETCH_BUDGET).await;

    let started = request(&cfg_a.socket_path, json!({"cmd":"pair_start"})).await;
    let code = started["code"].as_str().unwrap().to_string();
    for _ in 0..3 {
        let failed = request(
            &cfg_b.socket_path,
            json!({"cmd":"pair_join","device_id":hex::encode(daemon_a.device_id),"code":"BAD234"}),
        )
        .await;
        assert_eq!(failed["ok"], false);
    }
    let after_abort = request(
        &cfg_b.socket_path,
        json!({"cmd":"pair_join","device_id":hex::encode(daemon_a.device_id),"code":code}),
    )
    .await;
    assert_eq!(after_abort["ok"], false);

    daemon_a.shutdown().await;
    daemon_b.shutdown().await;
}
