#![cfg(target_os = "macos")]

use clipsyncd::backend::{BackendCmd, BackendEvent, ClipboardBackend};
use clipsyncd::backend_macos::MacosBackend;
use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio::time::timeout;

fn controlled_failing_helper() -> (TempDir, PathBuf, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let helper = temp.path().join("failing-helper");
    let pids = temp.path().join("pids");
    let script = format!(
        "#!/bin/sh\necho $$ >> '{}'\nprintf '\\000\\000\\000\\001\\377'\nsleep 30\n",
        pids.display()
    );
    fs::write(&helper, script).unwrap();
    let mut permissions = fs::metadata(&helper).unwrap().permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&helper, permissions).unwrap();
    (temp, helper, pids)
}

fn executable_script(temp: &TempDir, name: &str, script: String) -> PathBuf {
    let helper = temp.path().join(name);
    fs::write(&helper, script).unwrap();
    let mut permissions = fs::metadata(&helper).unwrap().permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&helper, permissions).unwrap();
    helper
}

fn controlled_fragmented_helper() -> (TempDir, PathBuf, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let ready = temp.path().join("fragment-ready");
    let helper = executable_script(
        &temp,
        "fragmented-helper",
        format!(
            "#!/bin/sh\nprintf '\\000\\000\\000\\014\\000'\necho ready > '{}'\ndd of=/dev/null bs=1 count=5 2>/dev/null\nprintf '\\012fragmented'\ncat >/dev/null\n",
            ready.display(),
        ),
    );
    (temp, helper, ready)
}

fn controlled_promise_helper() -> (TempDir, PathBuf, PathBuf, PathBuf, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let pids = temp.path().join("promise-pids");
    let promises = temp.path().join("promises");
    let served = temp.path().join("served-frame");
    let helper = executable_script(
        &temp,
        "promise-helper",
        format!(
            "#!/bin/sh\necho $$ >> '{}'\ndd of=/dev/null bs=1 count=5 2>/dev/null\necho promise >> '{}'\ncount=$(wc -l < '{}')\nif [ \"$count\" -eq 1 ]; then exec sleep 30; fi\nprintf '\\000\\000\\000\\001\\001'\ndd of='{}' bs=1 count=12 2>/dev/null\ncat >/dev/null\n",
            pids.display(),
            promises.display(),
            pids.display(),
            served.display(),
        ),
    );
    (temp, helper, pids, promises, served)
}

async fn wait_for_lines(path: &PathBuf, expected: usize) -> String {
    timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(content) = fs::read_to_string(path) {
                if content.lines().count() >= expected {
                    return content;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out waiting for helper trace")
}

async fn stop_backend(
    commands: mpsc::Sender<BackendCmd>,
    events: &mut mpsc::Receiver<BackendEvent>,
) {
    drop(commands);
    timeout(Duration::from_secs(3), async {
        while events.recv().await.is_some() {}
    })
    .await
    .expect("backend did not stop after its command channel closed");
}

async fn recv_degraded(events: &mut mpsc::Receiver<BackendEvent>) -> String {
    loop {
        match timeout(Duration::from_secs(3), events.recv())
            .await
            .expect("timed out waiting for backend event")
            .expect("backend event channel closed")
        {
            BackendEvent::Degraded(message) => return message,
            BackendEvent::Changed { .. } | BackendEvent::PasteRequested => {}
        }
    }
}

#[tokio::test]
async fn macos_backend_degrades_restarts_and_reaps_failed_helpers() {
    let (_temp, helper, pids) = controlled_failing_helper();
    let backend = MacosBackend::with_helper_executable(helper);
    let (commands, mut events) = backend.start();

    let first = recv_degraded(&mut events).await;
    let second = recv_degraded(&mut events).await;
    assert!(first.contains("helper"), "unexpected degradation: {first}");
    assert!(
        second.contains("helper"),
        "unexpected degradation: {second}"
    );

    drop(commands);
    timeout(Duration::from_secs(3), async {
        while events.recv().await.is_some() {}
    })
    .await
    .expect("backend did not stop after its command channel closed");

    let recorded_pids = fs::read_to_string(pids).unwrap();
    let pids: Vec<_> = recorded_pids.lines().collect();
    assert!(
        pids.len() >= 2,
        "helper was not restarted: {recorded_pids:?}"
    );
    for pid in pids {
        let status = Command::new("kill")
            .args(["-0", pid])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(!status.success(), "helper process {pid} was not reaped");
    }
}

#[tokio::test]
async fn macos_backend_keeps_fragmented_event_read_alive_across_commands() {
    let (_temp, helper, ready) = controlled_fragmented_helper();
    let backend = MacosBackend::with_helper_executable(helper);
    let (commands, mut events) = backend.start();

    wait_for_lines(&ready, 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    commands.send(BackendCmd::PlacePromise).await.unwrap();
    wait_for_event(
        &mut events,
        |event| matches!(event, BackendEvent::Changed { content } if content == b"fragmented"),
    )
    .await;

    stop_backend(commands, &mut events).await;
}

#[tokio::test]
async fn macos_backend_replays_active_promise_after_helper_exit() {
    let (_temp, helper, pids, promises, served) = controlled_promise_helper();
    let backend = MacosBackend::with_helper_executable(helper);
    let (commands, mut events) = backend.start();

    commands.send(BackendCmd::PlacePromise).await.unwrap();
    let recorded_pids = wait_for_lines(&pids, 1).await;
    wait_for_lines(&promises, 1).await;
    let first_pid = recorded_pids.lines().next().unwrap();
    assert!(Command::new("kill")
        .arg(first_pid)
        .status()
        .unwrap()
        .success());

    recv_degraded(&mut events).await;
    wait_for_lines(&promises, 2).await;
    wait_for_event(&mut events, |event| {
        matches!(event, BackendEvent::PasteRequested)
    })
    .await;
    commands
        .send(BackendCmd::ServePaste(b"served".to_vec()))
        .await
        .unwrap();

    timeout(Duration::from_secs(3), async {
        while !served.exists() || fs::metadata(&served).unwrap().len() < 12 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("restarted helper did not receive ServePaste");
    assert_eq!(
        fs::read(served).unwrap(),
        [0, 0, 0, 8, 2, 6, b's', b'e', b'r', b'v', b'e', b'd']
    );

    stop_backend(commands, &mut events).await;
}

fn pbcopy(content: &[u8]) {
    let mut child = Command::new("pbcopy")
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(content).unwrap();
    assert!(child.wait().unwrap().success());
}

fn wait_for_child(mut child: Child, timeout: Duration) -> std::process::Output {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if child.try_wait().unwrap().is_some() {
            return child.wait_with_output().unwrap();
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let _ = child.kill();
    let output = child.wait_with_output().unwrap();
    panic!("child timed out: {output:?}");
}

async fn wait_for_event<F>(events: &mut mpsc::Receiver<BackendEvent>, mut matches: F)
where
    F: FnMut(&BackendEvent) -> bool,
{
    timeout(Duration::from_secs(4), async {
        while let Some(event) = events.recv().await {
            if matches(&event) {
                return;
            }
        }
        panic!("backend event channel closed");
    })
    .await
    .expect("timed out waiting for backend event");
}

fn helper_pid() -> u32 {
    let output = Command::new("ps")
        .args(["-axo", "pid=,ppid=,command="])
        .output()
        .unwrap();
    let listing = String::from_utf8(output.stdout).unwrap();
    listing
        .lines()
        .find_map(|line| {
            let mut fields = line.split_whitespace();
            let pid = fields.next()?.parse::<u32>().ok()?;
            let parent = fields.next()?.parse::<u32>().ok()?;
            let command = fields.collect::<Vec<_>>().join(" ");
            (parent == std::process::id()
                && command.contains("clipsyncd")
                && command.contains("--macos-pasteboard-helper"))
            .then_some(pid)
        })
        .expect("macOS pasteboard helper process not found")
}

async fn assert_read_current(commands: &mpsc::Sender<BackendCmd>, expected: &[u8]) {
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    commands
        .send(BackendCmd::ReadCurrent(reply_tx))
        .await
        .unwrap();
    assert_eq!(
        timeout(Duration::from_secs(3), reply_rx)
            .await
            .expect("timed out reading current pasteboard")
            .unwrap(),
        Some(expected.to_vec())
    );
}

#[tokio::test]
#[ignore]
async fn macos_backend_bridges_appkit_and_recovers_after_helper_exit() {
    pbcopy(b"before-backend");
    let backend =
        MacosBackend::with_helper_executable(PathBuf::from(env!("CARGO_BIN_EXE_clipsyncd")));
    let (commands, mut events) = backend.start();
    assert_read_current(&commands, b"before-backend").await;

    commands.send(BackendCmd::PlacePromise).await.unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;
    let paste = Command::new("pbpaste")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for_event(&mut events, |event| {
        matches!(event, BackendEvent::PasteRequested)
    })
    .await;
    commands
        .send(BackendCmd::ServePaste(b"from-backend".to_vec()))
        .await
        .unwrap();
    let output = tokio::task::spawn_blocking(move || wait_for_child(paste, Duration::from_secs(3)))
        .await
        .unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, b"from-backend");

    pbcopy(b"local-copy");
    wait_for_event(
        &mut events,
        |event| matches!(event, BackendEvent::Changed { content } if content == b"local-copy"),
    )
    .await;

    let pid = helper_pid();
    assert!(Command::new("kill")
        .arg(pid.to_string())
        .status()
        .unwrap()
        .success());
    let degraded = recv_degraded(&mut events).await;
    assert!(degraded.contains("helper"));

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        commands
            .send(BackendCmd::ReadCurrent(reply_tx))
            .await
            .unwrap();
        if timeout(Duration::from_millis(500), reply_rx)
            .await
            .ok()
            .and_then(Result::ok)
            == Some(Some(b"local-copy".to_vec()))
        {
            break;
        }
        assert!(Instant::now() < deadline, "helper did not recover");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    drop(commands);
    timeout(Duration::from_secs(3), async {
        while events.recv().await.is_some() {}
    })
    .await
    .expect("backend did not reap its helper during shutdown");
}
