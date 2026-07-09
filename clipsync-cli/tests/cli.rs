use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::process::Command;
use std::sync::mpsc;

fn serve_one(reply: &'static str) -> (tempfile::TempDir, std::thread::JoinHandle<String>) {
    let dir = tempfile::tempdir().unwrap();
    let socket_path = dir.path().join("clipsync.sock");
    let listener = UnixListener::bind(&socket_path).unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        ready_tx.send(()).unwrap();
        let (mut stream, _) = listener.accept().unwrap();
        let mut line = String::new();
        BufReader::new(stream.try_clone().unwrap())
            .read_line(&mut line)
            .unwrap();
        stream.write_all(reply.as_bytes()).unwrap();
        stream.write_all(b"\n").unwrap();
        line
    });
    ready_rx.recv().unwrap();
    (dir, handle)
}

#[test]
fn status_renders_human_readable_summary() {
    let (dir, seen) = serve_one(
        r#"{"ok":true,"enabled":true,"peers_connected":1,"peers_total":2,"last_sync":{"time_ms":1720485062000,"direction":"in","peer":"mbp"},"last_error":null,"fingerprint":"ab12-cd34-ef56-7890"}"#,
    );

    let output = Command::new(env!("CARGO_BIN_EXE_clipsync"))
        .args([
            "--socket",
            dir.path().join("clipsync.sock").to_str().unwrap(),
            "status",
        ])
        .output()
        .unwrap();

    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("clipsync: enabled"));
    assert!(stdout.contains("peers:    1/2 connected"));
    assert_eq!(seen.join().unwrap(), "{\"cmd\":\"status\"}\n");
}

#[test]
fn daemon_error_reply_exits_non_zero() {
    let (dir, seen) = serve_one(r#"{"ok":false,"error":"daemon unavailable"}"#);

    let output = Command::new(env!("CARGO_BIN_EXE_clipsync"))
        .args([
            "--socket",
            dir.path().join("clipsync.sock").to_str().unwrap(),
            "status",
        ])
        .output()
        .unwrap();

    assert!(!output.status.success());
    assert!(String::from_utf8(output.stderr)
        .unwrap()
        .contains("daemon unavailable"));
    assert_eq!(seen.join().unwrap(), "{\"cmd\":\"status\"}\n");
}
