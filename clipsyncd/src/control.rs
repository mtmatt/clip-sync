use anyhow::{anyhow, Context, Result};
use clipsync_proto::DeviceId;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, oneshot};

/// Upper bound on the bytes a single control connection may send before it is
/// dropped. Requests are small one-line JSON objects; this only exists so a
/// misbehaving local client can't stream unbounded bytes with no newline and
/// grow the daemon's per-line buffer until it is OOM-killed.
const MAX_CONTROL_BYTES: u64 = 64 * 1024;

pub struct ControlBackend {
    pub requests: mpsc::Sender<(ControlRequest, oneshot::Sender<Value>)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlRequest {
    Status,
    Enable,
    Disable,
    PairStart,
    PairJoin { device_id: DeviceId, code: String },
    Devices,
    Forget { device_id: DeviceId },
}

pub fn default_socket_path() -> PathBuf {
    #[cfg(target_os = "macos")]
    {
        dirs::home_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join("Library")
            .join("Application Support")
            .join("clipsync")
            .join("clipsync.sock")
    }
    #[cfg(not(target_os = "macos"))]
    {
        std::env::var_os("XDG_RUNTIME_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir)
            .join("clipsync.sock")
    }
}

pub async fn serve(socket_path: PathBuf, backend: ControlBackend) -> Result<()> {
    let listener = bind_control_socket(&socket_path).await?;
    serve_bound(listener, backend).await
}

pub async fn bind_control_socket(socket_path: &Path) -> Result<UnixListener> {
    if let Some(parent) = socket_path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("creating socket directory {}", parent.display()))?;
    }
    if socket_path.exists() {
        match UnixStream::connect(socket_path).await {
            Ok(_) => {
                return Err(anyhow!(
                    "control socket {} is already active",
                    socket_path.display()
                ))
            }
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionRefused => {
                remove_stale_socket(socket_path).await?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("probing existing control socket {}", socket_path.display())
                })
            }
        }
    }
    let listener = UnixListener::bind(socket_path)
        .with_context(|| format!("binding control socket {}", socket_path.display()))?;
    set_socket_mode_0600(socket_path)?;
    Ok(listener)
}

pub async fn serve_bound(listener: UnixListener, backend: ControlBackend) -> Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let requests = backend.requests.clone();
        tokio::spawn(async move {
            if let Err(err) = handle_connection(stream, requests).await {
                tracing::debug!(%err, "control connection ended");
            }
        });
    }
}

async fn remove_stale_socket(path: &Path) -> Result<()> {
    match tokio::fs::remove_file(path).await {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).with_context(|| format!("removing stale socket {}", path.display())),
    }
}

fn set_socket_mode_0600(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("setting socket mode on {}", path.display()))?;
    }
    Ok(())
}

async fn handle_connection(
    stream: UnixStream,
    backend: mpsc::Sender<(ControlRequest, oneshot::Sender<Value>)>,
) -> Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut lines = BufReader::new(read_half.take(MAX_CONTROL_BYTES)).lines();
    while let Some(line) = lines.next_line().await? {
        let response = match parse_request(&line) {
            Ok(req) => forward_request(req, &backend).await,
            Err(err) => json!({ "ok": false, "error": err.to_string() }),
        };
        let mut bytes = serde_json::to_vec(&response)?;
        bytes.push(b'\n');
        write_half.write_all(&bytes).await?;
    }
    Ok(())
}

async fn forward_request(
    req: ControlRequest,
    backend: &mpsc::Sender<(ControlRequest, oneshot::Sender<Value>)>,
) -> Value {
    let (tx, rx) = oneshot::channel();
    if backend.send((req, tx)).await.is_err() {
        return json!({ "ok": false, "error": "daemon unavailable" });
    }
    rx.await
        .unwrap_or_else(|_| json!({ "ok": false, "error": "daemon unavailable" }))
}

fn parse_request(line: &str) -> Result<ControlRequest> {
    let value: Value = serde_json::from_str(line).context("malformed json")?;
    let cmd = value
        .get("cmd")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("missing cmd"))?;
    match cmd {
        "status" => Ok(ControlRequest::Status),
        "enable" => Ok(ControlRequest::Enable),
        "disable" => Ok(ControlRequest::Disable),
        "pair_start" => Ok(ControlRequest::PairStart),
        "pair_join" => Ok(ControlRequest::PairJoin {
            device_id: parse_device_id(
                value
                    .get("device_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow!("missing device_id"))?,
            )?,
            code: value
                .get("code")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow!("missing code"))?
                .to_string(),
        }),
        "devices" => Ok(ControlRequest::Devices),
        "forget" => Ok(ControlRequest::Forget {
            device_id: parse_device_id(
                value
                    .get("device_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow!("missing device_id"))?,
            )?,
        }),
        _ => Err(anyhow!("unknown command")),
    }
}

fn parse_device_id(hex_id: &str) -> Result<DeviceId> {
    let bytes = hex::decode(hex_id).context("invalid device_id hex")?;
    bytes
        .try_into()
        .map_err(|_| anyhow!("device_id must be 32 bytes"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;
    use tokio::sync::mpsc;
    use tokio::time::{sleep, Duration};

    async fn start_stub_server(
        reply: serde_json::Value,
    ) -> (tempfile::TempDir, mpsc::Receiver<ControlRequest>) {
        let temp = tempfile::tempdir().unwrap();
        let socket_path = temp.path().join("clipsync.sock");
        let (tx, mut rx) = mpsc::channel(8);
        tokio::spawn(async move {
            serve(socket_path, ControlBackend { requests: tx })
                .await
                .unwrap();
        });

        let (stub_tx, stub_rx) = mpsc::channel::<ControlRequest>(8);
        tokio::spawn(async move {
            while let Some(req) = rx.recv().await {
                let _ = stub_tx.send(req.0).await;
                let _ = req.1.send(reply.clone());
            }
        });
        let socket_path = temp.path().join("clipsync.sock");
        for _ in 0..50 {
            if socket_path.exists() {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }

        (temp, stub_rx)
    }

    async fn request(socket_path: &std::path::Path, line: &str) -> serde_json::Value {
        let stream = UnixStream::connect(socket_path).await.unwrap();
        let (read_half, mut write_half) = stream.into_split();
        write_half.write_all(line.as_bytes()).await.unwrap();
        write_half.write_all(b"\n").await.unwrap();

        let mut reader = BufReader::new(read_half);
        let mut response = String::new();
        reader.read_line(&mut response).await.unwrap();
        serde_json::from_str(&response).unwrap()
    }

    #[tokio::test]
    async fn status_request_is_forwarded_and_replied_as_json_line() {
        let (temp, mut seen) = start_stub_server(json!({
            "ok": true,
            "enabled": true,
            "peers_connected": 1,
            "peers_total": 2,
            "last_sync": null,
            "last_error": null,
            "fingerprint": "ab12-cd34"
        }))
        .await;

        let response = request(&temp.path().join("clipsync.sock"), r#"{"cmd":"status"}"#).await;

        assert!(matches!(seen.recv().await.unwrap(), ControlRequest::Status));
        assert_eq!(response["ok"], true);
        assert_eq!(response["enabled"], true);
        assert_eq!(response["peers_connected"], 1);
        assert_eq!(response["fingerprint"], "ab12-cd34");
    }

    #[tokio::test]
    async fn unknown_and_malformed_requests_return_errors_without_closing_connection() {
        let (temp, _seen) = start_stub_server(json!({"ok": true})).await;
        let socket_path = temp.path().join("clipsync.sock");
        let stream = UnixStream::connect(socket_path).await.unwrap();
        let (read_half, mut write_half) = stream.into_split();
        let mut reader = BufReader::new(read_half);

        write_half.write_all(b"{not json}\n").await.unwrap();
        let mut first = String::new();
        reader.read_line(&mut first).await.unwrap();
        let first: serde_json::Value = serde_json::from_str(&first).unwrap();
        assert_eq!(first["ok"], false);

        write_half.write_all(br#"{"cmd":"bogus"}"#).await.unwrap();
        write_half.write_all(b"\n").await.unwrap();
        let mut second = String::new();
        reader.read_line(&mut second).await.unwrap();
        let second: serde_json::Value = serde_json::from_str(&second).unwrap();
        assert_eq!(second["ok"], false);
    }

    #[tokio::test]
    async fn binding_does_not_unlink_an_active_daemon_socket() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("clipsync.sock");
        let first = bind_control_socket(&path).await.unwrap();

        let error = bind_control_socket(&path).await.unwrap_err();

        assert!(error.to_string().contains("already active"));
        assert!(path.exists());
        drop(first);
    }
}
