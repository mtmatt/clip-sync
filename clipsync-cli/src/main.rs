use anyhow::{anyhow, bail, Context, Result};
use clap::{Parser, Subcommand};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::path::PathBuf;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

#[derive(Debug, Parser)]
#[command(name = "clipsync")]
struct Args {
    #[arg(long, global = true)]
    socket: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    Status,
    Enable,
    Disable,
    Pair,
    Join { device_prefix: String, code: String },
    Devices,
    Forget { device_prefix: String },
}

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("{err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    let args = Args::parse();
    let socket = args.socket.unwrap_or_else(default_socket_path);
    let client = Client { socket };

    match args.command {
        Command::Status => print_status(client.request(json!({ "cmd": "status" })).await?)?,
        Command::Enable => {
            client.request(json!({ "cmd": "enable" })).await?;
            println!("enabled");
        }
        Command::Disable => {
            client.request(json!({ "cmd": "disable" })).await?;
            println!("disabled");
        }
        Command::Pair => pair(client).await?,
        Command::Join {
            device_prefix,
            code,
        } => {
            let id = resolve_device_prefix(&client, &device_prefix).await?;
            let response = client
                .request(json!({ "cmd": "pair_join", "device_id": id, "code": code }))
                .await?;
            println!(
                "paired: {}",
                response
                    .get("paired")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
            );
        }
        Command::Devices => print_devices(client.request(json!({ "cmd": "devices" })).await?)?,
        Command::Forget { device_prefix } => {
            let id = resolve_device_prefix(&client, &device_prefix).await?;
            client
                .request(json!({ "cmd": "forget", "device_id": id }))
                .await?;
            println!("forgot {device_prefix}");
        }
    }
    Ok(())
}

#[derive(Clone)]
struct Client {
    socket: PathBuf,
}

impl Client {
    async fn request(&self, request: Value) -> Result<Value> {
        let stream = UnixStream::connect(&self.socket)
            .await
            .with_context(|| format!("connecting to {}", self.socket.display()))?;
        let (read_half, mut write_half) = stream.into_split();
        let mut line = serde_json::to_vec(&request)?;
        line.push(b'\n');
        write_half.write_all(&line).await?;

        let mut reader = BufReader::new(read_half);
        let mut response = String::new();
        reader.read_line(&mut response).await?;
        if response.is_empty() {
            bail!("daemon closed connection without replying");
        }
        let response: Value = serde_json::from_str(&response)?;
        if response.get("ok").and_then(Value::as_bool) == Some(false) {
            bail!(
                "{}",
                response
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("daemon returned an error")
            );
        }
        Ok(response)
    }
}

fn print_status(response: Value) -> Result<()> {
    let enabled = bool_field(&response, "enabled")?;
    let connected = u64_field(&response, "peers_connected")?;
    let total = u64_field(&response, "peers_total")?;
    println!("clipsync: {}", if enabled { "enabled" } else { "disabled" });
    println!("peers:    {connected}/{total} connected");
    match response.get("last_sync") {
        Some(Value::Object(sync)) => {
            let time_ms = sync.get("time_ms").and_then(Value::as_u64).unwrap_or(0);
            let direction = sync
                .get("direction")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            let peer = sync
                .get("peer")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            println!("last sync: {time_ms} ({direction}, from {peer})");
        }
        _ => println!("last sync: never"),
    }
    let error = response
        .get("last_error")
        .and_then(Value::as_str)
        .unwrap_or("none");
    println!("error:    {error}");
    if let Some(fp) = response.get("fingerprint").and_then(Value::as_str) {
        println!("device:   {fp}");
    }
    Ok(())
}

fn print_devices(response: Value) -> Result<()> {
    let devices = response
        .get("devices")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("missing devices"))?;
    println!("ID\tNAME\tPAIRED\tCONNECTED\tDISCOVERED\tPAIRING");
    for device in devices {
        println!(
            "{}\t{}\t{}\t{}\t{}\t{}",
            device.get("id").and_then(Value::as_str).unwrap_or(""),
            device.get("name").and_then(Value::as_str).unwrap_or(""),
            device
                .get("paired")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            device
                .get("connected")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            device
                .get("discovered")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            device
                .get("pairing")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        );
    }
    Ok(())
}

async fn pair(client: Client) -> Result<()> {
    let before = client.request(json!({ "cmd": "devices" })).await?;
    let paired_before = paired_device_ids(&before);
    let response = client.request(json!({ "cmd": "pair_start" })).await?;
    let code = response
        .get("code")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("pair_start response missing code"))?;
    println!("Pairing code: {code} (valid 2 minutes)");
    for _ in 0..120 {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        if let Ok(devices) = client.request(json!({ "cmd": "devices" })).await {
            if let Some(target) = newly_paired_target(&paired_before, &devices) {
                println!("paired: {target}");
                return Ok(());
            }
        }
    }
    bail!("pairing timed out");
}

fn paired_device_ids(response: &Value) -> HashSet<String> {
    response
        .get("devices")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|device| device.get("paired").and_then(Value::as_bool) == Some(true))
        .filter_map(|device| device.get("id").and_then(Value::as_str))
        .map(ToOwned::to_owned)
        .collect()
}

fn newly_paired_target<'a>(baseline: &HashSet<String>, response: &'a Value) -> Option<&'a str> {
    response
        .get("devices")?
        .as_array()?
        .iter()
        .filter(|device| device.get("paired").and_then(Value::as_bool) == Some(true))
        .filter_map(|device| device.get("id").and_then(Value::as_str))
        .find(|id| !baseline.contains(*id))
}

async fn resolve_device_prefix(client: &Client, prefix: &str) -> Result<String> {
    let response = client.request(json!({ "cmd": "devices" })).await?;
    let devices = response
        .get("devices")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("missing devices"))?;
    let matches: Vec<&str> = devices
        .iter()
        .filter_map(|device| device.get("id").and_then(Value::as_str))
        .filter(|id| id.starts_with(prefix))
        .collect();
    match matches.as_slice() {
        [id] => Ok((*id).to_string()),
        [] => bail!("no device matches prefix {prefix}"),
        _ => bail!("device prefix {prefix} is ambiguous"),
    }
}

fn bool_field(value: &Value, key: &str) -> Result<bool> {
    value
        .get(key)
        .and_then(Value::as_bool)
        .ok_or_else(|| anyhow!("missing {key}"))
}

fn u64_field(value: &Value, key: &str) -> Result<u64> {
    value
        .get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| anyhow!("missing {key}"))
}

fn default_socket_path() -> PathBuf {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pairing_detects_target_transition_when_device_count_is_stable() {
        let before = json!({
            "devices": [
                { "id": "target", "paired": false, "connected": false },
                { "id": "existing", "paired": true, "connected": true }
            ]
        });
        let after = json!({
            "devices": [
                { "id": "target", "paired": true, "connected": true },
                { "id": "existing", "paired": true, "connected": true }
            ]
        });

        let baseline = paired_device_ids(&before);
        assert_eq!(newly_paired_target(&baseline, &before), None);
        assert_eq!(newly_paired_target(&baseline, &after), Some("target"));
    }
}
