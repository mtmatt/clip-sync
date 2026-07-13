use crate::control;
use anyhow::{Context, Result};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct Config {
    pub device_name: String,
    pub listen_port: u16,
    pub data_dir: PathBuf,
    pub socket_path: PathBuf,
}

impl Config {
    pub fn load() -> Result<Self> {
        let config_dir = dirs::config_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join("clipsync");
        let config_path = config_dir.join("config.toml");
        Self::load_from_or_create(&config_path)
    }

    pub fn load_from(path: &Path) -> Result<Self> {
        Self::load_from_or_create(path)
    }

    fn load_from_or_create(config_path: &Path) -> Result<Self> {
        let config_dir = config_path.parent().unwrap_or_else(|| Path::new("."));
        let default_data_dir = dirs::data_dir()
            .unwrap_or_else(|| config_dir.to_path_buf())
            .join("clipsync");
        let mut cfg = Config {
            device_name: default_device_name(),
            listen_port: 0,
            data_dir: default_data_dir,
            socket_path: control::default_socket_path(),
        };

        if config_path.exists() {
            let contents = std::fs::read_to_string(config_path)
                .with_context(|| format!("reading {}", config_path.display()))?;
            apply_simple_config(&mut cfg, &contents);
        } else {
            std::fs::create_dir_all(config_dir)
                .with_context(|| format!("creating {}", config_dir.display()))?;
            std::fs::write(config_path, cfg.to_config_file())
                .with_context(|| format!("writing default {}", config_path.display()))?;
        }
        Ok(cfg)
    }

    fn to_config_file(&self) -> String {
        format!(
            "device_name = \"{}\"\nlisten_port = {}\ndata_dir = \"{}\"\nsocket_path = \"{}\"\n",
            escape_config_string(&self.device_name),
            self.listen_port,
            escape_config_string(&self.data_dir.display().to_string()),
            escape_config_string(&self.socket_path.display().to_string())
        )
    }
}

fn default_device_name() -> String {
    std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "clipsync-device".to_string())
}

fn apply_simple_config(cfg: &mut Config, contents: &str) {
    for line in contents.lines() {
        let line = strip_comment(line).trim();
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        let value = value.trim().trim_matches('"');
        match key {
            "device_name" if !value.is_empty() => cfg.device_name = value.to_string(),
            "listen_port" => {
                if let Ok(port) = value.parse() {
                    cfg.listen_port = port;
                }
            }
            "data_dir" if !value.is_empty() => cfg.data_dir = PathBuf::from(value),
            "socket_path" if !value.is_empty() => cfg.socket_path = PathBuf::from(value),
            _ => {}
        }
    }
}

fn escape_config_string(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

/// Strips a trailing `#` comment, but only when the `#` is outside a
/// double-quoted span, so a value such as `data_dir = "/home/u/proj#1"` keeps
/// its `#` instead of being silently truncated.
fn strip_comment(line: &str) -> &str {
    let mut in_quotes = false;
    for (i, ch) in line.char_indices() {
        match ch {
            '"' => in_quotes = !in_quotes,
            '#' if !in_quotes => return &line[..i],
            _ => {}
        }
    }
    line
}
