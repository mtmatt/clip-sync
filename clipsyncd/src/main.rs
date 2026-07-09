use anyhow::Result;
use clap::Parser;
use clipsyncd::backend::FakeClipboard;
use clipsyncd::config::Config;
use clipsyncd::daemon::DaemonBuilder;
use std::path::PathBuf;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    config: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let config = match args.config {
        Some(path) => Config::load_from(&path)?,
        None => Config::load()?,
    };

    // Platform backends are implemented in Tasks 12 and 13. Until those land,
    // keep the daemon composition executable for wiring and control testing.
    let (backend, _fake_handle) = FakeClipboard::new();
    let handle = DaemonBuilder::new(config).backend(backend).run().await?;
    tracing::info!(port = handle.port, "listening");
    tokio::signal::ctrl_c().await?;
    handle.shutdown().await;
    Ok(())
}
