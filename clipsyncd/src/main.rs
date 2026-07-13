use anyhow::{anyhow, Result};
use clap::Parser;
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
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

fn main() -> Result<()> {
    #[cfg(target_os = "macos")]
    if std::env::args_os().nth(1).as_deref()
        == Some(std::ffi::OsStr::new(clipsyncd::backend_macos::HELPER_ARG))
    {
        return clipsyncd::backend_macos::run_helper_stdio();
    }

    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async_main())
}

async fn async_main() -> Result<()> {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let config = match args.config {
        Some(path) => Config::load_from(&path)?,
        None => Config::load()?,
    };

    #[cfg(target_os = "macos")]
    let backend = clipsyncd::backend_macos::MacosBackend::new()?;
    #[cfg(target_os = "linux")]
    let backend = clipsyncd::backend_x11::X11Backend::new()?;
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let (backend, _fake_handle) = FakeClipboard::new();

    let mut handle = DaemonBuilder::new(config).backend(backend).run().await?;
    tracing::info!(port = handle.port, "listening");
    let fatal_error = tokio::select! {
        signal = tokio::signal::ctrl_c() => {
            signal?;
            None
        }
        failure = handle.wait_for_failure() => Some(failure),
    };
    handle.shutdown().await;
    if let Some(error) = fatal_error {
        return Err(anyhow!(error));
    }
    Ok(())
}
