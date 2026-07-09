use crate::backend::{BackendCmd, BackendEvent, ClipboardBackend};
use anyhow::Result;
use std::process::Stdio;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::time::{interval, Duration};

pub struct MacosBackend;

impl MacosBackend {
    pub fn new() -> Result<Self> {
        Ok(Self)
    }
}

impl ClipboardBackend for MacosBackend {
    fn start(self) -> (mpsc::Sender<BackendCmd>, mpsc::Receiver<BackendEvent>) {
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<BackendCmd>(32);
        let (event_tx, event_rx) = mpsc::channel::<BackendEvent>(32);
        tokio::spawn(async move {
            let mut poll = interval(Duration::from_millis(200));
            let mut last_seen = read_clipboard().await.ok();
            loop {
                tokio::select! {
                    _ = poll.tick() => {
                        if let Ok(content) = read_clipboard().await {
                            if last_seen.as_ref() != Some(&content) {
                                last_seen = Some(content.clone());
                                let _ = event_tx.send(BackendEvent::Changed { content }).await;
                            }
                        }
                    }
                    cmd = cmd_rx.recv() => {
                        let Some(cmd) = cmd else { break; };
                        match cmd {
                            BackendCmd::PlacePromise => {}
                            BackendCmd::ClearPromise => {}
                            BackendCmd::ServePaste(content) => {
                                if let Err(err) = write_clipboard(&content).await {
                                    let _ = event_tx.send(BackendEvent::Degraded(err.to_string())).await;
                                } else {
                                    last_seen = Some(content);
                                }
                            }
                            BackendCmd::ReadCurrent(reply) => {
                                let _ = reply.send(read_clipboard().await.ok());
                            }
                        }
                    }
                }
            }
        });
        (cmd_tx, event_rx)
    }
}

async fn read_clipboard() -> Result<Vec<u8>> {
    let output = Command::new("pbpaste").output().await?;
    if !output.status.success() {
        anyhow::bail!("pbpaste failed with status {}", output.status);
    }
    Ok(output.stdout)
}

async fn write_clipboard(content: &[u8]) -> Result<()> {
    let mut child = Command::new("pbcopy").stdin(Stdio::piped()).spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(content).await?;
    }
    let status = child.wait().await?;
    if !status.success() {
        anyhow::bail!("pbcopy failed with status {status}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{BackendCmd, BackendEvent, ClipboardBackend};
    use std::process::{Command, Stdio};
    use tokio::time::{timeout, Duration};

    fn pbcopy(content: &[u8]) {
        let mut child = Command::new("pbcopy")
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        use std::io::Write;
        child.stdin.take().unwrap().write_all(content).unwrap();
        assert!(child.wait().unwrap().success());
    }

    fn pbpaste() -> Vec<u8> {
        Command::new("pbpaste").output().unwrap().stdout
    }

    #[tokio::test]
    #[ignore]
    async fn macos_backend_writes_and_observes_clipboard() {
        let backend = MacosBackend::new().unwrap();
        let (cmds, mut events) = backend.start();

        cmds.send(BackendCmd::PlacePromise).await.unwrap();
        cmds.send(BackendCmd::ServePaste(b"from-test".to_vec()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(pbpaste(), b"from-test");

        pbcopy(b"from-pbcopy");
        let event = timeout(Duration::from_secs(3), events.recv())
            .await
            .unwrap()
            .unwrap();
        match event {
            BackendEvent::Changed { content } => assert_eq!(content, b"from-pbcopy"),
            _ => panic!("unexpected backend event"),
        }
    }
}
