//! The clipboard backend contract: the boundary between the sans-IO
//! [`crate::engine::Engine`] and a real platform clipboard (X11, macOS
//! pasteboard, ...).
//!
//! A backend watches the platform clipboard and reports [`BackendEvent`]s;
//! the daemon drives it with [`BackendCmd`]s decided by the engine.

use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

/// Events a clipboard backend reports to the daemon.
pub enum BackendEvent {
    /// The user copied something locally; `content` is what the backend read
    /// back from the platform clipboard.
    Changed { content: Vec<u8> },
    /// An application is pasting from a promise we placed.
    PasteRequested,
    /// The backend lost its platform resource (X server gone, pasteboard
    /// access denied, ...). It keeps retrying in the background; the daemon
    /// surfaces this in status.
    Degraded(String),
}

/// Commands the daemon sends down to a clipboard backend.
pub enum BackendCmd {
    /// Place a lazy-render promise on the platform clipboard.
    PlacePromise,
    /// Drop any promise currently held.
    ClearPromise,
    /// Fulfill the pending `PasteRequested` with this content.
    ServePaste(Vec<u8>),
    /// Read the platform clipboard's current content without side effects.
    ReadCurrent(oneshot::Sender<Option<Vec<u8>>>),
}

/// A clipboard backend: something that can be started, handing back a
/// command sink and an event stream.
pub trait ClipboardBackend: Send + 'static {
    /// Start the backend; returns (commands-in, events-out).
    fn start(self) -> (mpsc::Sender<BackendCmd>, mpsc::Receiver<BackendEvent>);
}

/// Shared state behind a [`FakeClipboard`] / [`FakeHandle`] pair.
struct FakeState {
    current: Option<Vec<u8>>,
    has_promise: bool,
    events_tx: Option<mpsc::Sender<BackendEvent>>,
    pending_paste_reply: Option<oneshot::Sender<Vec<u8>>>,
}

/// A fake clipboard backend for tests: no platform access, just shared state
/// driven by [`FakeHandle`] on the test side.
pub struct FakeClipboard {
    state: Arc<Mutex<FakeState>>,
}

impl FakeClipboard {
    pub fn new() -> (Self, FakeHandle) {
        let state = Arc::new(Mutex::new(FakeState {
            current: None,
            has_promise: false,
            events_tx: None,
            pending_paste_reply: None,
        }));
        (
            FakeClipboard {
                state: state.clone(),
            },
            FakeHandle { state },
        )
    }
}

/// Test-side handle for driving a [`FakeClipboard`]: simulate a local copy,
/// simulate an app pasting, and inspect the fake's current state.
pub struct FakeHandle {
    state: Arc<Mutex<FakeState>>,
}

impl FakeHandle {
    /// Simulate the user copying `content` locally.
    pub fn copy(&self, content: &[u8]) {
        let events_tx = {
            let mut st = self.state.lock().unwrap();
            st.current = Some(content.to_vec());
            st.has_promise = false;
            st.events_tx.clone()
        };
        if let Some(tx) = events_tx {
            let _ = tx.try_send(BackendEvent::Changed {
                content: content.to_vec(),
            });
        }
    }

    /// Simulate an application pasting from the clipboard. Blocks until the
    /// daemon serves the promise (if one is held); otherwise returns the
    /// current content immediately.
    pub async fn paste(&self) -> Vec<u8> {
        let (has_promise, events_tx) = {
            let st = self.state.lock().unwrap();
            (st.has_promise, st.events_tx.clone())
        };
        if !has_promise {
            return self
                .state
                .lock()
                .unwrap()
                .current
                .clone()
                .unwrap_or_default();
        }
        let (tx, rx) = oneshot::channel();
        {
            let mut st = self.state.lock().unwrap();
            st.pending_paste_reply = Some(tx);
        }
        if let Some(events_tx) = events_tx {
            let _ = events_tx.send(BackendEvent::PasteRequested).await;
        }
        rx.await.unwrap_or_default()
    }

    pub fn current(&self) -> Option<Vec<u8>> {
        self.state.lock().unwrap().current.clone()
    }

    pub fn has_promise(&self) -> bool {
        self.state.lock().unwrap().has_promise
    }
}

impl ClipboardBackend for FakeClipboard {
    fn start(self) -> (mpsc::Sender<BackendCmd>, mpsc::Receiver<BackendEvent>) {
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<BackendCmd>(32);
        let (event_tx, event_rx) = mpsc::channel::<BackendEvent>(32);
        self.state.lock().unwrap().events_tx = Some(event_tx);

        let state = self.state.clone();
        tokio::spawn(async move {
            while let Some(cmd) = cmd_rx.recv().await {
                match cmd {
                    BackendCmd::PlacePromise => {
                        state.lock().unwrap().has_promise = true;
                    }
                    BackendCmd::ClearPromise => {
                        state.lock().unwrap().has_promise = false;
                    }
                    BackendCmd::ServePaste(content) => {
                        let mut st = state.lock().unwrap();
                        st.current = Some(content.clone());
                        st.has_promise = false;
                        if let Some(reply) = st.pending_paste_reply.take() {
                            let _ = reply.send(content);
                        }
                    }
                    BackendCmd::ReadCurrent(reply) => {
                        let current = state.lock().unwrap().current.clone();
                        let _ = reply.send(current);
                    }
                }
            }
        });

        (cmd_tx, event_rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fake_clipboard_reports_copy_and_serves_paste() {
        let (fake, handle) = FakeClipboard::new();
        let (cmds, mut events) = fake.start();
        handle.copy(b"user copied this");
        match events.recv().await.unwrap() {
            BackendEvent::Changed { content } => assert_eq!(content, b"user copied this"),
            _ => panic!(),
        }
        cmds.send(BackendCmd::PlacePromise).await.unwrap();
        let paste = tokio::spawn(async move { handle.paste().await }); // blocks until served
        match events.recv().await.unwrap() {
            BackendEvent::PasteRequested => {}
            _ => panic!(),
        }
        cmds.send(BackendCmd::ServePaste(b"served".to_vec()))
            .await
            .unwrap();
        assert_eq!(paste.await.unwrap(), b"served");
    }
}
