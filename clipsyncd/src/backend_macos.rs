use crate::backend::{BackendCmd, BackendEvent, ClipboardBackend};
use anyhow::Result;
use objc2::rc::Retained;
use objc2::runtime::ProtocolObject;
use objc2::{define_class, msg_send, AnyThread, DefinedClass};
use objc2_app_kit::{
    NSPasteboard, NSPasteboardItem, NSPasteboardItemDataProvider, NSPasteboardType,
    NSPasteboardTypeString, NSPasteboardWriting,
};
use objc2_foundation::{NSArray, NSDate, NSObject, NSObjectProtocol, NSRunLoop, NSString};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::io::{self, Read, Write};
use std::process::Stdio;
use std::sync::{mpsc as sync_mpsc, Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::time::interval;

pub const HELPER_ARG: &str = "--macos-pasteboard-helper";

#[allow(dead_code)]
const MAX_HELPER_FRAME: u32 = 16 * 1024 * 1024;

#[allow(dead_code)]
#[derive(Debug, Deserialize, PartialEq, Serialize)]
enum HelperCommand {
    PlacePromise,
    ClearPromise,
    ServePaste(Vec<u8>),
    ReadCurrent(u64),
    Shutdown,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize, PartialEq, Serialize)]
enum HelperEvent {
    Changed(Vec<u8>),
    PasteRequested,
    Degraded(String),
    Current(u64, Option<Vec<u8>>),
}

#[allow(dead_code)]
fn read_frame<R: Read, T: DeserializeOwned>(reader: &mut R) -> io::Result<T> {
    let mut length = [0_u8; 4];
    reader.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length);
    if length > MAX_HELPER_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("helper frame length {length} exceeds maximum {MAX_HELPER_FRAME}"),
        ));
    }

    let mut payload = vec![0_u8; length as usize];
    reader.read_exact(&mut payload)?;
    let (value, remainder) = postcard::take_from_bytes(&payload)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    if !remainder.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "helper frame contains {} trailing payload bytes",
                remainder.len()
            ),
        ));
    }
    Ok(value)
}

#[allow(dead_code)]
fn write_frame<W: Write, T: Serialize>(writer: &mut W, value: &T) -> io::Result<()> {
    let payload = postcard::to_allocvec(value)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    let length = u32::try_from(payload.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "helper frame payload length exceeds u32",
        )
    })?;
    if length > MAX_HELPER_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("helper frame length {length} exceeds maximum {MAX_HELPER_FRAME}"),
        ));
    }

    writer.write_all(&length.to_be_bytes())?;
    writer.write_all(&payload)?;
    writer.flush()
}

pub fn run_helper_stdio() -> Result<()> {
    Ok(())
}

#[allow(dead_code)]
type PasteReply = sync_mpsc::Sender<Vec<u8>>;
#[allow(dead_code)]
type PendingPasteReply = Arc<Mutex<Option<PasteReply>>>;

#[allow(dead_code)]
struct ProviderIvars {
    events: sync_mpsc::Sender<BackendEvent>,
    pending_reply: PendingPasteReply,
}

define_class!(
    // SAFETY:
    // - NSObject has no subclassing requirements.
    // - ProviderIvars is Send + Sync, so the provider can safely be called by AppKit.
    #[unsafe(super = NSObject)]
    #[thread_kind = AnyThread]
    #[ivars = ProviderIvars]
    struct PasteboardProvider;

    // SAFETY: NSObjectProtocol has no additional safety requirements.
    unsafe impl NSObjectProtocol for PasteboardProvider {}

    // SAFETY: The method signature matches NSPasteboardItemDataProvider.
    unsafe impl NSPasteboardItemDataProvider for PasteboardProvider {
        #[unsafe(method(pasteboard:item:provideDataForType:))]
        fn provide_data_for_type(
            &self,
            _pasteboard: Option<&NSPasteboard>,
            item: &NSPasteboardItem,
            _type: &NSPasteboardType,
        ) {
            let (reply_tx, reply_rx) = sync_mpsc::channel();
            let Ok(mut pending_reply) = self.ivars().pending_reply.lock() else {
                return;
            };
            *pending_reply = Some(reply_tx);
            drop(pending_reply);

            if self
                .ivars()
                .events
                .send(BackendEvent::PasteRequested)
                .is_err()
            {
                clear_pending_reply(&self.ivars().pending_reply);
                return;
            }

            let content = reply_rx.recv_timeout(Duration::from_millis(500));
            clear_pending_reply(&self.ivars().pending_reply);
            let Ok(content) = content else {
                return;
            };
            let Ok(content) = String::from_utf8(content) else {
                let _ = self.ivars().events.send(BackendEvent::Degraded(
                    "clipboard paste content is not valid UTF-8".to_owned(),
                ));
                return;
            };
            if !item.setString_forType(&NSString::from_str(&content), pasteboard_string_type()) {
                let _ = self.ivars().events.send(BackendEvent::Degraded(
                    "NSPasteboardItem rejected promised string content".to_owned(),
                ));
            }
        }
    }
);

impl PasteboardProvider {
    #[allow(dead_code)]
    fn new(
        events: sync_mpsc::Sender<BackendEvent>,
        pending_reply: PendingPasteReply,
    ) -> Retained<Self> {
        let this = Self::alloc().set_ivars(ProviderIvars {
            events,
            pending_reply,
        });
        // SAFETY: This invokes NSObject's parameterless initializer.
        unsafe { msg_send![super(this), init] }
    }
}

#[allow(dead_code)]
enum NativeCmd {
    PlacePromise,
    ClearPromise,
    ReadCurrent(tokio::sync::oneshot::Sender<Option<Vec<u8>>>),
}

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

#[allow(dead_code)]
fn pasteboard_thread(
    commands: sync_mpsc::Receiver<NativeCmd>,
    events: sync_mpsc::Sender<BackendEvent>,
    pending_reply: PendingPasteReply,
) {
    let pasteboard = NSPasteboard::generalPasteboard();
    // NSPasteboardItem calls its data provider through the thread's CFRunLoop.
    let run_loop = NSRunLoop::currentRunLoop();
    let mut provider: Option<Retained<PasteboardProvider>> = None;
    let mut last_change_count = pasteboard.changeCount();
    let mut own_change_count = None;
    let mut next_poll = Instant::now() + Duration::from_millis(200);

    loop {
        loop {
            match commands.try_recv() {
                Ok(NativeCmd::PlacePromise) => {
                    provider = place_promise(&pasteboard, &events, &pending_reply);
                    own_change_count = Some(pasteboard.changeCount());
                }
                Ok(NativeCmd::ClearPromise) => {
                    // Never restore a clipboard snapshot here: that could overwrite a
                    // concurrent local copy. Dropping our provider only revokes the promise.
                    provider = None;
                    clear_pending_reply(&pending_reply);
                }
                Ok(NativeCmd::ReadCurrent(reply)) => {
                    let _ = reply.send(read_current(&pasteboard));
                }
                Err(sync_mpsc::TryRecvError::Empty) => break,
                Err(sync_mpsc::TryRecvError::Disconnected) => return,
            }
        }

        if Instant::now() >= next_poll {
            let change_count = pasteboard.changeCount();
            if change_count != last_change_count {
                last_change_count = change_count;
                if own_change_count == Some(change_count) {
                    own_change_count = None;
                } else if let Some(content) = read_current(&pasteboard) {
                    let _ = events.send(BackendEvent::Changed { content });
                }
            }
            next_poll = Instant::now() + Duration::from_millis(200);
        }

        // Short turns keep the CFRunLoop responsive while bounding command latency.
        run_loop.runUntilDate(&NSDate::dateWithTimeIntervalSinceNow(0.02));

        // Keep the provider strongly retained for as long as the promise is active.
        std::hint::black_box(&provider);
    }
}

#[allow(dead_code)]
fn place_promise(
    pasteboard: &NSPasteboard,
    events: &sync_mpsc::Sender<BackendEvent>,
    pending_reply: &PendingPasteReply,
) -> Option<Retained<PasteboardProvider>> {
    clear_pending_reply(pending_reply);
    pasteboard.clearContents();

    let provider = PasteboardProvider::new(events.clone(), pending_reply.clone());
    let item = NSPasteboardItem::new();
    let provider_object: &ProtocolObject<dyn NSPasteboardItemDataProvider> =
        ProtocolObject::from_ref(&*provider);
    let types = NSArray::from_slice(&[pasteboard_string_type()]);
    if !item.setDataProvider_forTypes(provider_object, &types) {
        let _ = events.send(BackendEvent::Degraded(
            "NSPasteboardItem rejected its data provider".to_owned(),
        ));
        return None;
    }

    let writable: &ProtocolObject<dyn NSPasteboardWriting> = ProtocolObject::from_ref(&*item);
    let objects = NSArray::from_slice(&[writable]);
    if !pasteboard.writeObjects(&objects) {
        let _ = events.send(BackendEvent::Degraded(
            "NSPasteboard rejected promised clipboard content".to_owned(),
        ));
        return None;
    }
    Some(provider)
}

#[allow(dead_code)]
fn read_current(pasteboard: &NSPasteboard) -> Option<Vec<u8>> {
    pasteboard
        .stringForType(pasteboard_string_type())
        .map(|content| content.to_string().into_bytes())
}

#[allow(dead_code)]
fn pasteboard_string_type() -> &'static NSPasteboardType {
    // SAFETY: AppKit exports NSPasteboardTypeString for the lifetime of the process.
    unsafe { NSPasteboardTypeString }
}

#[allow(dead_code)]
fn serve_pending_paste(pending_reply: &PendingPasteReply, content: Vec<u8>) {
    let Ok(mut pending_reply) = pending_reply.lock() else {
        return;
    };
    if let Some(reply) = pending_reply.take() {
        let _ = reply.send(content);
    }
}

#[allow(dead_code)]
fn clear_pending_reply(pending_reply: &PendingPasteReply) {
    if let Ok(mut pending_reply) = pending_reply.lock() {
        pending_reply.take();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{BackendCmd, BackendEvent, ClipboardBackend};
    use std::io::Cursor;
    use std::process::{Command, Stdio};
    use tokio::time::{timeout, Duration};

    #[test]
    fn helper_frame_round_trips_every_command() {
        let commands = [
            HelperCommand::PlacePromise,
            HelperCommand::ClearPromise,
            HelperCommand::ServePaste(b"from-test".to_vec()),
            HelperCommand::ReadCurrent(42),
            HelperCommand::Shutdown,
        ];

        for command in commands {
            let mut frame = Vec::new();
            write_frame(&mut frame, &command).unwrap();
            assert_eq!(
                read_frame::<_, HelperCommand>(&mut Cursor::new(frame)).unwrap(),
                command
            );
        }
    }

    #[test]
    fn helper_frame_round_trips_every_event() {
        let events = [
            HelperEvent::Changed(b"from-test".to_vec()),
            HelperEvent::PasteRequested,
            HelperEvent::Degraded("test failure".to_owned()),
            HelperEvent::Current(42, Some(b"current".to_vec())),
            HelperEvent::Current(43, None),
        ];

        for event in events {
            let mut frame = Vec::new();
            write_frame(&mut frame, &event).unwrap();
            assert_eq!(
                read_frame::<_, HelperEvent>(&mut Cursor::new(frame)).unwrap(),
                event
            );
        }
    }

    #[test]
    fn helper_frame_rejects_declared_length_over_limit() {
        let mut frame = Cursor::new((MAX_HELPER_FRAME + 1).to_be_bytes());
        let err = read_frame::<_, HelperCommand>(&mut frame).unwrap_err();

        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("exceeds maximum"));
    }

    #[test]
    fn helper_frame_rejects_trailing_payload_bytes() {
        let mut payload = postcard::to_allocvec(&HelperCommand::Shutdown).unwrap();
        payload.push(0xff);
        let mut frame = (payload.len() as u32).to_be_bytes().to_vec();
        frame.extend_from_slice(&payload);

        let err = read_frame::<_, HelperCommand>(&mut Cursor::new(frame)).unwrap_err();

        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("trailing"));
    }

    #[test]
    fn helper_frame_rejects_encoded_payload_over_limit() {
        let command = HelperCommand::ServePaste(vec![0_u8; MAX_HELPER_FRAME as usize + 1]);
        let err = write_frame(&mut Vec::new(), &command).unwrap_err();

        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(err.to_string().contains("exceeds maximum"));
    }

    fn pbcopy(content: &[u8]) {
        let mut child = Command::new("pbcopy")
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        use std::io::Write;
        child.stdin.take().unwrap().write_all(content).unwrap();
        assert!(child.wait().unwrap().success());
    }

    #[tokio::test]
    #[ignore]
    async fn macos_backend_writes_and_observes_clipboard() {
        let backend = MacosBackend::new().unwrap();
        let (cmds, mut events) = backend.start();

        cmds.send(BackendCmd::PlacePromise).await.unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;
        if std::env::var("CI").is_err() {
            let paste = tokio::spawn(async {
                tokio::process::Command::new("pbpaste")
                    .output()
                    .await
                    .unwrap()
                    .stdout
            });

            match timeout(Duration::from_secs(3), events.recv())
                .await
                .unwrap()
                .unwrap()
            {
                BackendEvent::PasteRequested => {}
                _ => panic!("unexpected backend event"),
            }
            cmds.send(BackendCmd::ServePaste(b"from-test".to_vec()))
                .await
                .unwrap();
            assert_eq!(
                timeout(Duration::from_secs(3), paste)
                    .await
                    .unwrap()
                    .unwrap(),
                b"from-test"
            );
        }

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
