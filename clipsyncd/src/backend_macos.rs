use crate::backend::{BackendCmd, BackendEvent, ClipboardBackend};
use anyhow::{Context, Result};
use objc2::rc::Retained;
use objc2::runtime::ProtocolObject;
use objc2::{define_class, msg_send, sel, DefinedClass, MainThreadMarker, MainThreadOnly};
use objc2_app_kit::{
    NSApplication, NSPasteboard, NSPasteboardItem, NSPasteboardItemDataProvider, NSPasteboardType,
    NSPasteboardTypeString, NSPasteboardWriting,
};
use objc2_foundation::{NSArray, NSObject, NSObjectProtocol, NSString, NSTimer};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{mpsc as sync_mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{mpsc, oneshot};

pub const HELPER_ARG: &str = "--macos-pasteboard-helper";

const MAX_HELPER_FRAME: u32 = 16 * 1024 * 1024;

#[derive(Debug, Deserialize, PartialEq, Serialize)]
enum HelperCommand {
    PlacePromise,
    ClearPromise,
    ServePaste(Vec<u8>),
    ReadCurrent(u64),
    Shutdown,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
enum HelperEvent {
    Changed(Vec<u8>),
    PasteRequested,
    Degraded(String),
    Current(u64, Option<Vec<u8>>),
}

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
    let main_thread = MainThreadMarker::new()
        .context("macOS pasteboard helper must run on the process main thread")?;
    let application = NSApplication::sharedApplication(main_thread);
    let pasteboard = NSPasteboard::generalPasteboard();

    let pending_reply = new_pending_paste_reply();
    let (command_tx, command_rx) = sync_mpsc::channel();
    let (event_tx, event_rx) = sync_mpsc::channel();
    let (writer_status_tx, writer_status_rx) = sync_mpsc::channel();

    let writer = thread::Builder::new()
        .name("macos-pasteboard-helper-stdout".to_owned())
        .spawn(move || {
            let result = write_helper_events(event_rx);
            let status = result.as_ref().map(|_| ()).map_err(ToString::to_string);
            let _ = writer_status_tx.send(status);
            result
        })
        .context("spawn macOS pasteboard helper stdout writer")?;

    let reader_events = event_tx.clone();
    let reader_pending_reply = pending_reply.clone();
    thread::Builder::new()
        .name("macos-pasteboard-helper-stdin".to_owned())
        .spawn(move || {
            read_helper_commands(command_tx, reader_events, reader_pending_reply);
        })
        .context("spawn macOS pasteboard helper stdin reader")?;

    let controller = HelperController::new(
        main_thread,
        HelperMainState::new(
            pasteboard,
            command_rx,
            event_tx.clone(),
            pending_reply,
            writer_status_rx,
        ),
    );
    // SAFETY: `tick:` is registered below with the exact Objective-C signature
    // expected by this timer target.
    let timer = unsafe {
        NSTimer::scheduledTimerWithTimeInterval_target_selector_userInfo_repeats(
            0.02,
            &controller,
            sel!(tick:),
            None,
            true,
        )
    };

    application.run();
    timer.invalidate();
    let helper_result = controller.take_result();
    drop(controller);
    drop(event_tx);
    drop(application);

    let Some(helper_result) = helper_result else {
        return Err(anyhow::anyhow!(
            "macOS application event loop stopped without a helper result"
        ));
    };
    let writer_result = writer
        .join()
        .map_err(|_| anyhow::anyhow!("macOS pasteboard helper stdout writer panicked"))?;

    helper_result?;
    writer_result.context("write macOS pasteboard helper event")
}

type PasteReply = sync_mpsc::Sender<Vec<u8>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct PasteRequestToken(u64);

#[derive(Default)]
struct PendingPasteReplyState {
    next_token: u64,
    current: Option<(PasteRequestToken, PasteReply)>,
}

type PendingPasteReply = Arc<Mutex<PendingPasteReplyState>>;

#[derive(Debug, Eq, PartialEq)]
enum InstallPendingReplyError {
    AlreadyPending,
    StatePoisoned,
}

fn new_pending_paste_reply() -> PendingPasteReply {
    Arc::new(Mutex::new(PendingPasteReplyState::default()))
}

fn install_pending_reply(
    pending_reply: &PendingPasteReply,
    reply: PasteReply,
) -> std::result::Result<PasteRequestToken, InstallPendingReplyError> {
    let Ok(mut pending_reply) = pending_reply.lock() else {
        return Err(InstallPendingReplyError::StatePoisoned);
    };
    if pending_reply.current.is_some() {
        return Err(InstallPendingReplyError::AlreadyPending);
    }

    let token = PasteRequestToken(pending_reply.next_token);
    pending_reply.next_token = pending_reply.next_token.wrapping_add(1);
    pending_reply.current = Some((token, reply));
    Ok(token)
}

fn clear_pending_reply_if_matches(
    pending_reply: &PendingPasteReply,
    token: PasteRequestToken,
) -> bool {
    let Ok(mut pending_reply) = pending_reply.lock() else {
        return false;
    };
    if pending_reply.current.as_ref().map(|(current, _)| *current) != Some(token) {
        return false;
    }
    pending_reply.current.take();
    true
}

fn clear_all_pending_replies(pending_reply: &PendingPasteReply) {
    if let Ok(mut pending_reply) = pending_reply.lock() {
        pending_reply.current.take();
    }
}

enum HelperMainCommand {
    PlacePromise,
    ClearPromise,
    ReadCurrent(u64),
    Shutdown,
    ReaderFailed(String),
}

fn read_helper_commands(
    commands: sync_mpsc::Sender<HelperMainCommand>,
    events: sync_mpsc::Sender<HelperEvent>,
    pending_reply: PendingPasteReply,
) {
    let stdin = io::stdin();
    let mut stdin = stdin.lock();
    loop {
        match read_frame::<_, HelperCommand>(&mut stdin) {
            Ok(HelperCommand::PlacePromise) => {
                if commands.send(HelperMainCommand::PlacePromise).is_err() {
                    return;
                }
            }
            Ok(HelperCommand::ClearPromise) => {
                if commands.send(HelperMainCommand::ClearPromise).is_err() {
                    return;
                }
            }
            Ok(HelperCommand::ServePaste(content)) => {
                serve_pending_paste(&pending_reply, &events, content);
            }
            Ok(HelperCommand::ReadCurrent(id)) => {
                if commands.send(HelperMainCommand::ReadCurrent(id)).is_err() {
                    return;
                }
            }
            Ok(HelperCommand::Shutdown) => {
                let _ = commands.send(HelperMainCommand::Shutdown);
                return;
            }
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
                let _ = commands.send(HelperMainCommand::Shutdown);
                return;
            }
            Err(err) => {
                let message = format!("failed to read macOS pasteboard helper command: {err}");
                let _ = events.send(HelperEvent::Degraded(message.clone()));
                let _ = commands.send(HelperMainCommand::ReaderFailed(message));
                return;
            }
        }
    }
}

fn write_helper_events(events: sync_mpsc::Receiver<HelperEvent>) -> io::Result<()> {
    let stdout = io::stdout();
    let mut stdout = stdout.lock();
    for event in events {
        write_frame(&mut stdout, &event)?;
    }
    Ok(())
}

struct ProviderIvars {
    events: sync_mpsc::Sender<HelperEvent>,
    pending_reply: PendingPasteReply,
}

define_class!(
    // SAFETY:
    // - NSObject has no subclassing requirements.
    // - PasteboardProvider and its AppKit callback remain on the process main thread.
    #[unsafe(super = NSObject)]
    #[thread_kind = MainThreadOnly]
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
            let request_token = match install_pending_reply(&self.ivars().pending_reply, reply_tx) {
                Ok(token) => token,
                Err(InstallPendingReplyError::AlreadyPending) => {
                    let _ = self.ivars().events.send(HelperEvent::Degraded(
                        "paste request arrived while another request is pending".to_owned(),
                    ));
                    return;
                }
                Err(InstallPendingReplyError::StatePoisoned) => {
                    let _ = self.ivars().events.send(HelperEvent::Degraded(
                        "paste reply state lock is poisoned".to_owned(),
                    ));
                    return;
                }
            };

            if self
                .ivars()
                .events
                .send(HelperEvent::PasteRequested)
                .is_err()
            {
                clear_pending_reply_if_matches(&self.ivars().pending_reply, request_token);
                return;
            }

            let content = match reply_rx.recv_timeout(Duration::from_millis(500)) {
                Ok(content) => content,
                Err(sync_mpsc::RecvTimeoutError::Timeout) => {
                    clear_pending_reply_if_matches(&self.ivars().pending_reply, request_token);
                    let _ = self.ivars().events.send(HelperEvent::Degraded(
                        "paste fulfillment timed out after 500 ms".to_owned(),
                    ));
                    return;
                }
                Err(sync_mpsc::RecvTimeoutError::Disconnected) => {
                    clear_pending_reply_if_matches(&self.ivars().pending_reply, request_token);
                    let _ = self.ivars().events.send(HelperEvent::Degraded(
                        "paste fulfillment reply channel disconnected".to_owned(),
                    ));
                    return;
                }
            };
            clear_pending_reply_if_matches(&self.ivars().pending_reply, request_token);
            let Ok(content) = String::from_utf8(content) else {
                let _ = self.ivars().events.send(HelperEvent::Degraded(
                    "clipboard paste content is not valid UTF-8".to_owned(),
                ));
                return;
            };
            if !item.setString_forType(&NSString::from_str(&content), pasteboard_string_type()) {
                let _ = self.ivars().events.send(HelperEvent::Degraded(
                    "NSPasteboardItem rejected promised string content".to_owned(),
                ));
            }
        }
    }
);

impl PasteboardProvider {
    fn new(
        main_thread: MainThreadMarker,
        events: sync_mpsc::Sender<HelperEvent>,
        pending_reply: PendingPasteReply,
    ) -> Retained<Self> {
        let this = Self::alloc(main_thread).set_ivars(ProviderIvars {
            events,
            pending_reply,
        });
        // SAFETY: This invokes NSObject's parameterless initializer.
        unsafe { msg_send![super(this), init] }
    }
}

struct ActivePromise {
    _provider: Retained<PasteboardProvider>,
    _item: Retained<NSPasteboardItem>,
}

struct HelperMainState {
    pasteboard: Retained<NSPasteboard>,
    commands: sync_mpsc::Receiver<HelperMainCommand>,
    events: sync_mpsc::Sender<HelperEvent>,
    pending_reply: PendingPasteReply,
    writer_status: sync_mpsc::Receiver<std::result::Result<(), String>>,
    promise: Option<ActivePromise>,
    last_change_count: isize,
    own_change_count: Option<isize>,
    next_poll: Instant,
    exit_result: Option<Result<()>>,
}

struct HelperControllerIvars {
    state: RefCell<HelperMainState>,
}

define_class!(
    // SAFETY:
    // - NSObject has no subclassing requirements.
    // - HelperController and all of its state remain on the process main thread.
    #[unsafe(super = NSObject)]
    #[thread_kind = MainThreadOnly]
    #[ivars = HelperControllerIvars]
    struct HelperController;

    // SAFETY: NSObjectProtocol has no additional safety requirements.
    unsafe impl NSObjectProtocol for HelperController {}

    impl HelperController {
        // SAFETY: This selector is invoked only by the main-thread NSTimer.
        #[unsafe(method(tick:))]
        fn timer_fired(&self, _timer: &NSTimer) {
            let should_stop = {
                let mut state = self.ivars().state.borrow_mut();
                if state.exit_result.is_some() {
                    false
                } else if let Some(result) = state.step() {
                    state.exit_result = Some(result);
                    true
                } else {
                    false
                }
            };
            if should_stop {
                NSApplication::sharedApplication(self.mtm()).stop(None);
            }
        }
    }
);

impl HelperController {
    fn new(main_thread: MainThreadMarker, state: HelperMainState) -> Retained<Self> {
        let this = Self::alloc(main_thread).set_ivars(HelperControllerIvars {
            state: RefCell::new(state),
        });
        // SAFETY: This invokes NSObject's parameterless initializer.
        unsafe { msg_send![super(this), init] }
    }

    fn take_result(&self) -> Option<Result<()>> {
        self.ivars().state.borrow_mut().exit_result.take()
    }
}

impl HelperMainState {
    fn new(
        pasteboard: Retained<NSPasteboard>,
        commands: sync_mpsc::Receiver<HelperMainCommand>,
        events: sync_mpsc::Sender<HelperEvent>,
        pending_reply: PendingPasteReply,
        writer_status: sync_mpsc::Receiver<std::result::Result<(), String>>,
    ) -> Self {
        let last_change_count = pasteboard.changeCount();
        Self {
            pasteboard,
            commands,
            events,
            pending_reply,
            writer_status,
            promise: None,
            last_change_count,
            own_change_count: None,
            next_poll: Instant::now() + Duration::from_millis(200),
            exit_result: None,
        }
    }
}

#[derive(Default)]
struct ParentBridgeState {
    next_read_id: u64,
    pending_reads: HashMap<u64, oneshot::Sender<Option<Vec<u8>>>>,
    promise_active: bool,
}

impl ParentBridgeState {
    fn command(&mut self, command: BackendCmd) -> HelperCommand {
        match command {
            BackendCmd::PlacePromise => {
                self.promise_active = true;
                HelperCommand::PlacePromise
            }
            BackendCmd::ClearPromise => {
                self.promise_active = false;
                HelperCommand::ClearPromise
            }
            BackendCmd::ServePaste(content) => {
                self.promise_active = false;
                HelperCommand::ServePaste(content)
            }
            BackendCmd::ReadCurrent(reply) => {
                let id = self.next_available_read_id();
                self.pending_reads.insert(id, reply);
                HelperCommand::ReadCurrent(id)
            }
        }
    }

    fn event(&mut self, event: HelperEvent) -> std::result::Result<Option<BackendEvent>, String> {
        match event {
            HelperEvent::Changed(content) => {
                self.promise_active = false;
                Ok(Some(BackendEvent::Changed { content }))
            }
            HelperEvent::PasteRequested => Ok(Some(BackendEvent::PasteRequested)),
            HelperEvent::Degraded(message) => Ok(Some(BackendEvent::Degraded(message))),
            HelperEvent::Current(id, content) => {
                let Some(reply) = self.pending_reads.remove(&id) else {
                    return Err(format!(
                        "macOS pasteboard helper returned unknown read id {id}"
                    ));
                };
                let _ = reply.send(content);
                Ok(None)
            }
        }
    }

    fn fail_outstanding_reads(&mut self) {
        for (_, reply) in self.pending_reads.drain() {
            let _ = reply.send(None);
        }
    }

    fn replay_command(&self) -> Option<HelperCommand> {
        self.promise_active.then_some(HelperCommand::PlacePromise)
    }

    fn next_available_read_id(&mut self) -> u64 {
        loop {
            let id = self.next_read_id;
            self.next_read_id = self.next_read_id.wrapping_add(1);
            if !self.pending_reads.contains_key(&id) {
                return id;
            }
        }
    }
}

struct RestartBackoff {
    next: Duration,
}

impl Default for RestartBackoff {
    fn default() -> Self {
        Self {
            next: Duration::from_millis(50),
        }
    }
}

impl RestartBackoff {
    fn next_delay(&mut self) -> Duration {
        let delay = self.next;
        self.next = self.next.saturating_mul(2).min(Duration::from_secs(1));
        delay
    }

    fn record_successful_traffic(&mut self) {
        self.next = Duration::from_millis(50);
    }
}

pub struct MacosBackend {
    helper_executable: PathBuf,
}

impl MacosBackend {
    pub fn new() -> Result<Self> {
        let helper_executable =
            std::env::current_exe().context("locate clipsyncd helper executable")?;
        Ok(Self { helper_executable })
    }

    #[doc(hidden)]
    pub fn with_helper_executable(path: PathBuf) -> Self {
        Self {
            helper_executable: path,
        }
    }
}

impl ClipboardBackend for MacosBackend {
    fn start(self) -> (mpsc::Sender<BackendCmd>, mpsc::Receiver<BackendEvent>) {
        let (cmd_tx, cmd_rx) = mpsc::channel::<BackendCmd>(32);
        let (event_tx, event_rx) = mpsc::channel::<BackendEvent>(32);
        tokio::spawn(run_parent_bridge(self.helper_executable, cmd_rx, event_tx));
        (cmd_tx, event_rx)
    }
}

enum BridgeExit {
    CommandsClosed,
    Failed {
        message: String,
        successful_traffic: bool,
    },
}

async fn run_parent_bridge(
    helper_executable: PathBuf,
    mut commands: mpsc::Receiver<BackendCmd>,
    events: mpsc::Sender<BackendEvent>,
) {
    let mut backoff = RestartBackoff::default();
    let mut state = ParentBridgeState::default();
    while !commands.is_closed() {
        let child = spawn_helper(&helper_executable);
        let (mut child, mut stdin, stdout) = match child {
            Ok(child) => child,
            Err(err) => {
                if events
                    .send(BackendEvent::Degraded(format!(
                        "failed to start macOS pasteboard helper: {err}"
                    )))
                    .await
                    .is_err()
                {
                    return;
                }
                tokio::time::sleep(backoff.next_delay()).await;
                continue;
            }
        };

        let (reader, mut helper_events) = spawn_helper_event_reader(stdout);
        let outcome = if let Some(command) = state.replay_command() {
            match write_async_frame(&mut stdin, &command).await {
                Ok(()) => {
                    bridge_helper(
                        &mut stdin,
                        &mut helper_events,
                        &mut commands,
                        &events,
                        &mut state,
                    )
                    .await
                }
                Err(err) => BridgeExit::Failed {
                    message: format!("failed to replay macOS pasteboard helper promise: {err}"),
                    successful_traffic: false,
                },
            }
        } else {
            bridge_helper(
                &mut stdin,
                &mut helper_events,
                &mut commands,
                &events,
                &mut state,
            )
            .await
        };
        state.fail_outstanding_reads();
        drop(stdin);
        reader.abort();
        let _ = reader.await;

        match outcome {
            BridgeExit::CommandsClosed => {
                reap_helper(&mut child, true).await;
                return;
            }
            BridgeExit::Failed {
                message,
                successful_traffic,
            } => {
                reap_helper(&mut child, false).await;
                if events.send(BackendEvent::Degraded(message)).await.is_err() {
                    return;
                }
                if successful_traffic {
                    backoff.record_successful_traffic();
                }
            }
        }

        if commands.is_closed() {
            return;
        }
        tokio::time::sleep(backoff.next_delay()).await;
    }
}

fn spawn_helper(path: &PathBuf) -> io::Result<(Child, ChildStdin, ChildStdout)> {
    let mut child = Command::new(path)
        .arg(HELPER_ARG)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()?;
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| io::Error::other("macOS pasteboard helper stdin was not piped"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("macOS pasteboard helper stdout was not piped"))?;
    Ok((child, stdin, stdout))
}

async fn bridge_helper(
    stdin: &mut ChildStdin,
    helper_events: &mut mpsc::Receiver<io::Result<HelperEvent>>,
    commands: &mut mpsc::Receiver<BackendCmd>,
    events: &mpsc::Sender<BackendEvent>,
    state: &mut ParentBridgeState,
) -> BridgeExit {
    let mut successful_traffic = false;
    loop {
        tokio::select! {
            command = commands.recv() => {
                let Some(command) = command else {
                    let _ = write_async_frame(stdin, &HelperCommand::Shutdown).await;
                    return BridgeExit::CommandsClosed;
                };
                let command = state.command(command);
                if let Err(err) = write_async_frame(stdin, &command).await {
                    return BridgeExit::Failed {
                        message: format!(
                            "failed to write macOS pasteboard helper command: {err}"
                        ),
                        successful_traffic,
                    };
                }
            }
            event = helper_events.recv() => {
                let event = match event {
                    Some(Ok(event)) => event,
                    Some(Err(err)) => {
                        return BridgeExit::Failed {
                            message: format!(
                                "failed to read macOS pasteboard helper event: {err}"
                            ),
                            successful_traffic,
                        };
                    }
                    None => return BridgeExit::Failed {
                        message: "macOS pasteboard helper event reader stopped without status"
                            .to_owned(),
                        successful_traffic,
                    },
                };
                match state.event(event) {
                    Ok(Some(event)) => {
                        successful_traffic = true;
                        if events.send(event).await.is_err() {
                            return BridgeExit::CommandsClosed;
                        }
                    }
                    Ok(None) => successful_traffic = true,
                    Err(message) => return BridgeExit::Failed {
                        message,
                        successful_traffic,
                    },
                }
            }
        }
    }
}

fn spawn_helper_event_reader(
    mut stdout: ChildStdout,
) -> (
    tokio::task::JoinHandle<()>,
    mpsc::Receiver<io::Result<HelperEvent>>,
) {
    let (events_tx, events_rx) = mpsc::channel(32);
    let reader = tokio::spawn(async move {
        loop {
            let event = read_async_frame::<_, HelperEvent>(&mut stdout).await;
            let should_stop = event.is_err();
            if events_tx.send(event).await.is_err() || should_stop {
                return;
            }
        }
    });
    (reader, events_rx)
}

async fn reap_helper(child: &mut Child, graceful: bool) {
    let wait = if graceful {
        Duration::from_secs(1)
    } else {
        Duration::from_millis(250)
    };
    if tokio::time::timeout(wait, child.wait()).await.is_err() {
        let _ = child.start_kill();
        let _ = child.wait().await;
    }
}

async fn read_async_frame<R: AsyncRead + Unpin, T: DeserializeOwned>(
    reader: &mut R,
) -> io::Result<T> {
    let length = reader.read_u32().await?;
    if length > MAX_HELPER_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("helper frame length {length} exceeds maximum {MAX_HELPER_FRAME}"),
        ));
    }

    let mut payload = vec![0_u8; length as usize];
    reader.read_exact(&mut payload).await?;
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

async fn write_async_frame<W: AsyncWrite + Unpin, T: Serialize>(
    writer: &mut W,
    value: &T,
) -> io::Result<()> {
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

    writer.write_u32(length).await?;
    writer.write_all(&payload).await?;
    writer.flush().await
}

impl HelperMainState {
    fn step(&mut self) -> Option<Result<()>> {
        loop {
            match self.commands.try_recv() {
                Ok(HelperMainCommand::PlacePromise) => {
                    self.promise =
                        place_promise(&self.pasteboard, &self.events, &self.pending_reply);
                    self.own_change_count = Some(self.pasteboard.changeCount());
                }
                Ok(HelperMainCommand::ClearPromise) => {
                    // Never restore a clipboard snapshot here: that could overwrite a
                    // concurrent local copy. Dropping our provider only revokes the promise.
                    self.promise = None;
                    clear_all_pending_replies(&self.pending_reply);
                }
                Ok(HelperMainCommand::ReadCurrent(id)) => {
                    let content = if self.promise.is_some() {
                        None
                    } else {
                        read_current(&self.pasteboard)
                    };
                    if self.events.send(HelperEvent::Current(id, content)).is_err() {
                        return Some(Err(anyhow::anyhow!(
                            "macOS pasteboard helper stdout writer stopped"
                        )));
                    }
                }
                Ok(HelperMainCommand::Shutdown) => return Some(Ok(())),
                Ok(HelperMainCommand::ReaderFailed(message)) => {
                    return Some(Err(anyhow::anyhow!(message)))
                }
                Err(sync_mpsc::TryRecvError::Empty) => break,
                Err(sync_mpsc::TryRecvError::Disconnected) => return Some(Ok(())),
            }
        }

        if Instant::now() >= self.next_poll {
            let change_count = self.pasteboard.changeCount();
            if change_count != self.last_change_count {
                self.last_change_count = change_count;
                if self.own_change_count == Some(change_count) {
                    self.own_change_count = None;
                } else {
                    self.own_change_count = None;
                    self.promise = None;
                    clear_all_pending_replies(&self.pending_reply);
                    if let Some(content) = read_current(&self.pasteboard) {
                        if self.events.send(HelperEvent::Changed(content)).is_err() {
                            return Some(Err(anyhow::anyhow!(
                                "macOS pasteboard helper stdout writer stopped"
                            )));
                        }
                    }
                }
            }
            self.next_poll = Instant::now() + Duration::from_millis(200);
        }

        match self.writer_status.try_recv() {
            Ok(Ok(())) => {
                return Some(Err(anyhow::anyhow!(
                    "macOS pasteboard helper stdout writer stopped unexpectedly"
                )))
            }
            Ok(Err(message)) => {
                return Some(Err(anyhow::anyhow!(
                    "write macOS pasteboard helper event: {message}"
                )));
            }
            Err(sync_mpsc::TryRecvError::Empty) => {}
            Err(sync_mpsc::TryRecvError::Disconnected) => {
                return Some(Err(anyhow::anyhow!(
                    "macOS pasteboard helper stdout writer stopped without status"
                )))
            }
        }

        None
    }
}

fn place_promise(
    pasteboard: &NSPasteboard,
    events: &sync_mpsc::Sender<HelperEvent>,
    pending_reply: &PendingPasteReply,
) -> Option<ActivePromise> {
    clear_all_pending_replies(pending_reply);
    pasteboard.clearContents();

    let Some(main_thread) = MainThreadMarker::new() else {
        let _ = events.send(HelperEvent::Degraded(
            "pasteboard promise was not placed on the process main thread".to_owned(),
        ));
        return None;
    };
    let provider = PasteboardProvider::new(main_thread, events.clone(), pending_reply.clone());
    let item = NSPasteboardItem::new();
    let provider_object: &ProtocolObject<dyn NSPasteboardItemDataProvider> =
        ProtocolObject::from_ref(&*provider);
    let types = NSArray::from_slice(&[pasteboard_string_type()]);
    if !item.setDataProvider_forTypes(provider_object, &types) {
        let _ = events.send(HelperEvent::Degraded(
            "NSPasteboardItem rejected its data provider".to_owned(),
        ));
        return None;
    }

    let writable: &ProtocolObject<dyn NSPasteboardWriting> = ProtocolObject::from_ref(&*item);
    let objects = NSArray::from_slice(&[writable]);
    if !pasteboard.writeObjects(&objects) {
        let _ = events.send(HelperEvent::Degraded(
            "NSPasteboard rejected promised clipboard content".to_owned(),
        ));
        return None;
    }
    Some(ActivePromise {
        _provider: provider,
        _item: item,
    })
}

fn read_current(pasteboard: &NSPasteboard) -> Option<Vec<u8>> {
    pasteboard
        .stringForType(pasteboard_string_type())
        .map(|content| content.to_string().into_bytes())
        .filter(|content| clipsync_proto::validate_content_len(content.len()).is_ok())
}

fn pasteboard_string_type() -> &'static NSPasteboardType {
    // SAFETY: AppKit exports NSPasteboardTypeString for the lifetime of the process.
    unsafe { NSPasteboardTypeString }
}

fn serve_pending_paste(
    pending_reply: &PendingPasteReply,
    events: &sync_mpsc::Sender<HelperEvent>,
    content: Vec<u8>,
) {
    let mut pending_reply = match pending_reply.lock() {
        Ok(pending_reply) => pending_reply,
        Err(_) => {
            let _ = events.send(HelperEvent::Degraded(
                "paste reply state lock is poisoned".to_owned(),
            ));
            return;
        }
    };
    let Some((_token, reply)) = pending_reply.current.take() else {
        drop(pending_reply);
        let _ = events.send(HelperEvent::Degraded(
            "received ServePaste without a pending request".to_owned(),
        ));
        return;
    };
    drop(pending_reply);
    if reply.send(content).is_err() {
        let _ = events.send(HelperEvent::Degraded(
            "paste fulfillment receiver disconnected".to_owned(),
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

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

    #[test]
    fn helper_serve_routes_to_pending_reply() {
        let (reply_tx, reply_rx) = sync_mpsc::channel();
        let pending_reply = new_pending_paste_reply();
        install_pending_reply(&pending_reply, reply_tx).unwrap();
        let (event_tx, event_rx) = sync_mpsc::channel();

        serve_pending_paste(&pending_reply, &event_tx, b"from-test".to_vec());

        assert_eq!(reply_rx.recv().unwrap(), b"from-test");
        assert!(event_rx.try_recv().is_err());
    }

    #[test]
    fn helper_serve_without_pending_reply_degrades() {
        let pending_reply = new_pending_paste_reply();
        let (event_tx, event_rx) = sync_mpsc::channel();

        serve_pending_paste(&pending_reply, &event_tx, b"unexpected".to_vec());

        assert_eq!(
            event_rx.recv().unwrap(),
            HelperEvent::Degraded("received ServePaste without a pending request".to_owned())
        );
    }

    #[test]
    fn helper_serve_with_disconnected_reply_degrades() {
        let (reply_tx, reply_rx) = sync_mpsc::channel();
        drop(reply_rx);
        let pending_reply = new_pending_paste_reply();
        install_pending_reply(&pending_reply, reply_tx).unwrap();
        let (event_tx, event_rx) = sync_mpsc::channel();

        serve_pending_paste(&pending_reply, &event_tx, b"from-test".to_vec());

        assert_eq!(
            event_rx.recv().unwrap(),
            HelperEvent::Degraded("paste fulfillment receiver disconnected".to_owned())
        );
    }

    #[test]
    fn helper_second_pending_reply_is_rejected_without_replacing_first() {
        let pending_reply = new_pending_paste_reply();
        let (first_tx, first_rx) = sync_mpsc::channel();
        let first_token = install_pending_reply(&pending_reply, first_tx).unwrap();
        let (second_tx, _second_rx) = sync_mpsc::channel();

        assert_eq!(
            install_pending_reply(&pending_reply, second_tx),
            Err(InstallPendingReplyError::AlreadyPending)
        );
        assert!(!clear_pending_reply_if_matches(
            &pending_reply,
            PasteRequestToken(first_token.0.wrapping_add(1))
        ));

        let (event_tx, event_rx) = sync_mpsc::channel();
        serve_pending_paste(&pending_reply, &event_tx, b"first".to_vec());
        assert_eq!(first_rx.recv().unwrap(), b"first");
        assert!(event_rx.try_recv().is_err());

        let (third_tx, _third_rx) = sync_mpsc::channel();
        let third_token = install_pending_reply(&pending_reply, third_tx).unwrap();
        assert!(!clear_pending_reply_if_matches(&pending_reply, first_token));
        assert!(clear_pending_reply_if_matches(&pending_reply, third_token));
    }

    #[tokio::test]
    async fn parent_bridge_translates_commands_events_and_matches_read_ids() {
        let mut state = ParentBridgeState::default();

        assert_eq!(
            state.command(BackendCmd::PlacePromise),
            HelperCommand::PlacePromise
        );
        assert_eq!(
            state.command(BackendCmd::ClearPromise),
            HelperCommand::ClearPromise
        );
        assert_eq!(
            state.command(BackendCmd::ServePaste(b"served".to_vec())),
            HelperCommand::ServePaste(b"served".to_vec())
        );

        let (first_tx, first_rx) = tokio::sync::oneshot::channel();
        let (second_tx, second_rx) = tokio::sync::oneshot::channel();
        let first_id = match state.command(BackendCmd::ReadCurrent(first_tx)) {
            HelperCommand::ReadCurrent(id) => id,
            command => panic!("unexpected helper command: {command:?}"),
        };
        let second_id = match state.command(BackendCmd::ReadCurrent(second_tx)) {
            HelperCommand::ReadCurrent(id) => id,
            command => panic!("unexpected helper command: {command:?}"),
        };
        assert_ne!(first_id, second_id);

        assert!(state
            .event(HelperEvent::Current(second_id, Some(b"second".to_vec())))
            .unwrap()
            .is_none());
        assert!(state
            .event(HelperEvent::Current(first_id, Some(b"first".to_vec())))
            .unwrap()
            .is_none());
        assert_eq!(first_rx.await.unwrap(), Some(b"first".to_vec()));
        assert_eq!(second_rx.await.unwrap(), Some(b"second".to_vec()));

        match state
            .event(HelperEvent::Changed(b"copied".to_vec()))
            .unwrap()
            .unwrap()
        {
            BackendEvent::Changed { content } => assert_eq!(content, b"copied"),
            _ => panic!("unexpected backend event"),
        }
        assert!(matches!(
            state.event(HelperEvent::PasteRequested).unwrap(),
            Some(BackendEvent::PasteRequested)
        ));
        match state
            .event(HelperEvent::Degraded("helper warning".to_owned()))
            .unwrap()
            .unwrap()
        {
            BackendEvent::Degraded(message) => assert_eq!(message, "helper warning"),
            _ => panic!("unexpected backend event"),
        }
        match state.event(HelperEvent::Current(999, None)) {
            Err(message) => assert!(message.contains("unknown read id 999")),
            Ok(_) => panic!("unknown read id was accepted"),
        }
    }

    #[tokio::test]
    async fn parent_bridge_fails_outstanding_reads_when_helper_fails() {
        let mut state = ParentBridgeState::default();
        let (first_tx, first_rx) = tokio::sync::oneshot::channel();
        let (second_tx, second_rx) = tokio::sync::oneshot::channel();
        let _ = state.command(BackendCmd::ReadCurrent(first_tx));
        let _ = state.command(BackendCmd::ReadCurrent(second_tx));

        state.fail_outstanding_reads();

        assert_eq!(first_rx.await.unwrap(), None);
        assert_eq!(second_rx.await.unwrap(), None);
    }

    #[test]
    fn parent_bridge_persists_and_clears_logical_promise_state() {
        let mut state = ParentBridgeState::default();

        assert_eq!(state.replay_command(), None);
        assert_eq!(
            state.command(BackendCmd::PlacePromise),
            HelperCommand::PlacePromise
        );
        assert_eq!(state.replay_command(), Some(HelperCommand::PlacePromise));

        let event = state
            .event(HelperEvent::Changed(b"local".to_vec()))
            .unwrap();
        assert!(matches!(event, Some(BackendEvent::Changed { .. })));
        assert_eq!(state.replay_command(), None);

        let _ = state.command(BackendCmd::PlacePromise);
        assert_eq!(
            state.command(BackendCmd::ServePaste(b"served".to_vec())),
            HelperCommand::ServePaste(b"served".to_vec())
        );
        assert_eq!(state.replay_command(), None);

        let _ = state.command(BackendCmd::PlacePromise);
        assert_eq!(
            state.command(BackendCmd::ClearPromise),
            HelperCommand::ClearPromise
        );
        assert_eq!(state.replay_command(), None);
    }

    #[test]
    fn restart_backoff_resets_after_successful_helper_traffic() {
        let mut backoff = RestartBackoff::default();

        assert_eq!(backoff.next_delay(), Duration::from_millis(50));
        assert_eq!(backoff.next_delay(), Duration::from_millis(100));
        assert_eq!(backoff.next_delay(), Duration::from_millis(200));
        backoff.record_successful_traffic();
        assert_eq!(backoff.next_delay(), Duration::from_millis(50));
    }
}
