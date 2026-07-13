use crate::backend::{BackendCmd, BackendEvent, ClipboardBackend};
use anyhow::{Context, Result};
use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::Range;
use std::sync::mpsc as sync_mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use x11rb::connection::{Connection, RequestConnection};
use x11rb::cookie::VoidCookie;
use x11rb::errors::{ConnectionError, ReplyError};
use x11rb::protocol::xfixes::{self, SelectionEventMask};
use x11rb::protocol::xproto::{
    Atom, AtomEnum, ChangeWindowAttributesAux, ConnectionExt as _, CreateWindowAux, EventMask,
    GetPropertyReply, PropMode, Property, SelectionNotifyEvent, SelectionRequestEvent, Window,
    WindowClass, SELECTION_NOTIFY_EVENT,
};
use x11rb::protocol::Event;
use x11rb::rust_connection::RustConnection;
use x11rb::wrapper::{ConnectionExt as _, GrabServer};
use x11rb::{COPY_FROM_PARENT, NONE};

const MAX_CLIPBOARD_BYTES: usize = clipsync_proto::MAX_CONTENT_BYTES;
const PROPERTY_LONG_LENGTH: u32 = (MAX_CLIPBOARD_BYTES as u32 / 4) + 1;
const PASTE_WAIT: Duration = Duration::from_millis(500);
const CONVERSION_WAIT: Duration = Duration::from_secs(2);
const IDLE_WAIT: Duration = Duration::from_millis(5);
const RECONNECT_WAIT: Duration = Duration::from_millis(250);
const CHANGE_PROPERTY_OVERHEAD: usize = 24;
const COMMAND_BATCH: usize = 32;
const EVENT_BATCH: usize = 64;
const MAX_DEFERRED_COMMANDS: usize = 64;
const MAX_PENDING_READS: usize = 64;
const MAX_OUTGOING_TRANSFERS: usize = 32;
const MAX_DEFERRED_EVENTS: usize = 128;
const TRANSFER_PROPERTY_COUNT: usize = 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RotationAction {
    KeepRunning,
    KeepServicingOutbound,
    RotateNow,
}

fn rotation_action(rotation_requested: bool, active_outbound: usize) -> RotationAction {
    if !rotation_requested {
        RotationAction::KeepRunning
    } else if active_outbound == 0 {
        RotationAction::RotateNow
    } else {
        RotationAction::KeepServicingOutbound
    }
}

fn reconnect_delay(intentional_rotation: bool) -> Duration {
    if intentional_rotation {
        Duration::ZERO
    } else {
        RECONNECT_WAIT
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RequestKind {
    Targets,
    Utf8,
    Unsupported,
}

fn classify_target(target: Atom, targets: Atom, utf8: Atom) -> RequestKind {
    if target == targets {
        RequestKind::Targets
    } else if target == utf8 {
        RequestKind::Utf8
    } else {
        RequestKind::Unsupported
    }
}

fn is_internal_conversion(
    requestor: Window,
    property: Atom,
    target: Atom,
    window: Window,
    transfers: &[Atom],
    utf8: Atom,
) -> bool {
    requestor == window && transfers.contains(&property) && target == utf8
}

#[derive(Debug, Eq, PartialEq)]
struct PropertyChunk {
    format: u8,
    bytes_after: u32,
    value: Vec<u8>,
}

impl From<GetPropertyReply> for PropertyChunk {
    fn from(reply: GetPropertyReply) -> Self {
        Self {
            format: reply.format,
            bytes_after: reply.bytes_after,
            value: reply.value,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TransferError {
    InvalidFormat,
    TooLarge,
}

fn validate_direct_chunk(chunk: PropertyChunk) -> std::result::Result<Vec<u8>, TransferError> {
    if chunk.format != 8 {
        return Err(TransferError::InvalidFormat);
    }
    if chunk.bytes_after != 0 || chunk.value.len() > MAX_CLIPBOARD_BYTES {
        return Err(TransferError::TooLarge);
    }
    Ok(chunk.value)
}

#[derive(Debug, Eq, PartialEq)]
struct IncrementalTransfer {
    content: Vec<u8>,
}

impl IncrementalTransfer {
    fn new(advertised_bytes: u32) -> std::result::Result<Self, TransferError> {
        if advertised_bytes as usize > MAX_CLIPBOARD_BYTES {
            return Err(TransferError::TooLarge);
        }
        Ok(Self {
            content: Vec::with_capacity(advertised_bytes as usize),
        })
    }

    fn push(
        &mut self,
        chunk: PropertyChunk,
    ) -> std::result::Result<Option<Vec<u8>>, TransferError> {
        if chunk.format != 8 {
            return Err(TransferError::InvalidFormat);
        }
        if chunk.bytes_after != 0
            || self.content.len().saturating_add(chunk.value.len()) > MAX_CLIPBOARD_BYTES
        {
            return Err(TransferError::TooLarge);
        }
        if chunk.value.is_empty() {
            return Ok(Some(std::mem::take(&mut self.content)));
        }
        self.content.extend_from_slice(&chunk.value);
        Ok(None)
    }
}

#[derive(Clone, Default)]
enum LogicalClipboard {
    #[default]
    Empty,
    Promised,
    Materialized(Arc<[u8]>),
}

impl LogicalClipboard {
    fn place_promise(&mut self) {
        *self = Self::Promised;
    }

    fn materialize(&mut self, content: Vec<u8>) -> std::result::Result<Arc<[u8]>, TransferError> {
        if content.len() > MAX_CLIPBOARD_BYTES {
            return Err(TransferError::TooLarge);
        }
        let content: Arc<[u8]> = content.into();
        *self = Self::Materialized(content.clone());
        Ok(content)
    }

    fn clear(&mut self) {
        *self = Self::Empty;
    }

    fn should_replay_ownership(&self) -> bool {
        !matches!(self, Self::Empty)
    }

    fn needs_materialization(&self) -> bool {
        matches!(self, Self::Promised)
    }

    fn materialized(&self) -> Option<Arc<[u8]>> {
        match self {
            Self::Materialized(content) => Some(content.clone()),
            Self::Empty | Self::Promised => None,
        }
    }

    fn read_owned(&self) -> Option<Vec<u8>> {
        self.materialized().map(|content| content.to_vec())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReplayDecision {
    LeaveAlone,
    Reclaim,
    ClearAndObserve { owner: Window },
}

fn replay_decision(logical: &LogicalClipboard, owner: Window) -> ReplayDecision {
    if !logical.should_replay_ownership() {
        ReplayDecision::LeaveAlone
    } else if owner == NONE {
        ReplayDecision::Reclaim
    } else {
        ReplayDecision::ClearAndObserve { owner }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RecoveryDecision {
    LeaveAlone,
    Resolved,
    Observe { owner: Window },
}

fn recovery_decision(
    needs_rescan: bool,
    _logical: &LogicalClipboard,
    owner: Window,
    our_window: Window,
) -> RecoveryDecision {
    if !needs_rescan {
        RecoveryDecision::LeaveAlone
    } else if owner == NONE || owner == our_window {
        RecoveryDecision::Resolved
    } else {
        RecoveryDecision::Observe { owner }
    }
}

fn selection_request_time_is_valid(request_time: u32, ownership_time: Option<u32>) -> bool {
    request_time == 0
        || ownership_time.is_none_or(|owned_since| {
            request_time == owned_since || request_time.wrapping_sub(owned_since) < (1 << 31)
        })
}

#[derive(Default)]
struct ServerTimestampTracker {
    last: Option<u32>,
}

impl ServerTimestampTracker {
    fn accept(&mut self, timestamp: u32) -> bool {
        if timestamp == 0
            || self
                .last
                .is_some_and(|last| timestamp == last || timestamp.wrapping_sub(last) >= (1 << 31))
        {
            return false;
        }
        self.last = Some(timestamp);
        true
    }
}

struct TransferPropertyPool {
    available: VecDeque<Atom>,
    in_use: HashSet<Atom>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TransferPropertyPoolExhausted;

impl TransferPropertyPool {
    fn new(properties: Vec<Atom>) -> Self {
        Self {
            available: properties.into(),
            in_use: HashSet::new(),
        }
    }

    fn acquire(&mut self) -> std::result::Result<Atom, TransferPropertyPoolExhausted> {
        let property = self
            .available
            .pop_front()
            .ok_or(TransferPropertyPoolExhausted)?;
        self.in_use.insert(property);
        Ok(property)
    }

    fn finish(&mut self, property: Atom) {
        self.in_use.remove(&property);
    }

    fn is_exhausted(&self) -> bool {
        self.available.is_empty() && self.in_use.is_empty()
    }
}

fn deliver_or_coalesce_changed(
    events: &mpsc::Sender<BackendEvent>,
    pending: &mut Option<Vec<u8>>,
    content: Vec<u8>,
) {
    if pending.is_some() {
        *pending = Some(content);
        return;
    }
    match events.try_send(BackendEvent::Changed { content }) {
        Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {}
        Err(mpsc::error::TrySendError::Full(BackendEvent::Changed { content })) => {
            *pending = Some(content);
        }
        Err(mpsc::error::TrySendError::Full(_)) => unreachable!(),
    }
}

fn retry_coalesced_changed(events: &mpsc::Sender<BackendEvent>, pending: &mut Option<Vec<u8>>) {
    if let Some(content) = pending.take() {
        deliver_or_coalesce_changed(events, pending, content);
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct OwnerStamp {
    owner: Window,
    timestamp: u32,
    selection_timestamp: u32,
}

#[derive(Default)]
struct OwnerTracker {
    current: Option<OwnerStamp>,
}

impl OwnerTracker {
    fn accept(&mut self, stamp: OwnerStamp) -> bool {
        if self.current.is_some_and(|current| {
            stamp.timestamp != current.timestamp
                && stamp.timestamp.wrapping_sub(current.timestamp) >= (1 << 31)
        }) {
            return false;
        }
        self.current = Some(stamp);
        true
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ConversionIdentity {
    owner: Window,
    request_time: u32,
    property: Atom,
}

impl ConversionIdentity {
    fn matches(&self, owner: Window, request_time: u32, property: Atom) -> bool {
        self.owner == owner && self.request_time == request_time && self.property == property
    }

    fn accepts_property_event(&self, owner: Window, timestamp: u32, property: Atom) -> bool {
        self.owner == owner
            && self.property == property
            && (timestamp == self.request_time
                || timestamp.wrapping_sub(self.request_time) < (1 << 31))
    }

    fn matches_request(&self, request_time: u32, property: Atom) -> bool {
        self.request_time == request_time && self.property == property
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum OutboundMode {
    Direct,
    Incremental { chunk_bytes: usize },
    Refuse,
}

fn max_change_property_payload(max_request_bytes: usize) -> usize {
    max_request_bytes
        .saturating_sub(CHANGE_PROPERTY_OVERHEAD)
        .min(MAX_CLIPBOARD_BYTES)
        & !3
}

fn choose_outbound_mode(content_bytes: usize, max_request_bytes: usize) -> OutboundMode {
    if content_bytes > MAX_CLIPBOARD_BYTES {
        return OutboundMode::Refuse;
    }
    let direct_limit = max_change_property_payload(max_request_bytes);
    if content_bytes <= direct_limit {
        OutboundMode::Direct
    } else if direct_limit >= 4 {
        OutboundMode::Incremental {
            chunk_bytes: direct_limit,
        }
    } else {
        OutboundMode::Refuse
    }
}

#[derive(Debug, Eq, PartialEq)]
enum OutgoingStep {
    Data(Range<usize>),
    End,
    Done,
}

struct OutgoingTransfer {
    content: Arc<[u8]>,
    chunk_bytes: usize,
    offset: usize,
    end_sent: bool,
    deadline: InactivityDeadline,
}

fn should_deselect_requestor(
    outgoing: &HashMap<(Window, Atom), OutgoingTransfer>,
    requestor: Window,
) -> bool {
    !outgoing.keys().any(|(window, _)| *window == requestor)
}

impl OutgoingTransfer {
    fn new(content: Arc<[u8]>, chunk_bytes: usize, now: Instant) -> Self {
        Self {
            content,
            chunk_bytes,
            offset: 0,
            end_sent: false,
            deadline: InactivityDeadline::new(now),
        }
    }

    fn next_step(&mut self) -> OutgoingStep {
        if self.offset < self.content.len() {
            let start = self.offset;
            self.offset = self
                .offset
                .saturating_add(self.chunk_bytes)
                .min(self.content.len());
            return OutgoingStep::Data(start..self.offset);
        }
        if !self.end_sent {
            self.end_sent = true;
            return OutgoingStep::End;
        }
        OutgoingStep::Done
    }
}

#[derive(Clone, Copy)]
struct InactivityDeadline {
    at: Instant,
}

impl InactivityDeadline {
    fn new(now: Instant) -> Self {
        Self {
            at: now + CONVERSION_WAIT,
        }
    }

    fn refresh(&mut self, now: Instant) {
        self.at = now + CONVERSION_WAIT;
    }

    fn expired(&self, now: Instant) -> bool {
        now >= self.at
    }
}

fn try_emit_paste_requested(events: &mpsc::Sender<BackendEvent>) -> bool {
    events.try_send(BackendEvent::PasteRequested).is_ok()
}

pub struct X11Backend;

impl X11Backend {
    pub fn new() -> Result<Self> {
        Ok(Self)
    }
}

impl ClipboardBackend for X11Backend {
    fn start(self) -> (mpsc::Sender<BackendCmd>, mpsc::Receiver<BackendEvent>) {
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<BackendCmd>(32);
        let (event_tx, event_rx) = mpsc::channel::<BackendEvent>(32);
        let (native_cmd_tx, native_cmd_rx) = sync_mpsc::channel();

        tokio::spawn(async move {
            while let Some(cmd) = cmd_rx.recv().await {
                if native_cmd_tx.send(cmd).is_err() {
                    break;
                }
            }
        });

        let thread_events = event_tx.clone();
        if let Err(err) = thread::Builder::new()
            .name("clipsync-x11".to_owned())
            .spawn(move || run_x11_thread(native_cmd_rx, thread_events))
        {
            let _ = event_tx.try_send(BackendEvent::Degraded(format!(
                "failed to spawn X11 clipboard thread: {err}"
            )));
        }

        (cmd_tx, event_rx)
    }
}

fn run_x11_thread(commands: sync_mpsc::Receiver<BackendCmd>, events: mpsc::Sender<BackendEvent>) {
    let mut deferred = VecDeque::new();
    let mut logical = LogicalClipboard::default();
    let mut pending_changed = None;
    let mut needs_rescan = false;
    loop {
        retry_coalesced_changed(&events, &mut pending_changed);
        let session_result = match X11Session::connect(
            events.clone(),
            &mut logical,
            &mut pending_changed,
            &mut needs_rescan,
        ) {
            Ok(session) => session.run(&commands, &mut deferred),
            Err(err) => Err(err),
        };
        let delay = match session_result {
            Ok(RunExit::CommandsClosed) => return,
            Ok(RunExit::RotateSession) => {
                needs_rescan = true;
                reconnect_delay(true)
            }
            Err(err) => {
                needs_rescan = true;
                report_degraded(&events, &err);
                reconnect_delay(false)
            }
        };
        if delay.is_zero() {
            continue;
        }

        for _ in 0..COMMAND_BATCH {
            let command = match deferred.pop_front() {
                Some(command) => Some(command),
                None => match commands.try_recv() {
                    Ok(command) => Some(command),
                    Err(sync_mpsc::TryRecvError::Empty) => None,
                    Err(sync_mpsc::TryRecvError::Disconnected) => return,
                },
            };
            let Some(command) = command else {
                break;
            };
            handle_disconnected_command(command, &mut logical);
        }
        thread::sleep(delay);
    }
}

fn handle_disconnected_command(command: BackendCmd, logical: &mut LogicalClipboard) {
    match command {
        BackendCmd::PlacePromise => logical.place_promise(),
        BackendCmd::ClearPromise => logical.clear(),
        BackendCmd::ServePaste(_) => {}
        BackendCmd::ReadCurrent(reply) => {
            let _ = reply.send(None);
        }
    }
}

fn report_degraded(events: &mpsc::Sender<BackendEvent>, error: &anyhow::Error) {
    let _ = events.try_send(BackendEvent::Degraded(error.to_string()));
}

#[derive(Clone)]
struct Atoms {
    clipboard: Atom,
    utf8: Atom,
    targets: Atom,
    transfer_properties: Vec<Atom>,
    incr: Atom,
    time: Atom,
}

enum ConversionPurpose {
    Observe,
    Read(oneshot::Sender<Option<Vec<u8>>>),
}

enum ConversionStage {
    SelectionNotify,
    Incremental(IncrementalTransfer),
}

struct PendingConversion {
    purpose: ConversionPurpose,
    stage: ConversionStage,
    identity: ConversionIdentity,
    deadline: InactivityDeadline,
}

enum RunExit {
    CommandsClosed,
    RotateSession,
}

struct X11Session<'a> {
    connection: RustConnection,
    window: Window,
    atoms: Atoms,
    events: mpsc::Sender<BackendEvent>,
    logical: &'a mut LogicalClipboard,
    pending_changed: &'a mut Option<Vec<u8>>,
    needs_rescan: &'a mut bool,
    owners: OwnerTracker,
    pending: Option<PendingConversion>,
    pending_observation: Option<OwnerStamp>,
    pending_reads: VecDeque<oneshot::Sender<Option<Vec<u8>>>>,
    outgoing: HashMap<(Window, Atom), OutgoingTransfer>,
    transfer_properties: TransferPropertyPool,
    deferred_events: VecDeque<Event>,
    server_timestamps: ServerTimestampTracker,
    ownership_timestamp: Option<u32>,
    max_request_bytes: usize,
    commands_closed: bool,
    force_reconnect: bool,
    rotation_requested: bool,
}

impl<'a> X11Session<'a> {
    fn connect(
        events: mpsc::Sender<BackendEvent>,
        logical: &'a mut LogicalClipboard,
        pending_changed: &'a mut Option<Vec<u8>>,
        needs_rescan: &'a mut bool,
    ) -> Result<Self> {
        let (connection, screen_number) = x11rb::connect(None).context("connect to X11 display")?;
        let screen = &connection.setup().roots[screen_number];
        let root = screen.root;
        let window = connection
            .generate_id()
            .context("allocate X11 clipboard window")?;
        connection
            .create_window(
                COPY_FROM_PARENT as u8,
                window,
                root,
                0,
                0,
                1,
                1,
                0,
                WindowClass::INPUT_OUTPUT,
                COPY_FROM_PARENT,
                &CreateWindowAux::new().event_mask(EventMask::PROPERTY_CHANGE),
            )
            .context("create X11 clipboard window")?
            .check()
            .context("create X11 clipboard window")?;

        let mut transfer_properties = Vec::with_capacity(TRANSFER_PROPERTY_COUNT);
        for index in 0..TRANSFER_PROPERTY_COUNT {
            transfer_properties.push(intern_atom(
                &connection,
                format!("CLIPSYNC_SEL_{index}").as_bytes(),
            )?);
        }
        let atoms = Atoms {
            clipboard: intern_atom(&connection, b"CLIPBOARD")?,
            utf8: intern_atom(&connection, b"UTF8_STRING")?,
            targets: intern_atom(&connection, b"TARGETS")?,
            transfer_properties,
            incr: intern_atom(&connection, b"INCR")?,
            time: intern_atom(&connection, b"CLIPSYNC_TIME")?,
        };
        let xfixes_version = xfixes::query_version(&connection, 5, 0)
            .context("query XFixes version")?
            .reply()
            .context("query XFixes version")?;
        if xfixes_version.major_version < 2 {
            anyhow::bail!(
                "XFixes 2.0 is required for clipboard owner notifications (server has {}.{})",
                xfixes_version.major_version,
                xfixes_version.minor_version
            );
        }
        xfixes::select_selection_input(
            &connection,
            window,
            atoms.clipboard,
            SelectionEventMask::SET_SELECTION_OWNER,
        )
        .context("subscribe to XFixes clipboard ownership")?
        .check()
        .context("subscribe to XFixes clipboard ownership")?;

        let mut deferred_events = VecDeque::new();
        let mut server_timestamps = ServerTimestampTracker::default();
        let mut pending_observation = None;
        let mut ownership_timestamp = None;
        if logical.should_replay_ownership() || *needs_rescan {
            let grab = GrabServer::grab(&connection)
                .context("lock X11 server while replaying clipboard")?;
            let mut owner = connection
                .get_selection_owner(atoms.clipboard)
                .context("query X11 clipboard owner before replay")?
                .reply()
                .context("query X11 clipboard owner before replay")?
                .owner;
            match replay_decision(logical, owner) {
                ReplayDecision::LeaveAlone => {}
                ReplayDecision::Reclaim => {
                    let timestamp = acquire_server_timestamp(
                        &connection,
                        window,
                        atoms.time,
                        &mut deferred_events,
                        &mut server_timestamps,
                    )?;
                    connection
                        .set_selection_owner(window, atoms.clipboard, timestamp)
                        .context("replay X11 clipboard ownership")?
                        .check()
                        .context("replay X11 clipboard ownership")?;
                    owner = connection
                        .get_selection_owner(atoms.clipboard)
                        .context("verify replayed X11 clipboard ownership")?
                        .reply()
                        .context("verify replayed X11 clipboard ownership")?
                        .owner;
                    if owner == window {
                        ownership_timestamp = Some(timestamp);
                    } else {
                        logical.clear();
                        pending_observation = (owner != NONE).then_some(OwnerStamp {
                            owner,
                            timestamp,
                            selection_timestamp: 0,
                        });
                    }
                }
                ReplayDecision::ClearAndObserve { owner } => {
                    logical.clear();
                    pending_observation = Some(OwnerStamp {
                        owner,
                        timestamp: 0,
                        selection_timestamp: 0,
                    });
                }
            }
            match recovery_decision(*needs_rescan, logical, owner, window) {
                RecoveryDecision::LeaveAlone => {}
                RecoveryDecision::Resolved => *needs_rescan = false,
                RecoveryDecision::Observe { owner } => {
                    pending_observation = Some(OwnerStamp {
                        owner,
                        timestamp: 0,
                        selection_timestamp: 0,
                    });
                    *needs_rescan = false;
                }
            }
            drop(grab);
        }
        let max_request_bytes = connection.maximum_request_bytes();
        connection.flush().context("initialize X11 clipboard")?;

        let property_pool = TransferPropertyPool::new(atoms.transfer_properties.clone());
        let mut session = Self {
            connection,
            window,
            atoms,
            events,
            logical,
            pending_changed,
            needs_rescan,
            owners: OwnerTracker::default(),
            pending: None,
            pending_observation,
            pending_reads: VecDeque::new(),
            outgoing: HashMap::new(),
            transfer_properties: property_pool,
            deferred_events,
            server_timestamps,
            ownership_timestamp,
            max_request_bytes,
            commands_closed: false,
            force_reconnect: false,
            rotation_requested: false,
        };
        session.start_next_conversion()?;
        Ok(session)
    }

    fn run(
        mut self,
        commands: &sync_mpsc::Receiver<BackendCmd>,
        deferred: &mut VecDeque<BackendCmd>,
    ) -> Result<RunExit> {
        let mut commands_open = true;
        loop {
            let mut worked = false;

            for _ in 0..COMMAND_BATCH {
                let command = match deferred.pop_front() {
                    Some(command) => Some(command),
                    None => match commands.try_recv() {
                        Ok(command) => Some(command),
                        Err(sync_mpsc::TryRecvError::Empty) => None,
                        Err(sync_mpsc::TryRecvError::Disconnected) => {
                            commands_open = false;
                            self.commands_closed = true;
                            None
                        }
                    },
                };
                match command {
                    Some(command) => {
                        self.handle_command(command)?;
                        worked = true;
                    }
                    None => break,
                }
            }

            for _ in 0..EVENT_BATCH {
                let event = match self.deferred_events.pop_front() {
                    Some(event) => Some(event),
                    None => self
                        .connection
                        .poll_for_event()
                        .context("poll X11 clipboard event")?,
                };
                let Some(event) = event else {
                    break;
                };
                self.handle_event(event, commands, deferred)?;
                worked = true;
            }

            let now = Instant::now();
            retry_coalesced_changed(&self.events, self.pending_changed);
            self.start_next_conversion()?;
            if self
                .pending
                .as_ref()
                .is_some_and(|pending| pending.deadline.expired(now))
            {
                self.complete_conversion(None)?;
                worked = true;
            }
            let expired: Vec<_> = self
                .outgoing
                .iter()
                .filter_map(|(key, transfer)| transfer.deadline.expired(now).then_some(*key))
                .collect();
            for key in expired {
                self.finish_outgoing_transfer(key)?;
            }

            self.connection.flush().context("flush X11 clipboard")?;
            match rotation_action(self.rotation_requested, self.outgoing.len()) {
                RotationAction::RotateNow => {
                    *self.needs_rescan = true;
                    return Ok(RunExit::RotateSession);
                }
                RotationAction::KeepRunning | RotationAction::KeepServicingOutbound => {}
            }
            if self.force_reconnect {
                anyhow::bail!("X11 command deferral limit exceeded");
            }
            if !commands_open || self.commands_closed {
                return Ok(RunExit::CommandsClosed);
            }
            if worked {
                continue;
            }

            match commands.recv_timeout(IDLE_WAIT) {
                Ok(command) => self.handle_command(command)?,
                Err(sync_mpsc::RecvTimeoutError::Timeout) => {}
                Err(sync_mpsc::RecvTimeoutError::Disconnected) => {
                    self.commands_closed = true;
                    return Ok(RunExit::CommandsClosed);
                }
            }
        }
    }

    fn handle_command(&mut self, command: BackendCmd) -> Result<()> {
        match command {
            BackendCmd::PlacePromise => {
                self.logical.place_promise();
                self.cancel_conversion();
                self.pending_observation = None;
                let timestamp = self.fresh_server_timestamp()?;
                self.connection
                    .set_selection_owner(self.window, self.atoms.clipboard, timestamp)
                    .context("own X11 clipboard selection")?
                    .check()
                    .context("own X11 clipboard selection")?;
                let owner = self
                    .connection
                    .get_selection_owner(self.atoms.clipboard)
                    .context("verify X11 clipboard ownership")?
                    .reply()
                    .context("verify X11 clipboard ownership")?
                    .owner;
                if owner != self.window {
                    self.ownership_timestamp = None;
                    self.logical.clear();
                    self.pending_observation = (owner != NONE).then_some(OwnerStamp {
                        owner,
                        timestamp,
                        selection_timestamp: 0,
                    });
                    self.start_next_conversion()?;
                } else {
                    self.ownership_timestamp = Some(timestamp);
                }
            }
            BackendCmd::ClearPromise => {
                self.logical.clear();
                let timestamp = self.fresh_server_timestamp()?;
                let grab = GrabServer::grab(&self.connection)
                    .context("lock X11 server while clearing clipboard")?;
                let owner = self
                    .connection
                    .get_selection_owner(self.atoms.clipboard)
                    .context("query X11 clipboard owner")?
                    .reply()
                    .context("query X11 clipboard owner")?
                    .owner;
                let cleared = owner == self.window;
                if cleared {
                    self.connection
                        .set_selection_owner(NONE, self.atoms.clipboard, timestamp)
                        .context("clear X11 clipboard selection")?
                        .check()
                        .context("clear X11 clipboard selection")?;
                    let owner = self
                        .connection
                        .get_selection_owner(self.atoms.clipboard)
                        .context("verify cleared X11 clipboard ownership")?
                        .reply()
                        .context("verify cleared X11 clipboard ownership")?
                        .owner;
                    if owner == self.window {
                        anyhow::bail!("X11 clipboard ownership remained after clear");
                    }
                }
                drop(grab);
                if cleared {
                    self.ownership_timestamp = None;
                    self.cancel_conversion();
                }
            }
            BackendCmd::ServePaste(_) => {
                // A reply is meaningful only while handling SelectionRequest.
            }
            BackendCmd::ReadCurrent(reply) => {
                if self.pending_reads.len() >= MAX_PENDING_READS {
                    let _ = reply.send(None);
                    return Ok(());
                }
                self.pending_reads.push_back(reply);
                self.start_next_conversion()?;
            }
        }
        Ok(())
    }

    fn handle_event(
        &mut self,
        event: Event,
        commands: &sync_mpsc::Receiver<BackendCmd>,
        deferred: &mut VecDeque<BackendCmd>,
    ) -> Result<()> {
        match event {
            Event::XfixesSelectionNotify(event) if event.selection == self.atoms.clipboard => {
                let stamp = OwnerStamp {
                    owner: event.owner,
                    timestamp: event.timestamp,
                    selection_timestamp: event.selection_timestamp,
                };
                if !self.owners.accept(stamp) {
                    return Ok(());
                }
                let current_owner = self
                    .connection
                    .get_selection_owner(self.atoms.clipboard)
                    .context("verify XFixes clipboard owner")?
                    .reply()
                    .context("verify XFixes clipboard owner")?
                    .owner;
                if current_owner != event.owner {
                    return Ok(());
                }
                if event.owner == self.window {
                    if event.selection_timestamp != 0
                        && self.ownership_timestamp.is_none_or(|owned_since| {
                            event.selection_timestamp == owned_since
                                || event.selection_timestamp.wrapping_sub(owned_since) < (1 << 31)
                        })
                    {
                        self.ownership_timestamp = Some(event.selection_timestamp);
                    }
                    return Ok(());
                }
                self.ownership_timestamp = None;
                self.logical.clear();
                self.cancel_conversion();
                self.pending_observation = (event.owner != NONE).then_some(stamp);
                self.start_next_conversion()?;
            }
            Event::SelectionRequest(event) => {
                self.handle_selection_request(event, commands, deferred)?;
            }
            Event::SelectionNotify(event) => self.handle_selection_notify(event)?,
            Event::PropertyNotify(event) if event.state == Property::DELETE => {
                self.handle_outgoing_delete(event.window, event.atom)?;
            }
            Event::PropertyNotify(event)
                if event.window == self.window
                    && self
                        .pending
                        .as_ref()
                        .is_some_and(|pending| pending.identity.property == event.atom)
                    && event.state == Property::NEW_VALUE =>
            {
                self.handle_incremental_chunk(event)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn handle_selection_request(
        &mut self,
        request: SelectionRequestEvent,
        commands: &sync_mpsc::Receiver<BackendCmd>,
        deferred: &mut VecDeque<BackendCmd>,
    ) -> Result<()> {
        let mut reply_property = NONE;
        let internal_conversion = is_internal_conversion(
            request.requestor,
            request.property,
            request.target,
            self.window,
            &self.atoms.transfer_properties,
            self.atoms.utf8,
        );
        let request_time_valid =
            selection_request_time_is_valid(request.time, self.ownership_timestamp);
        if !internal_conversion
            && request_time_valid
            && request.owner == self.window
            && request.selection == self.atoms.clipboard
        {
            let property = if request.property == NONE {
                request.target
            } else {
                request.property
            };
            match classify_target(request.target, self.atoms.targets, self.atoms.utf8) {
                RequestKind::Targets => {
                    if check_request(
                        self.connection.change_property32(
                            PropMode::REPLACE,
                            request.requestor,
                            property,
                            AtomEnum::ATOM,
                            &[self.atoms.targets, self.atoms.utf8],
                        ),
                        "write X11 TARGETS response",
                    )? {
                        reply_property = property;
                    }
                }
                RequestKind::Utf8 => {
                    if let Some(content) = self.content_for_paste(commands, deferred) {
                        if self.serve_content(request.requestor, property, content)? {
                            reply_property = property;
                        }
                    }
                }
                RequestKind::Unsupported => {}
            }
        }

        if !self.send_selection_notify(&request, reply_property)? {
            self.finish_outgoing_transfer((request.requestor, reply_property))?;
        }
        if internal_conversion
            && self.pending.as_ref().is_some_and(|pending| {
                pending
                    .identity
                    .matches_request(request.time, request.property)
            })
        {
            self.complete_conversion(None)?;
        }
        self.connection.flush().context("serve X11 clipboard")?;
        Ok(())
    }

    fn send_selection_notify(
        &self,
        request: &SelectionRequestEvent,
        property: Atom,
    ) -> Result<bool> {
        let notify = SelectionNotifyEvent {
            response_type: SELECTION_NOTIFY_EVENT,
            sequence: 0,
            time: request.time,
            requestor: request.requestor,
            selection: request.selection,
            target: request.target,
            property,
        };
        check_request(
            self.connection
                .send_event(false, request.requestor, EventMask::NO_EVENT, notify),
            "send X11 SelectionNotify",
        )
    }

    fn content_for_paste(
        &mut self,
        commands: &sync_mpsc::Receiver<BackendCmd>,
        deferred: &mut VecDeque<BackendCmd>,
    ) -> Option<Arc<[u8]>> {
        if let Some(content) = self.logical.materialized() {
            return Some(content);
        }
        if !self.logical.needs_materialization() {
            return None;
        }

        let deadline = Instant::now() + PASTE_WAIT;
        if !try_emit_paste_requested(&self.events) {
            return None;
        }
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return None;
            }
            match commands.recv_timeout(remaining) {
                Ok(BackendCmd::ServePaste(content)) => {
                    return self.logical.materialize(content).ok();
                }
                Ok(command) => {
                    deferred.push_back(command);
                    if deferred.len() > MAX_DEFERRED_COMMANDS {
                        *self.needs_rescan = true;
                        self.force_reconnect = true;
                        return None;
                    }
                }
                Err(sync_mpsc::RecvTimeoutError::Timeout) => return None,
                Err(sync_mpsc::RecvTimeoutError::Disconnected) => {
                    self.commands_closed = true;
                    return None;
                }
            }
        }
    }

    fn serve_content(
        &mut self,
        requestor: Window,
        property: Atom,
        content: Arc<[u8]>,
    ) -> Result<bool> {
        match choose_outbound_mode(content.len(), self.max_request_bytes) {
            OutboundMode::Direct => check_request(
                self.connection.change_property8(
                    PropMode::REPLACE,
                    requestor,
                    property,
                    self.atoms.utf8,
                    &content,
                ),
                "write X11 clipboard response",
            ),
            OutboundMode::Incremental { chunk_bytes } => {
                if self.outgoing.len() >= MAX_OUTGOING_TRANSFERS
                    || self.outgoing.contains_key(&(requestor, property))
                {
                    return Ok(false);
                }
                if !check_request(
                    self.connection.change_window_attributes(
                        requestor,
                        &ChangeWindowAttributesAux::new().event_mask(EventMask::PROPERTY_CHANGE),
                    ),
                    "watch X11 INCR requestor",
                )? {
                    return Ok(false);
                }
                if !check_request(
                    self.connection.change_property32(
                        PropMode::REPLACE,
                        requestor,
                        property,
                        self.atoms.incr,
                        &[content.len() as u32],
                    ),
                    "start X11 INCR response",
                )? {
                    self.deselect_requestor_if_unused(requestor)?;
                    return Ok(false);
                }
                self.outgoing.insert(
                    (requestor, property),
                    OutgoingTransfer::new(content, chunk_bytes, Instant::now()),
                );
                Ok(true)
            }
            OutboundMode::Refuse => Ok(false),
        }
    }

    fn handle_outgoing_delete(&mut self, requestor: Window, property: Atom) -> Result<()> {
        let key = (requestor, property);
        let Some(transfer) = self.outgoing.get_mut(&key) else {
            return Ok(());
        };
        transfer.deadline.refresh(Instant::now());
        let content = transfer.content.clone();
        let step = transfer.next_step();

        let keep = match step {
            OutgoingStep::Data(range) => check_request(
                self.connection.change_property8(
                    PropMode::REPLACE,
                    requestor,
                    property,
                    self.atoms.utf8,
                    &content[range],
                ),
                "write X11 INCR chunk",
            )?,
            OutgoingStep::End => {
                let _ = check_request(
                    self.connection.change_property8(
                        PropMode::REPLACE,
                        requestor,
                        property,
                        self.atoms.utf8,
                        &[],
                    ),
                    "finish X11 INCR response",
                )?;
                false
            }
            OutgoingStep::Done => false,
        };
        if !keep {
            self.finish_outgoing_transfer(key)?;
        }
        Ok(())
    }

    fn finish_outgoing_transfer(&mut self, key: (Window, Atom)) -> Result<()> {
        let requestor = key.0;
        if self.outgoing.remove(&key).is_none()
            || !should_deselect_requestor(&self.outgoing, requestor)
        {
            return Ok(());
        }
        self.deselect_requestor_if_unused(requestor)
    }

    fn deselect_requestor_if_unused(&self, requestor: Window) -> Result<()> {
        if !should_deselect_requestor(&self.outgoing, requestor) {
            return Ok(());
        }
        let _ = check_request(
            self.connection.change_window_attributes(
                requestor,
                &ChangeWindowAttributesAux::new().event_mask(EventMask::NO_EVENT),
            ),
            "stop watching X11 INCR requestor",
        )?;
        Ok(())
    }

    fn handle_selection_notify(&mut self, event: SelectionNotifyEvent) -> Result<()> {
        let Some(pending) = self.pending.as_ref() else {
            return Ok(());
        };
        let identity = pending.identity;
        if !matches!(pending.stage, ConversionStage::SelectionNotify)
            || event.requestor != self.window
            || event.selection != self.atoms.clipboard
            || event.target != self.atoms.utf8
        {
            return Ok(());
        }
        let owner = self
            .connection
            .get_selection_owner(self.atoms.clipboard)
            .context("verify X11 conversion owner")?
            .reply()
            .context("verify X11 conversion owner")?
            .owner;
        let property = if event.property == NONE {
            identity.property
        } else {
            event.property
        };
        if owner != identity.owner {
            return self.complete_conversion(None);
        }
        if !identity.matches(owner, event.time, property) {
            return Ok(());
        }
        if event.property == NONE {
            return self.complete_conversion(None);
        }

        let reply = self.read_transfer_property(identity.property)?;
        if reply.type_ == self.atoms.incr {
            let advertised = reply
                .value32()
                .and_then(|mut values| values.next())
                .unwrap_or(u32::MAX);
            match IncrementalTransfer::new(advertised) {
                Ok(transfer) => {
                    if let Some(pending) = self.pending.as_mut() {
                        pending.stage = ConversionStage::Incremental(transfer);
                        pending.deadline.refresh(Instant::now());
                    }
                }
                Err(_) => self.complete_conversion(None)?,
            }
        } else if reply.type_ == self.atoms.utf8 {
            let content = validate_direct_chunk(reply.into()).ok();
            self.complete_conversion(content)?;
        } else {
            self.complete_conversion(None)?;
        }
        Ok(())
    }

    fn handle_incremental_chunk(
        &mut self,
        event: x11rb::protocol::xproto::PropertyNotifyEvent,
    ) -> Result<()> {
        if !matches!(
            self.pending.as_ref().map(|pending| &pending.stage),
            Some(ConversionStage::Incremental(_))
        ) {
            return Ok(());
        }

        let expected_owner = self
            .pending
            .as_ref()
            .map(|pending| pending.identity.owner)
            .unwrap_or(NONE);
        let owner = self
            .connection
            .get_selection_owner(self.atoms.clipboard)
            .context("verify X11 INCR owner")?
            .reply()
            .context("verify X11 INCR owner")?
            .owner;
        if owner != expected_owner {
            return self.complete_conversion(None);
        }
        let Some(identity) = self.pending.as_ref().map(|pending| pending.identity) else {
            return Ok(());
        };
        if !identity.accepts_property_event(owner, event.time, event.atom) {
            return Ok(());
        }

        let reply = self.read_transfer_property(identity.property)?;
        if reply.type_ != self.atoms.utf8 {
            return self.complete_conversion(None);
        }
        if let Some(pending) = self.pending.as_mut() {
            pending.deadline.refresh(Instant::now());
        }
        let chunk = PropertyChunk::from(reply);
        let outcome = match self.pending.as_mut() {
            Some(PendingConversion {
                stage: ConversionStage::Incremental(transfer),
                ..
            }) => transfer.push(chunk),
            _ => return Ok(()),
        };
        match outcome {
            Ok(Some(content)) => self.complete_conversion(Some(content)),
            Ok(None) => Ok(()),
            Err(_) => self.complete_conversion(None),
        }
    }

    fn read_transfer_property(&self, property: Atom) -> Result<GetPropertyReply> {
        let reply = self
            .connection
            .get_property(
                true,
                self.window,
                property,
                AtomEnum::ANY,
                0,
                PROPERTY_LONG_LENGTH,
            )
            .context("read X11 clipboard property")?
            .reply()
            .context("read X11 clipboard property")?;
        self.connection
            .flush()
            .context("acknowledge X11 clipboard property")?;
        Ok(reply)
    }

    fn start_next_conversion(&mut self) -> Result<()> {
        if self.rotation_requested {
            return Ok(());
        }
        while self.pending.is_none() {
            if let Some(stamp) = self.pending_observation {
                if stamp.owner != NONE && stamp.owner != self.window {
                    let property = match self.transfer_properties.acquire() {
                        Ok(property) => property,
                        Err(TransferPropertyPoolExhausted) => {
                            self.rotation_requested = true;
                            break;
                        }
                    };
                    self.pending_observation.take();
                    self.begin_conversion(ConversionPurpose::Observe, stamp.owner, property)?;
                } else {
                    self.pending_observation.take();
                }
                continue;
            }

            if self.pending_reads.is_empty() {
                break;
            }
            let owner = self
                .connection
                .get_selection_owner(self.atoms.clipboard)
                .context("query X11 clipboard owner")?
                .reply()
                .context("query X11 clipboard owner")?
                .owner;
            if owner == NONE {
                if let Some(reply) = self.pending_reads.pop_front() {
                    let _ = reply.send(None);
                }
                continue;
            }
            if owner == self.window {
                if let Some(reply) = self.pending_reads.pop_front() {
                    let _ = reply.send(self.logical.read_owned());
                }
                continue;
            }
            let property = match self.transfer_properties.acquire() {
                Ok(property) => property,
                Err(TransferPropertyPoolExhausted) => {
                    self.rotation_requested = true;
                    break;
                }
            };
            if let Some(reply) = self.pending_reads.pop_front() {
                self.begin_conversion(ConversionPurpose::Read(reply), owner, property)?;
            }
        }
        Ok(())
    }

    fn begin_conversion(
        &mut self,
        purpose: ConversionPurpose,
        owner: Window,
        property: Atom,
    ) -> Result<()> {
        let time = self.fresh_server_timestamp()?;
        self.connection
            .delete_property(self.window, property)
            .context("clear X11 clipboard transfer property")?;
        self.connection
            .convert_selection(
                self.window,
                self.atoms.clipboard,
                self.atoms.utf8,
                property,
                time,
            )
            .context("request X11 clipboard conversion")?;
        self.connection
            .flush()
            .context("request X11 clipboard conversion")?;
        self.pending = Some(PendingConversion {
            purpose,
            stage: ConversionStage::SelectionNotify,
            identity: ConversionIdentity {
                owner,
                request_time: time,
                property,
            },
            deadline: InactivityDeadline::new(Instant::now()),
        });
        Ok(())
    }

    fn fresh_server_timestamp(&mut self) -> Result<u32> {
        acquire_server_timestamp(
            &self.connection,
            self.window,
            self.atoms.time,
            &mut self.deferred_events,
            &mut self.server_timestamps,
        )
    }

    fn complete_conversion(&mut self, content: Option<Vec<u8>>) -> Result<()> {
        let Some(pending) = self.pending.take() else {
            return Ok(());
        };
        self.transfer_properties.finish(pending.identity.property);
        if self.transfer_properties.is_exhausted() {
            self.rotation_requested = true;
        }
        match pending.purpose {
            ConversionPurpose::Observe => {
                if let Some(content) = content {
                    deliver_or_coalesce_changed(&self.events, self.pending_changed, content);
                }
            }
            ConversionPurpose::Read(reply) => {
                let _ = reply.send(content);
            }
        }
        self.start_next_conversion()
    }

    fn cancel_conversion(&mut self) {
        if let Some(pending) = self.pending.take() {
            self.transfer_properties.finish(pending.identity.property);
            if self.transfer_properties.is_exhausted() {
                self.rotation_requested = true;
            }
            if let ConversionPurpose::Read(reply) = pending.purpose {
                let _ = reply.send(None);
            }
        }
    }
}

fn acquire_server_timestamp(
    connection: &RustConnection,
    window: Window,
    time_atom: Atom,
    deferred_events: &mut VecDeque<Event>,
    timestamps: &mut ServerTimestampTracker,
) -> Result<u32> {
    loop {
        connection
            .change_property8(
                PropMode::REPLACE,
                window,
                time_atom,
                AtomEnum::INTEGER,
                &[0],
            )
            .context("request X11 server timestamp")?
            .check()
            .context("request X11 server timestamp")?;
        connection.flush().context("request X11 server timestamp")?;

        loop {
            let event = connection
                .wait_for_event()
                .context("wait for X11 server timestamp")?;
            if let Event::PropertyNotify(property_event) = &event {
                if property_event.window == window
                    && property_event.atom == time_atom
                    && property_event.state == Property::NEW_VALUE
                {
                    if timestamps.accept(property_event.time) {
                        return Ok(property_event.time);
                    }
                    thread::sleep(Duration::from_millis(1));
                    break;
                }
            }
            if deferred_events.len() >= MAX_DEFERRED_EVENTS {
                anyhow::bail!("too many X11 events while acquiring server timestamp");
            }
            deferred_events.push_back(event);
        }
    }
}

impl Drop for X11Session<'_> {
    fn drop(&mut self) {
        self.cancel_conversion();
        while let Some(reply) = self.pending_reads.pop_front() {
            let _ = reply.send(None);
        }
    }
}

fn check_request(
    cookie: std::result::Result<VoidCookie<'_, RustConnection>, ConnectionError>,
    operation: &'static str,
) -> Result<bool> {
    let cookie = cookie.with_context(|| operation)?;
    match cookie.check() {
        Ok(()) => Ok(true),
        Err(ReplyError::X11Error(_)) => Ok(false),
        Err(ReplyError::ConnectionError(error)) => Err(error).with_context(|| operation),
    }
}

fn intern_atom(connection: &RustConnection, name: &[u8]) -> Result<Atom> {
    Ok(connection
        .intern_atom(false, name)
        .with_context(|| format!("intern X11 atom {}", String::from_utf8_lossy(name)))?
        .reply()
        .with_context(|| format!("intern X11 atom {}", String::from_utf8_lossy(name)))?
        .atom)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{BackendCmd, BackendEvent, ClipboardBackend};
    use std::process::{Command, Stdio};
    use tokio::sync::Mutex;
    use tokio::time::{timeout, Duration};

    // Async-aware so the serialization guard can be held across the `.await`
    // points in these end-to-end tests without tripping `await_holding_lock`.
    static X11_TEST_LOCK: Mutex<()> = Mutex::const_new(());

    fn xclip_write(content: &[u8]) {
        let mut child = Command::new("xclip")
            .args(["-selection", "clipboard", "-i"])
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        use std::io::Write;
        child.stdin.take().unwrap().write_all(content).unwrap();
        assert!(child.wait().unwrap().success());
    }

    fn xclip_read() -> Vec<u8> {
        Command::new("xclip")
            .args(["-selection", "clipboard", "-o"])
            .output()
            .unwrap()
            .stdout
    }

    #[tokio::test]
    #[ignore]
    async fn x11_backend_serves_lazy_paste_and_observes_clipboard() {
        let _guard = X11_TEST_LOCK.lock().await;
        let backend = X11Backend::new().unwrap();
        let (cmds, mut events) = backend.start();

        cmds.send(BackendCmd::PlacePromise).await.unwrap();
        let (ready, current) = tokio::sync::oneshot::channel();
        cmds.send(BackendCmd::ReadCurrent(ready)).await.unwrap();
        assert_eq!(
            timeout(Duration::from_secs(3), current)
                .await
                .unwrap()
                .unwrap(),
            None
        );
        let mut paste = Command::new("xclip")
            .args(["-selection", "clipboard", "-o"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();

        // The command-backed stub fails here: it never owns the selection, so
        // xclip exits (or reads an older owner) without requesting lazy data.
        assert!(matches!(
            timeout(Duration::from_secs(3), events.recv())
                .await
                .unwrap(),
            Some(BackendEvent::PasteRequested)
        ));
        assert!(paste.try_wait().unwrap().is_none());

        cmds.send(BackendCmd::ServePaste(b"from-test".to_vec()))
            .await
            .unwrap();
        let output = tokio::task::spawn_blocking(move || paste.wait_with_output().unwrap())
            .await
            .unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, b"from-test");

        // Once materialized, the promise is served locally without another
        // daemon round trip, and ReadCurrent has no SelectionRequest side effect.
        let second = tokio::task::spawn_blocking(xclip_read);
        assert_eq!(
            timeout(Duration::from_secs(3), second)
                .await
                .unwrap()
                .unwrap(),
            b"from-test"
        );
        assert!(timeout(Duration::from_millis(100), events.recv())
            .await
            .is_err());

        let (reply, current) = tokio::sync::oneshot::channel();
        cmds.send(BackendCmd::ReadCurrent(reply)).await.unwrap();
        assert_eq!(
            timeout(Duration::from_millis(100), current)
                .await
                .unwrap()
                .unwrap(),
            Some(b"from-test".to_vec())
        );
        assert!(events.try_recv().is_err());

        xclip_write(b"from-xclip");
        let event = timeout(Duration::from_secs(3), events.recv())
            .await
            .unwrap()
            .unwrap();
        match event {
            BackendEvent::Changed { content } => assert_eq!(content, b"from-xclip"),
            _ => panic!("unexpected backend event"),
        }

        let (reply, current) = tokio::sync::oneshot::channel();
        cmds.send(BackendCmd::ReadCurrent(reply)).await.unwrap();
        assert_eq!(
            timeout(Duration::from_secs(3), current)
                .await
                .unwrap()
                .unwrap(),
            Some(b"from-xclip".to_vec())
        );

        cmds.send(BackendCmd::ClearPromise).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(xclip_read(), b"from-xclip");
    }

    #[tokio::test]
    #[ignore]
    async fn x11_backend_serves_maximum_size_lazy_content() {
        let _guard = X11_TEST_LOCK.lock().await;
        let backend = X11Backend::new().unwrap();
        let (cmds, mut events) = backend.start();
        cmds.send(BackendCmd::PlacePromise).await.unwrap();
        let (ready, current) = tokio::sync::oneshot::channel();
        cmds.send(BackendCmd::ReadCurrent(ready)).await.unwrap();
        assert_eq!(
            timeout(Duration::from_secs(3), current)
                .await
                .unwrap()
                .unwrap(),
            None
        );

        let paste = Command::new("xclip")
            .args(["-selection", "clipboard", "-o"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        assert!(matches!(
            timeout(Duration::from_secs(3), events.recv())
                .await
                .unwrap(),
            Some(BackendEvent::PasteRequested)
        ));

        let content = vec![b'x'; MAX_CLIPBOARD_BYTES];
        cmds.send(BackendCmd::ServePaste(content.clone()))
            .await
            .unwrap();
        let output = timeout(
            Duration::from_secs(10),
            tokio::task::spawn_blocking(move || paste.wait_with_output().unwrap()),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, content);
    }

    #[test]
    fn selection_targets_are_classified_without_fetching_content() {
        assert_eq!(classify_target(7, 7, 11), RequestKind::Targets);
        assert_eq!(classify_target(11, 7, 11), RequestKind::Utf8);
        assert_eq!(classify_target(99, 7, 11), RequestKind::Unsupported);
        assert!(is_internal_conversion(5, 7, 11, 5, &[7, 8], 11));
        assert!(!is_internal_conversion(6, 7, 11, 5, &[7, 8], 11));
    }

    #[test]
    fn direct_transfer_enforces_the_clipboard_bound() {
        assert_eq!(
            validate_direct_chunk(PropertyChunk {
                format: 8,
                bytes_after: 0,
                value: vec![0; MAX_CLIPBOARD_BYTES],
            })
            .unwrap()
            .len(),
            MAX_CLIPBOARD_BYTES
        );
        assert_eq!(
            validate_direct_chunk(PropertyChunk {
                format: 8,
                bytes_after: 0,
                value: vec![0; MAX_CLIPBOARD_BYTES + 1],
            }),
            Err(TransferError::TooLarge)
        );
        assert_eq!(
            validate_direct_chunk(PropertyChunk {
                format: 8,
                bytes_after: 1,
                value: Vec::new(),
            }),
            Err(TransferError::TooLarge)
        );
    }

    #[test]
    fn incremental_transfer_rejects_oversize_and_finishes_on_empty_chunk() {
        assert_eq!(
            IncrementalTransfer::new((MAX_CLIPBOARD_BYTES + 1) as u32),
            Err(TransferError::TooLarge)
        );

        let mut transfer = IncrementalTransfer::new(MAX_CLIPBOARD_BYTES as u32).unwrap();
        assert_eq!(
            transfer
                .push(PropertyChunk {
                    format: 8,
                    bytes_after: 0,
                    value: b"first".to_vec(),
                })
                .unwrap(),
            None
        );
        assert_eq!(
            transfer
                .push(PropertyChunk {
                    format: 8,
                    bytes_after: 0,
                    value: Vec::new(),
                })
                .unwrap(),
            Some(b"first".to_vec())
        );

        let mut transfer = IncrementalTransfer::new(MAX_CLIPBOARD_BYTES as u32).unwrap();
        transfer
            .push(PropertyChunk {
                format: 8,
                bytes_after: 0,
                value: vec![0; MAX_CLIPBOARD_BYTES],
            })
            .unwrap();
        assert_eq!(
            transfer.push(PropertyChunk {
                format: 8,
                bytes_after: 0,
                value: vec![0],
            }),
            Err(TransferError::TooLarge)
        );
    }

    #[test]
    fn logical_clipboard_persists_promise_and_materialized_content_for_replay() {
        let mut clipboard = LogicalClipboard::default();
        assert!(!clipboard.should_replay_ownership());

        clipboard.place_promise();
        assert!(clipboard.should_replay_ownership());
        assert!(clipboard.needs_materialization());
        assert_eq!(clipboard.read_owned(), None);

        clipboard.materialize(b"cached".to_vec()).unwrap();
        assert!(clipboard.should_replay_ownership());
        assert!(!clipboard.needs_materialization());
        assert_eq!(clipboard.read_owned(), Some(b"cached".to_vec()));

        clipboard.clear();
        assert!(!clipboard.should_replay_ownership());
        assert_eq!(clipboard.read_owned(), None);
    }

    #[test]
    fn stale_owner_and_conversion_notifications_are_rejected() {
        let mut owners = OwnerTracker::default();
        assert!(owners.accept(OwnerStamp {
            owner: 10,
            timestamp: 100,
            selection_timestamp: 90,
        }));
        assert!(!owners.accept(OwnerStamp {
            owner: 11,
            timestamp: 99,
            selection_timestamp: 95,
        }));
        assert_eq!(owners.current.unwrap().owner, 10);

        let identity = ConversionIdentity {
            owner: 10,
            request_time: 100,
            property: 77,
        };
        assert!(identity.matches(10, 100, 77));
        assert!(!identity.matches(11, 100, 77));
        assert!(!identity.matches(10, 99, 77));
        assert!(!identity.matches(10, 100, 78));
        assert!(identity.accepts_property_event(10, 101, 77));
        assert!(!identity.accepts_property_event(10, 99, 77));
        assert!(!identity.accepts_property_event(11, 101, 77));
        assert!(!identity.accepts_property_event(10, 101, 78));
    }

    #[test]
    fn outbound_transfer_uses_incr_above_the_x_request_limit() {
        let max_request = 128;
        let direct_limit = max_change_property_payload(max_request);
        assert_eq!(
            choose_outbound_mode(direct_limit, max_request),
            OutboundMode::Direct
        );
        assert_eq!(
            choose_outbound_mode(direct_limit + 1, max_request),
            OutboundMode::Incremental {
                chunk_bytes: direct_limit
            }
        );
        assert_eq!(
            choose_outbound_mode(MAX_CLIPBOARD_BYTES + 1, max_request),
            OutboundMode::Refuse
        );

        let mut transfer = OutgoingTransfer::new(b"abcde".to_vec().into(), 2, Instant::now());
        assert_eq!(transfer.next_step(), OutgoingStep::Data(0..2));
        assert_eq!(transfer.next_step(), OutgoingStep::Data(2..4));
        assert_eq!(transfer.next_step(), OutgoingStep::Data(4..5));
        assert_eq!(transfer.next_step(), OutgoingStep::End);
        assert_eq!(transfer.next_step(), OutgoingStep::Done);
    }

    #[test]
    fn incoming_incr_deadline_refreshes_after_each_chunk() {
        let start = Instant::now();
        let mut deadline = InactivityDeadline::new(start);
        let original_deadline = start + CONVERSION_WAIT;
        assert!(deadline.expired(original_deadline));

        let activity = start + Duration::from_millis(250);
        deadline.refresh(activity);
        assert!(!deadline.expired(original_deadline));
        assert!(deadline.expired(activity + CONVERSION_WAIT));
    }

    #[tokio::test]
    async fn full_event_channel_refuses_paste_notification_without_blocking() {
        let (events, _receiver) = mpsc::channel(1);
        events
            .try_send(BackendEvent::Degraded("fill".to_owned()))
            .unwrap();
        let started = Instant::now();
        assert!(!try_emit_paste_requested(&events));
        assert!(started.elapsed() < PASTE_WAIT);
    }

    #[test]
    fn disconnected_commands_preserve_ownership_intent_and_fail_reads() {
        let mut clipboard = LogicalClipboard::default();
        handle_disconnected_command(BackendCmd::PlacePromise, &mut clipboard);
        assert!(clipboard.should_replay_ownership());

        let (reply, mut current) = tokio::sync::oneshot::channel();
        handle_disconnected_command(BackendCmd::ReadCurrent(reply), &mut clipboard);
        assert_eq!(current.try_recv().unwrap(), None);

        handle_disconnected_command(BackendCmd::ClearPromise, &mut clipboard);
        assert!(!clipboard.should_replay_ownership());
    }

    #[test]
    fn server_timestamps_must_be_unique_even_with_same_millisecond_notifications() {
        let mut timestamps = ServerTimestampTracker::default();
        assert!(timestamps.accept(100));
        assert!(!timestamps.accept(100));
        assert!(timestamps.accept(101));
        assert!(!timestamps.accept(100));

        let mut wrapping = ServerTimestampTracker::default();
        assert!(wrapping.accept(u32::MAX));
        assert!(wrapping.accept(1));
    }

    #[test]
    fn reconnect_reclaims_only_an_unowned_clipboard() {
        let mut promised = LogicalClipboard::Promised;
        assert_eq!(replay_decision(&promised, NONE), ReplayDecision::Reclaim);
        assert_eq!(
            replay_decision(&promised, 42),
            ReplayDecision::ClearAndObserve { owner: 42 }
        );
        promised.clear();
        assert_eq!(replay_decision(&promised, 42), ReplayDecision::LeaveAlone);
    }

    #[tokio::test]
    async fn changed_delivery_coalesces_latest_content_and_retries() {
        let (events, mut receiver) = mpsc::channel(1);
        events
            .try_send(BackendEvent::Degraded("fill".to_owned()))
            .unwrap();
        let mut pending = None;

        deliver_or_coalesce_changed(&events, &mut pending, b"older".to_vec());
        deliver_or_coalesce_changed(&events, &mut pending, b"latest".to_vec());
        assert_eq!(pending.as_deref(), Some(b"latest".as_slice()));

        assert!(matches!(
            receiver.recv().await,
            Some(BackendEvent::Degraded(_))
        ));
        retry_coalesced_changed(&events, &mut pending);
        assert!(pending.is_none());
        match receiver.recv().await.unwrap() {
            BackendEvent::Changed { content } => assert_eq!(content, b"latest"),
            _ => panic!("expected coalesced Changed"),
        }
    }

    #[test]
    fn requestor_event_mask_is_kept_until_its_last_incr_transfer_finishes() {
        let now = Instant::now();
        let mut outgoing = HashMap::new();
        outgoing.insert((7, 10), OutgoingTransfer::new(b"a".to_vec().into(), 1, now));
        outgoing.insert((7, 11), OutgoingTransfer::new(b"b".to_vec().into(), 1, now));
        let mut logical = LogicalClipboard::Materialized(b"old".to_vec().into());
        logical.place_promise();
        logical.clear();
        assert_eq!(outgoing.len(), 2);
        assert_eq!(&*outgoing.get(&(7, 10)).unwrap().content, b"a");

        outgoing.remove(&(7, 10));
        assert!(!should_deselect_requestor(&outgoing, 7));
        outgoing.remove(&(7, 11));
        assert!(should_deselect_requestor(&outgoing, 7));
    }

    #[test]
    fn transfer_properties_are_single_use_and_exhaustion_rotates_session() {
        let mut pool = TransferPropertyPool::new(vec![10, 11]);
        let first = pool.acquire().unwrap();
        pool.finish(first);
        let second = pool.acquire().unwrap();
        pool.finish(second);
        assert_ne!(first, second);
        assert_eq!(pool.acquire(), Err(TransferPropertyPoolExhausted));
        assert!(pool.is_exhausted());
    }

    #[test]
    fn late_old_incr_chunk_cannot_enter_next_conversion() {
        let old = ConversionIdentity {
            owner: 7,
            request_time: 100,
            property: 10,
        };
        let next = ConversionIdentity {
            owner: 7,
            request_time: 101,
            property: 11,
        };
        assert!(old.accepts_property_event(7, 102, 10));
        assert!(!next.accepts_property_event(7, 102, 10));
        assert!(next.accepts_property_event(7, 102, 11));
        assert!(!next.matches_request(100, 10));
        assert!(next.matches_request(101, 11));
    }

    #[test]
    fn degraded_reconnect_rescans_external_owner_even_without_promise() {
        let logical = LogicalClipboard::Empty;
        assert_eq!(
            recovery_decision(true, &logical, 42, 7),
            RecoveryDecision::Observe { owner: 42 }
        );
        assert_eq!(
            recovery_decision(true, &logical, NONE, 7),
            RecoveryDecision::Resolved
        );
        assert_eq!(
            recovery_decision(false, &logical, 42, 7),
            RecoveryDecision::LeaveAlone
        );
    }

    #[test]
    fn selection_request_time_must_not_predate_ownership() {
        assert!(selection_request_time_is_valid(0, Some(100)));
        assert!(selection_request_time_is_valid(100, Some(100)));
        assert!(selection_request_time_is_valid(101, Some(100)));
        assert!(!selection_request_time_is_valid(99, Some(100)));
        assert!(selection_request_time_is_valid(1, Some(u32::MAX)));
        assert!(!selection_request_time_is_valid(u32::MAX, Some(1)));
        assert!(selection_request_time_is_valid(99, None));
    }

    #[test]
    fn planned_rotation_waits_for_outbound_incr_and_reconnects_immediately() {
        assert_eq!(
            rotation_action(true, 1),
            RotationAction::KeepServicingOutbound
        );
        assert_eq!(rotation_action(true, 0), RotationAction::RotateNow);
        assert_eq!(rotation_action(false, 0), RotationAction::KeepRunning);
        assert_eq!(reconnect_delay(true), Duration::ZERO);
        assert_eq!(reconnect_delay(false), RECONNECT_WAIT);
    }
}
