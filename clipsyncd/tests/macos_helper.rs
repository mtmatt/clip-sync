#![cfg(target_os = "macos")]

use serde::{Deserialize, Serialize};
use std::io::{self, Read, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::{mpsc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const HELPER_ARG: &str = "--macos-pasteboard-helper";
const MAX_HELPER_FRAME: u32 = 16 * 1024 * 1024;
static PASTEBOARD_TEST_LOCK: Mutex<()> = Mutex::new(());

#[derive(Debug, Serialize)]
enum HelperCommand {
    PlacePromise,
    ClearPromise,
    ServePaste(Vec<u8>),
    ReadCurrent(u64),
    Shutdown,
}

#[derive(Debug, Deserialize)]
enum HelperEvent {
    Changed(Vec<u8>),
    PasteRequested,
    Degraded(String),
    Current(u64, Option<Vec<u8>>),
}

struct HelperProcess {
    child: Child,
    stdin: Option<ChildStdin>,
    events: mpsc::Receiver<io::Result<HelperEvent>>,
    reader: Option<thread::JoinHandle<()>>,
}

impl HelperProcess {
    fn spawn() -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_clipsyncd"))
            .arg(HELPER_ARG)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let mut stdout = child.stdout.take().unwrap();
        let (event_tx, events) = mpsc::channel();
        let reader = thread::spawn(move || loop {
            let event = read_frame(&mut stdout);
            let should_stop = event.is_err();
            if event_tx.send(event).is_err() || should_stop {
                break;
            }
        });

        Self {
            child,
            stdin: Some(stdin),
            events,
            reader: Some(reader),
        }
    }

    fn send(&mut self, command: &HelperCommand) {
        write_frame(self.stdin.as_mut().unwrap(), command).unwrap();
    }

    fn next_event(&self, timeout: Duration) -> HelperEvent {
        self.events
            .recv_timeout(timeout)
            .expect("timed out waiting for helper event")
            .expect("helper stdout closed before event")
    }
}

impl Drop for HelperProcess {
    fn drop(&mut self) {
        if let Some(stdin) = self.stdin.as_mut() {
            let _ = write_frame(stdin, &HelperCommand::Shutdown);
        }
        self.stdin.take();

        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            match self.child.try_wait() {
                Ok(Some(_)) => break,
                Ok(None) => thread::sleep(Duration::from_millis(10)),
                Err(_) => break,
            }
        }
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

fn write_frame<W: Write, T: Serialize>(writer: &mut W, value: &T) -> io::Result<()> {
    let payload = postcard::to_allocvec(value)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    writer.write_all(&(payload.len() as u32).to_be_bytes())?;
    writer.write_all(&payload)?;
    writer.flush()
}

fn read_frame<R: Read, T: for<'de> Deserialize<'de>>(reader: &mut R) -> io::Result<T> {
    let mut length = [0_u8; 4];
    reader.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length);
    if length > MAX_HELPER_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "helper frame exceeds test limit",
        ));
    }
    let mut payload = vec![0_u8; length as usize];
    reader.read_exact(&mut payload)?;
    postcard::from_bytes(&payload).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

fn pbcopy(content: &[u8]) {
    let mut child = Command::new("pbcopy")
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(content).unwrap();
    assert!(child.wait().unwrap().success());
}

fn wait_for_child(mut child: Child, timeout: Duration) -> std::process::Output {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if child.try_wait().unwrap().is_some() {
            return child.wait_with_output().unwrap();
        }
        thread::sleep(Duration::from_millis(10));
    }
    let _ = child.kill();
    let output = child.wait_with_output().unwrap();
    panic!("child timed out: {output:?}");
}

#[test]
#[ignore]
fn macos_helper_fulfills_promise_and_reports_changes() {
    let _guard = PASTEBOARD_TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    pbcopy(b"before-promise");
    let mut helper = HelperProcess::spawn();
    helper.send(&HelperCommand::ReadCurrent(7));
    match helper.next_event(Duration::from_secs(3)) {
        HelperEvent::Current(7, Some(content)) => assert_eq!(content, b"before-promise"),
        event => panic!("unexpected helper event: {event:?}"),
    }

    helper.send(&HelperCommand::PlacePromise);
    thread::sleep(Duration::from_millis(250));

    let paste = Command::new("pbpaste")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    assert!(matches!(
        helper.next_event(Duration::from_secs(3)),
        HelperEvent::PasteRequested
    ));
    helper.send(&HelperCommand::ServePaste(b"from-test".to_vec()));

    let output = wait_for_child(paste, Duration::from_secs(3));
    assert!(output.status.success());
    assert_eq!(output.stdout, b"from-test");

    pbcopy(b"from-pbcopy");
    match helper.next_event(Duration::from_secs(3)) {
        HelperEvent::Changed(content) => assert_eq!(content, b"from-pbcopy"),
        event => panic!("unexpected helper event: {event:?}"),
    }
}

#[test]
#[ignore]
fn macos_helper_degrades_unexpected_serve_paste() {
    let _guard = PASTEBOARD_TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut helper = HelperProcess::spawn();
    helper.send(&HelperCommand::PlacePromise);
    thread::sleep(Duration::from_millis(250));
    pbcopy(b"local-after-promise");
    helper.send(&HelperCommand::ClearPromise);
    helper.send(&HelperCommand::ServePaste(b"unexpected".to_vec()));

    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        match helper.next_event(deadline.saturating_duration_since(Instant::now())) {
            HelperEvent::Changed(content) => assert_eq!(content, b"local-after-promise"),
            HelperEvent::Degraded(message) => {
                assert!(message.contains("without a pending request"));
                break;
            }
            event => panic!("unexpected helper event: {event:?}"),
        }
    }

    assert_eq!(
        Command::new("pbpaste").output().unwrap().stdout,
        b"local-after-promise"
    );
}

#[test]
#[ignore]
fn macos_helper_degrades_timed_out_paste() {
    let _guard = PASTEBOARD_TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut helper = HelperProcess::spawn();
    helper.send(&HelperCommand::ReadCurrent(10));
    assert!(matches!(
        helper.next_event(Duration::from_secs(3)),
        HelperEvent::Current(10, _)
    ));
    helper.send(&HelperCommand::PlacePromise);
    thread::sleep(Duration::from_millis(250));
    let paste = Command::new("pbpaste")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();

    assert!(matches!(
        helper.next_event(Duration::from_secs(3)),
        HelperEvent::PasteRequested
    ));
    let started = Instant::now();
    match helper.next_event(Duration::from_secs(2)) {
        HelperEvent::Degraded(message) => assert!(message.contains("timed out")),
        event => panic!("unexpected helper event: {event:?}"),
    }
    assert!(
        started.elapsed() < Duration::from_millis(900),
        "paste timeout exceeded 900 ms"
    );

    let output = wait_for_child(paste, Duration::from_secs(3));
    assert!(output.status.success());
    assert!(output.stdout.is_empty());
}

#[test]
#[ignore]
fn macos_helper_two_announcements_do_not_materialize_owned_promise() {
    let _guard = PASTEBOARD_TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    pbcopy(b"original-local-snapshot");
    let mut helper = HelperProcess::spawn();

    helper.send(&HelperCommand::PlacePromise);
    thread::sleep(Duration::from_millis(250));
    helper.send(&HelperCommand::ReadCurrent(8));
    assert!(matches!(
        helper.next_event(Duration::from_secs(1)),
        HelperEvent::Current(8, None)
    ));

    helper.send(&HelperCommand::PlacePromise);
    thread::sleep(Duration::from_millis(250));
    helper.send(&HelperCommand::ReadCurrent(9));
    assert!(matches!(
        helper.next_event(Duration::from_secs(1)),
        HelperEvent::Current(9, None)
    ));
    assert!(matches!(
        helper.events.recv_timeout(Duration::from_millis(300)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
}
