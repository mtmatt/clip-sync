# macOS Pasteboard Helper Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make the macOS backend provide real pull-on-paste through AppKit on a helper process's main thread.

**Architecture:** `clipsyncd` self-spawns with a private helper argument before Tokio initialization. The parent bridges the existing backend channels to a length-prefixed postcard protocol over child stdio; the child owns `NSApplication`, `NSPasteboard`, and the provider callback on its process main thread.

**Tech Stack:** Rust, `objc2`, `objc2-app-kit`, `objc2-foundation`, postcard, Tokio process I/O, standard threads/channels.

## Global Constraints

- Remote clipboard bytes cross the network only after a local paste request.
- Provider fulfillment waits at most 500 ms.
- Pasteboard polling interval is 200 ms.
- Helper frames and clipboard payloads are limited to 16 MiB.
- `ClearPromise` must not restore a snapshot or overwrite a concurrent local copy.
- The helper is the same `clipsyncd` executable, not a separately packaged binary.
- Commit messages use a conventional prefix and contain no `Co-Authored-By` trailer.

---

### Task 1: Private helper protocol and process entry

**Files:**
- Modify: `clipsyncd/src/backend_macos.rs`
- Modify: `clipsyncd/src/main.rs`

**Interfaces:**
- Produces `pub const HELPER_ARG: &str = "--macos-pasteboard-helper"`.
- Produces `pub fn run_helper_stdio() -> anyhow::Result<()>`.
- Private protocol commands cover `PlacePromise`, `ClearPromise`,
  `ServePaste(Vec<u8>)`, `ReadCurrent(u64)`, and `Shutdown`.
- Private protocol events cover `Changed(Vec<u8>)`, `PasteRequested`,
  `Degraded(String)`, and `Current(u64, Option<Vec<u8>>)`. 

- [ ] **Step 1: Add framing tests first**

  Add unit tests that round-trip every command/event through a `u32` big-endian
  length plus postcard payload and reject a declared length over 16 MiB.

- [ ] **Step 2: Run the focused tests and record RED**

  Run `cargo test -p clipsyncd backend_macos::tests::helper_frame`.
  Expected: failure because helper frame types/functions do not exist.

- [ ] **Step 3: Implement the minimal framed protocol**

  Use `serde::{Serialize, Deserialize}` enums and shared synchronous
  `read_frame<R: Read, T: DeserializeOwned>` /
  `write_frame<W: Write, T: Serialize>` helpers. Reject encode or declared
  payloads above 16 MiB.

- [ ] **Step 4: Split daemon startup before Tokio**

  Replace `#[tokio::main]` with synchronous `fn main() -> Result<()>`. Check
  `std::env::args_os().nth(1)` for the exact helper argument first and call
  `run_helper_stdio()` on macOS. Otherwise construct the multi-thread Tokio
  runtime and `block_on(async_main())`, preserving existing daemon behavior.

- [ ] **Step 5: Verify and commit**

  Run the focused frame tests, `cargo test -p clipsyncd daemon`, and
  `cargo clippy -p clipsyncd --all-targets -- -D warnings`.
  Commit `feat: add macos pasteboard helper process entry`.

---

### Task 2: Main-thread AppKit helper

**Files:**
- Modify: `clipsyncd/src/backend_macos.rs`

**Interfaces:**
- Consumes the Task 1 helper protocol.
- `run_helper_stdio` owns all AppKit objects on the process main thread.
- One stdin reader thread routes `ServePaste` to a pending provider reply and
  queues other commands; one stdout writer thread serializes all events.

- [ ] **Step 1: Preserve the RED native smoke**

  Move the current ignored smoke to an integration-testable helper boundary if
  needed. It must start `pbpaste`, wait for `PasteRequested`, send
  `ServePaste(b"from-test")`, and assert `pbpaste` exits with `from-test`.

- [ ] **Step 2: Run it against the worker implementation and record RED**

  Run `cargo test -p clipsyncd macos -- --ignored --nocapture` outside the
  sandbox. Expected: timeout waiting for `PasteRequested`.

- [ ] **Step 3: Implement helper-thread routing**

  The stdin reader validates each frame. It sends ordinary commands to the
  main queue. For `ServePaste`, it atomically takes the current one-shot sender;
  absence is a degraded event. The stdout writer owns stdout exclusively.

- [ ] **Step 4: Move AppKit ownership to helper main**

  Initialize `NSApplication::sharedApplication()` before pasteboard access.
  Drive the main run loop in bounded intervals while draining commands and
  polling change count every 200 ms. Reuse the native provider implementation,
  retain its item/provider while promised, and keep the 500 ms reply timeout.

- [ ] **Step 5: Verify GREEN and commit**

  Run the ignored macOS promise test outside the sandbox, the reverse
  `pbcopy -> Changed` assertion, formatting, and clippy. Commit
  `feat: run macos pasteboard provider on helper main thread`.

---

### Task 3: Parent backend bridge and lifecycle

**Files:**
- Modify: `clipsyncd/src/backend_macos.rs`
- Create: `clipsyncd/tests/macos_backend.rs`
- Modify: `README.md`

**Interfaces:**
- `MacosBackend::new()` uses `std::env::current_exe()`.
- `#[doc(hidden)] pub fn with_helper_executable(path: PathBuf) -> Self` supports
  integration tests with `env!("CARGO_BIN_EXE_clipsyncd")`.
- `ClipboardBackend::start` preserves the existing channel contract.

- [ ] **Step 1: Add failing process-bridge integration tests**

  Under `#[cfg(target_os = "macos")]`, construct the backend with the Cargo
  daemon binary, assert promise/paste and copy/change behavior, then terminate
  the helper and assert `Degraded` followed by successful restart.

- [ ] **Step 2: Run and record RED**

  Run `cargo test -p clipsyncd --test macos_backend -- --ignored --nocapture`
  outside the sandbox. Expected: failure because the parent still owns AppKit
  directly and has no helper lifecycle.

- [ ] **Step 3: Implement the async parent bridge**

  Spawn the helper with piped stdin/stdout and inherited stderr. Serialize
  commands, translate events, and match `Current(id, value)` to outstanding
  `ReadCurrent` one-shots. On EOF, malformed frames, or child exit, emit
  `Degraded`, fail outstanding reads with `None`, reap the child, and retry with
  bounded backoff while the command channel is open.

- [ ] **Step 4: Document the helper lifecycle**

  Update the macOS README section to state that `clipsyncd` self-spawns one
  private AppKit helper and that service managers only launch the parent.

- [ ] **Step 5: Full verification and commit**

  Run the ignored macOS integration tests outside the sandbox,
  `cargo test --workspace`, `cargo fmt --all --check`, and
  `cargo clippy --workspace --all-targets -- -D warnings`.
  Commit `fix: provide native macos pull-on-paste through helper`.

