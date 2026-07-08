# clip-sync Daemon + CLI Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build `clipsyncd` (one Rust daemon for macOS + Linux implementing pull-on-paste LAN clipboard sync) and the `clipsync` CLI, per the approved spec at `docs/superpowers/specs/2026-07-08-clip-sync-mvp-design.md`.

**Architecture:** Sans-IO sync engine (pure, channel-driven) surrounded by adapters: clipboard backends (X11, NSPasteboard), Noise `IK` peer transport over TCP, mDNS discovery, SPAKE2 pairing, and a Unix-socket control API consumed by the CLI. The Swift menu bar app is a separate follow-up plan; the CLI is the only control client in this plan.

**Tech Stack:** Rust (tokio), `snow` (Noise), `spake2`, `x25519-dalek`, `chacha20poly1305`, `blake3`, `postcard`, `mdns-sd`, `x11rb`, `objc2`/`objc2-app-kit`, `clap`, `serde_json`, `tracing`.

## Global Constraints

- Clipboard content is **never written to disk** (spec §4). Content lives only in daemon memory.
- Content leaves a device **only in `FetchReply`**, i.e. when a paste requests it (spec §1).
- Paste-time fetch budget: **300 ms**; on failure serve the snapshot taken when the promise was placed (spec §4).
- All peer messages travel inside Noise `IK` channels; the only plaintext on the wire is mDNS advertisement (spec §2).
- Pairing: 6-character one-time code, SPAKE2, abort after **3** failed attempts, 2-minute pairing window (spec §3).
- Text-only clipboard (UTF-8 bytes) in MVP.
- **Spec amendment (2026-07-09):** device identity is a single **X25519** static keypair (used directly by Noise `IK`); the spec originally said Ed25519. Nothing is signed, so a signing key would be dead weight. `DeviceId = blake3(public_key)`.
- Commit style: conventional commits (`feat:`, `test:`, `docs:`, `chore:`), no co-author trailers.
- Rust 2021 edition; `cargo fmt` and `cargo clippy -- -D warnings` must pass before every commit.

## File structure (end state)

```
Cargo.toml                  # workspace
clipsync-proto/src/lib.rs   # Message enum, encode/decode, DeviceId
clipsyncd/src/main.rs       # daemon binary entry
clipsyncd/src/lib.rs        # module exports (daemon usable as lib for tests)
clipsyncd/src/identity.rs   # X25519 keypair, fingerprint
clipsyncd/src/roster.rs     # PeerRecord persistence
clipsyncd/src/engine.rs     # sans-IO sync engine
clipsyncd/src/backend.rs    # ClipboardBackend contract + FakeClipboard
clipsyncd/src/backend_x11.rs
clipsyncd/src/backend_macos.rs
clipsyncd/src/net/frame.rs  # length-prefixed frames
clipsyncd/src/net/noise.rs  # SecureChannel
clipsyncd/src/net/pairing.rs
clipsyncd/src/net/peers.rs  # connection manager
clipsyncd/src/discovery.rs  # mDNS
clipsyncd/src/control.rs    # unix-socket control API
clipsyncd/src/config.rs     # paths, config.toml
clipsyncd/tests/two_daemons.rs
clipsync-cli/src/main.rs
packaging/clipsyncd.plist   # launchd agent
packaging/clipsyncd.service # systemd user unit
docs/manual-e2e-checklist.md
.github/workflows/ci.yml
```

---

### Task 1: Workspace scaffold and CI

**Files:**
- Create: `Cargo.toml`, `clipsync-proto/Cargo.toml`, `clipsync-proto/src/lib.rs`, `clipsyncd/Cargo.toml`, `clipsyncd/src/main.rs`, `clipsyncd/src/lib.rs`, `clipsync-cli/Cargo.toml`, `clipsync-cli/src/main.rs`, `.github/workflows/ci.yml`, `.gitignore`

**Interfaces:**
- Produces: a building workspace; all later tasks add modules to these crates. Workspace dependency versions are pinned here and inherited with `dep.workspace = true`.

- [ ] **Step 1: Write workspace `Cargo.toml`**

```toml
[workspace]
resolver = "2"
members = ["clipsync-proto", "clipsyncd", "clipsync-cli"]

[workspace.dependencies]
anyhow = "1"
blake3 = "1"
chacha20poly1305 = "0.10"
clap = { version = "4", features = ["derive"] }
dirs = "6"
hex = "0.4"
mdns-sd = "0.13"
postcard = { version = "1", features = ["alloc", "use-std"] }
rand = "0.8"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
snow = "0.10"
spake2 = "0.4"
tempfile = "3"
thiserror = "2"
tokio = { version = "1", features = ["full"] }
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
x25519-dalek = { version = "2", features = ["static_secrets"] }

[workspace.dependencies.x11rb]
version = "0.13"
features = ["xfixes"]
```

- [ ] **Step 2: Create the three crates**

`clipsync-proto/Cargo.toml`:

```toml
[package]
name = "clipsync-proto"
version = "0.1.0"
edition = "2021"

[dependencies]
postcard.workspace = true
serde.workspace = true
thiserror.workspace = true
```

`clipsync-proto/src/lib.rs`: `pub const PROTOCOL_VERSION: u16 = 1;` (only line for now).

`clipsyncd/Cargo.toml`:

```toml
[package]
name = "clipsyncd"
version = "0.1.0"
edition = "2021"

[dependencies]
anyhow.workspace = true
blake3.workspace = true
chacha20poly1305.workspace = true
clipsync-proto = { path = "../clipsync-proto" }
dirs.workspace = true
hex.workspace = true
mdns-sd.workspace = true
postcard.workspace = true
rand.workspace = true
serde.workspace = true
serde_json.workspace = true
snow.workspace = true
spake2.workspace = true
thiserror.workspace = true
tokio.workspace = true
tracing.workspace = true
tracing-subscriber.workspace = true
x25519-dalek.workspace = true

[target.'cfg(target_os = "linux")'.dependencies]
x11rb.workspace = true

[target.'cfg(target_os = "macos")'.dependencies]
objc2 = "0.6"
objc2-app-kit = "0.3"
objc2-foundation = "0.3"

[dev-dependencies]
tempfile.workspace = true
```

`clipsyncd/src/main.rs`: `fn main() { println!("clipsyncd"); }`
`clipsyncd/src/lib.rs`: empty for now.

`clipsync-cli/Cargo.toml`:

```toml
[package]
name = "clipsync-cli"
version = "0.1.0"
edition = "2021"

[[bin]]
name = "clipsync"
path = "src/main.rs"

[dependencies]
anyhow.workspace = true
clap.workspace = true
serde_json.workspace = true
tokio = { workspace = true }
```

`clipsync-cli/src/main.rs`: `fn main() { println!("clipsync"); }`
`.gitignore`: `/target`

- [ ] **Step 3: Verify it builds**

Run: `cargo build --workspace && cargo test --workspace`
Expected: builds; 0 tests pass.

- [ ] **Step 4: Add CI**

`.github/workflows/ci.yml`:

```yaml
name: ci
on: [push, pull_request]
jobs:
  test:
    strategy:
      matrix:
        os: [ubuntu-latest, macos-latest]
    runs-on: ${{ matrix.os }}
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
        with: { components: "rustfmt, clippy" }
      - run: cargo fmt --all --check
      - run: cargo clippy --workspace --all-targets -- -D warnings
      - run: cargo test --workspace
```

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "chore: scaffold cargo workspace and ci"
```

---

### Task 2: Protocol messages and framing

**Files:**
- Create: `clipsync-proto/src/lib.rs` (replace), `clipsyncd/src/net/frame.rs`, `clipsyncd/src/net/mod.rs`
- Modify: `clipsyncd/src/lib.rs` (add `pub mod net;`)

**Interfaces:**
- Produces:
  - `clipsync_proto::{DeviceId, Message, encode, decode, PROTOCOL_VERSION}` where `DeviceId = [u8; 32]` and

    ```rust
    pub enum Message {
        Announce { seq: u64, timestamp_ms: u64, content_hash: [u8; 32], size: u64 },
        Fetch { seq: u64 },
        FetchReply { seq: u64, content: Option<Vec<u8>> },
        Ping,
        Pong,
        Removal { device_id: DeviceId },
    }
    pub fn encode(m: &Message) -> Vec<u8>;
    pub fn decode(b: &[u8]) -> Result<Message, ProtoError>;
    ```
  - `clipsyncd::net::frame::{write_frame, read_frame}`:

    ```rust
    pub async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, payload: &[u8]) -> std::io::Result<()>;
    pub async fn read_frame<R: AsyncRead + Unpin>(r: &mut R) -> std::io::Result<Vec<u8>>;
    // u32 big-endian length prefix; frames larger than 16 MiB are rejected with InvalidData
    ```

- [ ] **Step 1: Write failing round-trip + golden tests in `clipsync-proto/src/lib.rs`**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_all_variants() {
        let msgs = vec![
            Message::Announce { seq: 7, timestamp_ms: 1720000000000, content_hash: [9; 32], size: 42 },
            Message::Fetch { seq: 7 },
            Message::FetchReply { seq: 7, content: Some(b"hello".to_vec()) },
            Message::FetchReply { seq: 7, content: None },
            Message::Ping,
            Message::Pong,
            Message::Removal { device_id: [3; 32] },
        ];
        for m in msgs {
            assert_eq!(decode(&encode(&m)).unwrap(), m);
        }
    }

    #[test]
    fn golden_announce_encoding_is_stable() {
        let m = Message::Announce { seq: 1, timestamp_ms: 2, content_hash: [0xAA; 32], size: 3 };
        // Pinned after first run (see Step 4). Guards wire compatibility forever after.
        assert_eq!(hex::encode(encode(&m)), GOLDEN_ANNOUNCE_HEX);
    }
}
```

(Add `hex` to `clipsync-proto` dev-dependencies.)

- [ ] **Step 2: Run to verify failure** — `cargo test -p clipsync-proto` — Expected: FAIL (`Message` not defined).

- [ ] **Step 3: Implement `Message`, `encode`, `decode` with postcard**

```rust
use serde::{Deserialize, Serialize};

pub const PROTOCOL_VERSION: u16 = 1;
pub type DeviceId = [u8; 32];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message {
    Announce { seq: u64, timestamp_ms: u64, content_hash: [u8; 32], size: u64 },
    Fetch { seq: u64 },
    FetchReply { seq: u64, content: Option<Vec<u8>> },
    Ping,
    Pong,
    Removal { device_id: DeviceId },
}

#[derive(Debug, thiserror::Error)]
#[error("protocol decode error: {0}")]
pub struct ProtoError(#[from] postcard::Error);

pub fn encode(m: &Message) -> Vec<u8> {
    postcard::to_allocvec(m).expect("serialization of Message cannot fail")
}
pub fn decode(b: &[u8]) -> Result<Message, ProtoError> {
    Ok(postcard::from_bytes(b)?)
}
```

- [ ] **Step 4: Pin the golden constant** — temporarily print `hex::encode(encode(&m))` with `cargo test -p clipsync-proto -- --nocapture`, paste the value into `const GOLDEN_ANNOUNCE_HEX: &str = "...";`, re-run to green. From now on this test failing means a wire-breaking change.

- [ ] **Step 5: Write failing frame tests in `clipsyncd/src/net/frame.rs`** (tokio `duplex` in-memory pipe)

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn frame_round_trip() {
        let (mut a, mut b) = tokio::io::duplex(1024);
        write_frame(&mut a, b"payload").await.unwrap();
        assert_eq!(read_frame(&mut b).await.unwrap(), b"payload");
    }

    #[tokio::test]
    async fn oversized_frame_rejected() {
        let (mut a, mut b) = tokio::io::duplex(64);
        // hand-write a 17 MiB length prefix
        tokio::io::AsyncWriteExt::write_all(&mut a, &(17u32 * 1024 * 1024).to_be_bytes()).await.unwrap();
        let err = read_frame(&mut b).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }
}
```

- [ ] **Step 6: Implement `write_frame`/`read_frame`** (u32 BE prefix, `MAX_FRAME: u32 = 16 * 1024 * 1024`), wire up `clipsyncd/src/net/mod.rs` (`pub mod frame;`) and `lib.rs` (`pub mod net;`).

- [ ] **Step 7: Run** — `cargo test --workspace` — Expected: PASS.

- [ ] **Step 8: Commit** — `git add -A && git commit -m "feat: protocol messages and length-prefixed framing"`

---

### Task 3: Identity and roster persistence

**Files:**
- Create: `clipsyncd/src/identity.rs`, `clipsyncd/src/roster.rs`
- Modify: `clipsyncd/src/lib.rs` (add `pub mod identity; pub mod roster;`)

**Interfaces:**
- Produces:

  ```rust
  // identity.rs
  pub struct Identity { /* x25519_dalek::StaticSecret */ }
  impl Identity {
      pub fn generate() -> Self;
      pub fn load_or_generate(path: &Path) -> anyhow::Result<Self>; // key file mode 0600
      pub fn public(&self) -> [u8; 32];
      pub fn device_id(&self) -> DeviceId;      // blake3(public).into()
      pub fn fingerprint(&self) -> String;      // "ab12-cd34-ef56-7890" (first 8 bytes of device_id, hex, dash every 2 bytes)
      pub fn secret_bytes(&self) -> [u8; 32];   // for snow/spake2 use only
  }

  // roster.rs
  #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
  pub struct PeerRecord { pub device_id: DeviceId, pub name: String, pub public_key: [u8; 32] }
  pub struct Roster { /* path + Vec<PeerRecord> */ }
  impl Roster {
      pub fn load_or_empty(path: PathBuf) -> anyhow::Result<Self>;
      pub fn add(&mut self, rec: PeerRecord) -> anyhow::Result<()>;    // upsert by device_id, saves as JSON
      pub fn remove(&mut self, id: &DeviceId) -> anyhow::Result<bool>; // saves
      pub fn get(&self, id: &DeviceId) -> Option<&PeerRecord>;
      pub fn peers(&self) -> &[PeerRecord];
  }
  ```

- [ ] **Step 1: Failing tests**

```rust
// identity.rs tests
#[test]
fn load_or_generate_is_stable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("identity.key");
    let a = Identity::load_or_generate(&path).unwrap();
    let b = Identity::load_or_generate(&path).unwrap();
    assert_eq!(a.public(), b.public());
    assert_eq!(a.device_id(), blake3::hash(&a.public()).as_bytes().to_owned());
}

#[test]
fn fingerprint_format() {
    let id = Identity::generate();
    let fp = id.fingerprint();
    assert_eq!(fp.len(), 19); // 16 hex chars + 3 dashes
    assert_eq!(fp.matches('-').count(), 3);
}

// roster.rs tests
#[test]
fn roster_round_trip_and_remove() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("known_peers.json");
    let rec = PeerRecord { device_id: [1; 32], name: "laptop".into(), public_key: [2; 32] };
    let mut r = Roster::load_or_empty(path.clone()).unwrap();
    r.add(rec.clone()).unwrap();
    let r2 = Roster::load_or_empty(path).unwrap();
    assert_eq!(r2.peers(), &[rec]);
    let mut r2 = r2;
    assert!(r2.remove(&[1; 32]).unwrap());
    assert!(r2.peers().is_empty());
}
```

- [ ] **Step 2: Run** — `cargo test -p clipsyncd` — Expected: FAIL (modules missing).

- [ ] **Step 3: Implement.** Identity: 32 secret bytes written raw; on Unix `std::os::unix::fs::PermissionsExt` set mode `0o600`. Roster: `serde_json` pretty file, write via temp-file-then-rename in the same directory (crash-safe).

- [ ] **Step 4: Run** — `cargo test -p clipsyncd` — Expected: PASS.

- [ ] **Step 5: Commit** — `git commit -am "feat: device identity and peer roster persistence"`

---

### Task 4: Noise IK secure channel

**Files:**
- Create: `clipsyncd/src/net/noise.rs`
- Modify: `clipsyncd/src/net/mod.rs`

**Interfaces:**
- Consumes: `Identity::secret_bytes/public`, `Roster::get`, `frame::{read_frame, write_frame}`, `clipsync_proto::{Message, encode, decode}`.
- Produces:

  ```rust
  pub struct SecureChannel<S> { /* snow TransportState + S */ }
  impl<S: AsyncRead + AsyncWrite + Unpin> SecureChannel<S> {
      pub async fn send(&mut self, m: &Message) -> anyhow::Result<()>;
      pub async fn recv(&mut self) -> anyhow::Result<Message>;
  }
  /// Initiator: we know who we're dialing.
  pub async fn connect<S>(stream: S, id: &Identity, remote_public: [u8; 32]) -> anyhow::Result<SecureChannel<S>>;
  /// Responder: learn + verify the initiator's static key against the roster.
  pub async fn accept<S>(stream: S, id: &Identity, roster: &Roster) -> anyhow::Result<(SecureChannel<S>, DeviceId)>;
  pub const NOISE_PARAMS: &str = "Noise_IK_25519_ChaChaPoly_BLAKE2s";
  ```

- [ ] **Step 1: Failing tests** (tokio `duplex`)

```rust
#[tokio::test]
async fn paired_devices_establish_channel_and_exchange_messages() {
    let a = Identity::generate();
    let b = Identity::generate();
    let roster_b = roster_with(&a); // helper: tempdir roster containing a's record
    let (sa, sb) = tokio::io::duplex(4096);
    let (ca, (mut cb, who)) = tokio::try_join!(
        connect(sa, &a, b.public()),
        accept(sb, &b, &roster_b),
    ).unwrap();
    assert_eq!(who, a.device_id());
    let mut ca = ca;
    ca.send(&Message::Ping).await.unwrap();
    assert_eq!(cb.recv().await.unwrap(), Message::Ping);
}

#[tokio::test]
async fn unknown_initiator_is_rejected() {
    let stranger = Identity::generate();
    let b = Identity::generate();
    let empty = Roster::load_or_empty(tempfile::tempdir().unwrap().path().join("r.json")).unwrap();
    let (sa, sb) = tokio::io::duplex(4096);
    let (res_a, res_b) = tokio::join!(
        connect(sa, &stranger, b.public()),
        accept(sb, &b, &empty),
    );
    assert!(res_b.is_err());
    let _ = res_a; // initiator may error or hang up; only responder behavior is contractual
}
```

- [ ] **Step 2: Run** — Expected: FAIL.

- [ ] **Step 3: Implement.** `snow::Builder::new(NOISE_PARAMS.parse()?)` with `.local_private_key(&id.secret_bytes())`; initiator adds `.remote_public_key(&remote_public)` and `build_initiator()`; responder `build_responder()`. Handshake messages travel as frames. Responder after reading message 1: `hs.get_remote_static()` → hash → look up in roster → error if absent (close). Then `into_transport_mode()`. `send` = encode → `write_message` into a 64 KiB buffer → frame; `recv` = frame → `read_message` → decode. Messages larger than one Noise payload (65535 bytes) are chunked: `send` splits at 60 000 bytes and writes one frame per chunk with a 1-byte more-follows flag prepended before encryption; `recv` reassembles. Test with a 200 KiB `FetchReply` round trip (add to Step 1 tests).

- [ ] **Step 4: Run** — `cargo test -p clipsyncd noise` — Expected: PASS.

- [ ] **Step 5: Commit** — `git commit -am "feat: noise ik secure channel with roster verification"`

---

### Task 5: SPAKE2 pairing handshake

**Files:**
- Create: `clipsyncd/src/net/pairing.rs`
- Modify: `clipsyncd/src/net/mod.rs`

**Interfaces:**
- Consumes: `frame`, `PeerRecord`.
- Produces:

  ```rust
  #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
  pub struct PairPayload { pub name: String, pub public_key: [u8; 32], pub roster: Vec<PeerRecord> }

  pub fn generate_code() -> String; // 6 chars from "ABCDEFGHJKMNPQRSTUVWXYZ23456789" (no 0/O/1/I/L)
  /// N — the new device that displayed the code — is the pairing HOST.
  pub async fn pair_host<S>(stream: S, code: &str, my: PairPayload) -> Result<PairPayload, PairError>;
  /// E — the existing device where the user typed the code — is the JOINER.
  pub async fn pair_join<S>(stream: S, code: &str, my: PairPayload) -> Result<PairPayload, PairError>;

  #[derive(Debug, thiserror::Error)]
  pub enum PairError {
      #[error("wrong pairing code")] WrongCode,
      #[error(transparent)] Io(#[from] std::io::Error),
      #[error("protocol error: {0}")] Protocol(String),
  }
  ```

- [ ] **Step 1: Failing tests**

```rust
#[tokio::test]
async fn matching_codes_exchange_payloads() {
    let (sn, se) = tokio::io::duplex(8192);
    let n = PairPayload { name: "new".into(), public_key: [1; 32], roster: vec![] };
    let e = PairPayload { name: "old".into(), public_key: [2; 32],
        roster: vec![PeerRecord { device_id: [9; 32], name: "third".into(), public_key: [9; 32] }] };
    let (got_e, got_n) = tokio::try_join!(
        pair_host(sn, "ABC234", n.clone()),
        pair_join(se, "ABC234", e.clone()),
    ).unwrap();
    assert_eq!(got_e, e); // host learns joiner's payload incl. roster
    assert_eq!(got_n, n);
}

#[tokio::test]
async fn wrong_code_fails_without_leaking_payload() {
    let (sn, se) = tokio::io::duplex(8192);
    let n = PairPayload { name: "new".into(), public_key: [1; 32], roster: vec![] };
    let e = PairPayload { name: "old".into(), public_key: [2; 32], roster: vec![] };
    let (rn, re) = tokio::join!(
        pair_host(sn, "ABC234", n),
        pair_join(se, "XYZ789", e),
    );
    assert!(matches!(rn, Err(PairError::WrongCode)) || matches!(re, Err(PairError::WrongCode)));
}

#[test]
fn code_alphabet_is_unambiguous() {
    for _ in 0..100 {
        let c = generate_code();
        assert_eq!(c.len(), 6);
        assert!(c.chars().all(|ch| "ABCDEFGHJKMNPQRSTUVWXYZ23456789".contains(ch)));
    }
}
```

- [ ] **Step 2: Run** — Expected: FAIL.

- [ ] **Step 3: Implement.** Both sides: `Spake2::<Ed25519Group>::start_symmetric(&Password::new(code.as_bytes()), &spake2::Identity::new(b"clipsync-pair-v1"))`; exchange the SPAKE2 outbound messages as frames; `finish()` yields a 32-byte key. Encrypt own postcard-encoded `PairPayload` with `ChaCha20Poly1305` under that key — host nonce `[0u8;11] ++ [1]`, joiner nonce `[0u8;11] ++ [2]` (one message per direction, distinct nonces, key never reused). AEAD decrypt failure ⇒ `WrongCode`. The 3-attempt abort and the 2-minute window live in the daemon's pairing session (Task 10), not here — this function is one attempt.

- [ ] **Step 4: Run** — `cargo test -p clipsyncd pairing` — Expected: PASS.

- [ ] **Step 5: Commit** — `git commit -am "feat: spake2 pairing handshake with encrypted payload exchange"`

---

### Task 6: Sans-IO sync engine + clipboard backend contract

**Files:**
- Create: `clipsyncd/src/engine.rs`, `clipsyncd/src/backend.rs`
- Modify: `clipsyncd/src/lib.rs`

**Interfaces:**
- Consumes: `clipsync_proto::{Message, DeviceId}`.
- Produces:

  ```rust
  // backend.rs — the contract every clipboard backend implements
  pub enum BackendEvent {
      Changed { content: Vec<u8> },   // user copied locally (content read by backend)
      PasteRequested,                 // an app is pasting from our promise
      Degraded(String),               // backend lost its platform resource (X server gone, pasteboard denied); it keeps retrying
  }
  pub enum BackendCmd {
      PlacePromise,
      ClearPromise,
      ServePaste(Vec<u8>),            // fulfill the pending PasteRequested
      ReadCurrent(tokio::sync::oneshot::Sender<Option<Vec<u8>>>),
  }
  pub trait ClipboardBackend: Send + 'static {
      /// Start the backend; returns (commands-in, events-out).
      fn start(self) -> (mpsc::Sender<BackendCmd>, mpsc::Receiver<BackendEvent>);
  }
  pub struct FakeClipboard { /* shared state handle for tests */ }
  impl FakeClipboard {
      pub fn new() -> (Self, FakeHandle);
  }
  pub struct FakeHandle { /* test-side: copy(), paste(), current(), has_promise() */ }

  // engine.rs — pure logic, no IO, no clocks
  pub struct AnnounceData { pub seq: u64, pub timestamp_ms: u64, pub content_hash: [u8; 32], pub size: u64 }
  #[derive(Debug, PartialEq)]
  pub enum Action {
      Broadcast(Message),
      PlacePromise,
      ClearPromise,
      Fetch { peer: DeviceId, seq: u64 },
      ServePaste(Vec<u8>),
  }
  pub struct Engine { /* enabled, my_seq, current_content, promised, snapshot, last_fulfilled_hash */ }
  impl Engine {
      pub fn new(me: DeviceId) -> Self; // starts enabled
      pub fn set_enabled(&mut self, on: bool) -> Vec<Action>;
      pub fn enabled(&self) -> bool;
      pub fn on_local_copy(&mut self, content: Vec<u8>, now_ms: u64) -> Vec<Action>;
      pub fn on_remote_announce(&mut self, peer: DeviceId, ann: AnnounceData, local_snapshot: Option<Vec<u8>>) -> Vec<Action>;
      pub fn on_paste_request(&mut self) -> Vec<Action>;
      pub fn on_fetch(&self, seq: u64) -> Message; // FetchReply for a peer's Fetch
      pub fn on_fetch_reply(&mut self, seq: u64, content: Option<Vec<u8>>) -> Vec<Action>;
      pub fn on_fetch_timeout(&mut self) -> Vec<Action>;
  }
  ```

- [ ] **Step 1: Failing engine tests** (the spec's §5 unit-test list, verbatim as code)

```rust
fn ann(seq: u64, ts: u64, hash: u8) -> AnnounceData {
    AnnounceData { seq, timestamp_ms: ts, content_hash: [hash; 32], size: 1 }
}

#[test]
fn local_copy_broadcasts_announce_with_hash() {
    let mut e = Engine::new([0; 32]);
    let acts = e.on_local_copy(b"hi".to_vec(), 1000);
    match &acts[..] {
        [Action::Broadcast(Message::Announce { seq: 1, timestamp_ms: 1000, content_hash, size: 2 })] =>
            assert_eq!(*content_hash, *blake3::hash(b"hi").as_bytes()),
        other => panic!("unexpected: {other:?}"),
    }
}

#[test]
fn remote_announce_places_promise_and_paste_fetches() {
    let mut e = Engine::new([0; 32]);
    let acts = e.on_remote_announce([5; 32], ann(3, 2000, 7), Some(b"old".to_vec()));
    assert_eq!(acts, vec![Action::PlacePromise]);
    assert_eq!(e.on_paste_request(), vec![Action::Fetch { peer: [5; 32], seq: 3 }]);
    assert_eq!(e.on_fetch_reply(3, Some(b"new".to_vec())), vec![Action::ServePaste(b"new".to_vec())]);
}

#[test]
fn newer_announce_replaces_promise_older_is_ignored() {
    let mut e = Engine::new([0; 32]);
    e.on_remote_announce([5; 32], ann(3, 2000, 7), None);
    assert_eq!(e.on_remote_announce([6; 32], ann(1, 3000, 8), None), vec![Action::PlacePromise]);
    assert_eq!(e.on_remote_announce([7; 32], ann(9, 1000, 9), None), vec![]); // older timestamp: ignored
    assert_eq!(e.on_paste_request(), vec![Action::Fetch { peer: [6; 32], seq: 1 }]);
}

#[test]
fn timestamp_tie_breaks_by_device_id() {
    let mut e = Engine::new([0; 32]);
    e.on_remote_announce([5; 32], ann(1, 2000, 7), None);
    assert_eq!(e.on_remote_announce([6; 32], ann(1, 2000, 8), None), vec![Action::PlacePromise]); // higher id wins
    assert_eq!(e.on_remote_announce([4; 32], ann(1, 2000, 9), None), vec![]);
}

#[test]
fn fetch_timeout_serves_snapshot() {
    let mut e = Engine::new([0; 32]);
    e.on_remote_announce([5; 32], ann(3, 2000, 7), Some(b"snapshot".to_vec()));
    e.on_paste_request();
    assert_eq!(e.on_fetch_timeout(), vec![Action::ServePaste(b"snapshot".to_vec())]);
}

#[test]
fn gone_reply_with_no_content_serves_snapshot() {
    let mut e = Engine::new([0; 32]);
    e.on_remote_announce([5; 32], ann(3, 2000, 7), Some(b"snapshot".to_vec()));
    e.on_paste_request();
    assert_eq!(e.on_fetch_reply(3, None), vec![Action::ServePaste(b"snapshot".to_vec())]);
}

#[test]
fn fulfilled_content_is_not_reannounced() {
    let mut e = Engine::new([0; 32]);
    e.on_remote_announce([5; 32], ann(3, 2000, 7), None);
    e.on_paste_request();
    e.on_fetch_reply(3, Some(b"remote".to_vec()));
    // backend will observe the clipboard "changing" to the fulfilled content
    assert_eq!(e.on_local_copy(b"remote".to_vec(), 5000), vec![]); // loop prevention
    assert_eq!(e.on_local_copy(b"fresh".to_vec(), 6000).len(), 1); // real copy still announces
}

#[test]
fn peer_fetch_serves_current_content_or_gone() {
    let mut e = Engine::new([0; 32]);
    e.on_local_copy(b"mine".to_vec(), 1000); // seq 1
    assert_eq!(e.on_fetch(1), Message::FetchReply { seq: 1, content: Some(b"mine".to_vec()) });
    e.on_local_copy(b"newer".to_vec(), 2000); // seq 2
    // stale seq: reply with CURRENT content and current seq (spec: "serves newer content if offered")
    assert_eq!(e.on_fetch(1), Message::FetchReply { seq: 2, content: Some(b"newer".to_vec()) });
}

#[test]
fn disable_clears_promise_and_stops_announcing() {
    let mut e = Engine::new([0; 32]);
    e.on_remote_announce([5; 32], ann(3, 2000, 7), None);
    assert_eq!(e.set_enabled(false), vec![Action::ClearPromise]);
    assert_eq!(e.on_local_copy(b"x".to_vec(), 1000), vec![]);
    assert_eq!(e.on_remote_announce([5; 32], ann(4, 3000, 8), None), vec![]);
}
```

- [ ] **Step 2: Run** — Expected: FAIL.

- [ ] **Step 3: Implement `Engine`.** State: `enabled: bool`, `my_seq: u64`, `current: Option<(u64, Vec<u8>)>` (seq + content we announced), `promised: Option<(DeviceId, AnnounceData)>`, `snapshot: Option<Vec<u8>>`, `pending_paste: bool`, `last_fulfilled_hash: Option<[u8; 32]>`. Newness comparison: `(ann.timestamp_ms, peer) > (cur.timestamp_ms, cur_peer)`. `on_local_copy` first checks `last_fulfilled_hash == Some(blake3(content))` → suppress once and clear the marker; otherwise clears promise state, bumps seq, stores content, emits `Broadcast(Announce)`. `on_fetch` ignores the requested seq if stale and replies with current seq + content (or `content: None` when nothing is held). `on_fetch_reply`/`on_fetch_timeout` only act when `pending_paste`.

- [ ] **Step 4: Failing backend-contract test + `FakeClipboard`**

```rust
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
    cmds.send(BackendCmd::ServePaste(b"served".to_vec())).await.unwrap();
    assert_eq!(paste.await.unwrap(), b"served");
}
```

- [ ] **Step 5: Implement `FakeClipboard`** — `Arc<Mutex<FakeState>>` shared with `FakeHandle`; `paste()` returns the promise-served bytes via oneshot when a promise is present, else current content.

- [ ] **Step 6: Run** — `cargo test -p clipsyncd engine backend` — Expected: PASS.

- [ ] **Step 7: Commit** — `git commit -am "feat: sans-io sync engine and clipboard backend contract with fake"`

---

### Task 7: Peer connection manager

**Files:**
- Create: `clipsyncd/src/net/peers.rs`
- Modify: `clipsyncd/src/net/mod.rs`

**Interfaces:**
- Consumes: `SecureChannel`, `connect`/`accept`, `Roster`, `Identity`.
- Produces:

  ```rust
  pub enum PeerEvent {
      Connected(DeviceId),
      Disconnected(DeviceId),
      Received { from: DeviceId, msg: Message },
  }
  pub struct PeerManager { /* ... */ }
  pub struct PeerManagerHandle { /* clonable */ }
  impl PeerManager {
      /// Binds a TCP listener; returns the bound port, a handle, and the event stream.
      pub async fn start(id: Identity, roster: Arc<Mutex<Roster>>, listen: SocketAddr)
          -> anyhow::Result<(u16, PeerManagerHandle, mpsc::Receiver<PeerEvent>)>;
  }
  impl PeerManagerHandle {
      pub async fn broadcast(&self, msg: Message);                  // all connected peers
      pub async fn send_to(&self, peer: DeviceId, msg: Message) -> anyhow::Result<()>;
      pub async fn add_peer_addr(&self, peer: DeviceId, addr: SocketAddr); // from discovery; triggers dial
      pub async fn connected(&self) -> Vec<DeviceId>;
  }
  ```

- [ ] **Step 1: Failing test** — two managers on `127.0.0.1:0`, rosters containing each other, `add_peer_addr` one way; assert both emit `Connected`, a `broadcast` from A arrives as `Received` at B, and `Ping` is answered with `Pong` internally (liveness is the manager's job: it sends `Ping` every 10 s and treats 30 s of silence as `Disconnected` — in the test, inject a 50 ms ping interval / 150 ms silence threshold via `PeerManager::start_with_timing` to keep the test fast).

```rust
#[tokio::test]
async fn managers_connect_broadcast_and_detect_death() {
    let (a_id, b_id) = (Identity::generate(), Identity::generate());
    let (roster_a, roster_b) = rosters_knowing_each_other(&a_id, &b_id); // tempdir helper
    let b_dev = b_id.device_id();
    let (port_b, _hb, mut evs_b) = PeerManager::start(b_id.clone(), roster_b, "127.0.0.1:0".parse().unwrap()).await.unwrap();
    let (_pa, ha, mut evs_a) = PeerManager::start(a_id, roster_a, "127.0.0.1:0".parse().unwrap()).await.unwrap();
    ha.add_peer_addr(b_dev, ([127,0,0,1], port_b).into()).await;
    assert!(matches!(next(&mut evs_a).await, PeerEvent::Connected(_)));
    assert!(matches!(next(&mut evs_b).await, PeerEvent::Connected(_)));
    ha.broadcast(Message::Announce { seq: 1, timestamp_ms: 1, content_hash: [0; 32], size: 0 }).await;
    assert!(matches!(next(&mut evs_b).await, PeerEvent::Received { msg: Message::Announce { .. }, .. }));
}
```

  (Helper `next()` = `tokio::time::timeout(Duration::from_secs(5), rx.recv())`. `Identity` needs `Clone` for tests — add `#[derive(Clone)]`.)

- [ ] **Step 2: Run** — Expected: FAIL.

- [ ] **Step 3: Implement.** One task per peer connection owning the `SecureChannel`; a central task owns `HashMap<DeviceId, PeerState>` and the known-address map. Dial rule to avoid duplicate connections when both sides dial simultaneously: only the device with the **lower** `DeviceId` initiates; the higher one waits to be dialed (both still listen). Reconnect with exponential backoff 1 s → 2 s → … capped at 30 s, reset on success. `Ping` every 10 s idle; no traffic for 30 s ⇒ kill connection, emit `Disconnected`, resume backoff. `Pong` handled inside the manager, never surfaced.

- [ ] **Step 4: Run** — `cargo test -p clipsyncd peers` — Expected: PASS.

- [ ] **Step 5: Commit** — `git commit -am "feat: peer connection manager with reconnect and liveness"`

---

### Task 8: mDNS discovery

**Files:**
- Create: `clipsyncd/src/discovery.rs`
- Modify: `clipsyncd/src/lib.rs`

**Interfaces:**
- Consumes: `mdns_sd::ServiceDaemon`, device id/fingerprint, listen port.
- Produces:

  ```rust
  pub struct Discovery { /* ServiceDaemon + registered service */ }
  pub enum DiscoveryEvent { Found { device_id: DeviceId, name: String, addr: SocketAddr, pairing: bool }, Lost { device_id: DeviceId } }
  impl Discovery {
      pub fn start(device_id: DeviceId, device_name: &str, port: u16) -> anyhow::Result<(Self, mpsc::Receiver<DiscoveryEvent>)>;
      pub fn set_pairing_mode(&self, on: bool) -> anyhow::Result<()>; // re-registers with TXT pairing=1
  }
  pub const SERVICE_TYPE: &str = "_clipsync._tcp.local.";
  ```
  TXT records: `id=<hex device_id>`, `pairing=0|1`. Own announcements (matching `device_id`) are filtered out.

- [ ] **Step 1: Failing test** (single-host loopback mDNS — two `Discovery` instances on one machine)

```rust
#[tokio::test]
async fn two_instances_discover_each_other() {
    let (d1, _rx1) = Discovery::start([1; 32], "one", 4001).unwrap();
    let (_d2, mut rx2) = Discovery::start([2; 32], "two", 4002).unwrap();
    let ev = tokio::time::timeout(std::time::Duration::from_secs(10), rx2.recv()).await
        .expect("discovery timed out").unwrap();
    match ev {
        DiscoveryEvent::Found { device_id, pairing, .. } => { assert_eq!(device_id, [1; 32]); assert!(!pairing); }
        _ => panic!(),
    }
    drop(d1);
}
```

  Mark `#[ignore]` with comment `// requires multicast; run locally and in CI linux runner via cargo test -- --ignored discovery` — GitHub runners allow loopback multicast on Linux; if flaky there, keep it local-only and note it in the CI yaml.

- [ ] **Step 2: Run** — `cargo test -p clipsyncd discovery -- --ignored` — Expected: FAIL.

- [ ] **Step 3: Implement** with `mdns-sd`: `ServiceDaemon::new()`, `ServiceInfo::new(SERVICE_TYPE, &fingerprint, &format!("{fingerprint}.local."), (), port, txt)`, browse the same type, map `ServiceResolved`/`ServiceRemoved` to events, parse `id` TXT hex.

- [ ] **Step 4: Run** — Expected: PASS locally.

- [ ] **Step 5: Commit** — `git commit -am "feat: mdns discovery with pairing-mode flag"`

---

### Task 9: Control API

**Files:**
- Create: `clipsyncd/src/control.rs`
- Modify: `clipsyncd/src/lib.rs`

**Interfaces:**
- Produces: Unix socket, newline-delimited JSON. Requests / responses:

  | Request | Response |
  |---|---|
  | `{"cmd":"status"}` | `{"ok":true,"enabled":bool,"peers_connected":n,"peers_total":n,"last_sync":{"time_ms":n,"direction":"in"\|"out","peer":"name"}\|null,"last_error":str\|null,"fingerprint":"ab12-..."}` |
  | `{"cmd":"enable"}` / `{"cmd":"disable"}` | `{"ok":true}` |
  | `{"cmd":"pair_start"}` | `{"ok":true,"code":"ABC234"}` |
  | `{"cmd":"pair_join","device_id":"<hex>","code":"ABC234"}` | `{"ok":true,"paired":"name"}` |
  | `{"cmd":"devices"}` | `{"ok":true,"devices":[{"id":"<hex>","name":str,"connected":bool,"discovered":bool,"pairing":bool}]}` |
  | `{"cmd":"forget","device_id":"<hex>"}` | `{"ok":true}` |
  | anything else | `{"ok":false,"error":"..."}` |

  ```rust
  /// What the daemon must provide to the control server (a channel, not a trait,
  /// so the control module stays free of daemon types).
  pub struct ControlBackend {
      pub requests: mpsc::Sender<(ControlRequest, oneshot::Sender<serde_json::Value>)>,
  }
  pub enum ControlRequest { Status, Enable, Disable, PairStart, PairJoin { device_id: DeviceId, code: String }, Devices, Forget { device_id: DeviceId } }
  pub async fn serve(socket_path: PathBuf, backend: ControlBackend) -> anyhow::Result<()>;
  pub fn default_socket_path() -> PathBuf; // $XDG_RUNTIME_DIR/clipsync.sock or ~/Library/... on macOS; mode 0600
  ```

- [ ] **Step 1: Failing test** — start `serve` on a tempdir socket with a stub backend task answering `Status` with a canned value; connect with `tokio::net::UnixStream`, write `{"cmd":"status"}\n`, read one line, assert JSON fields. Also test unknown cmd → `ok:false`, and malformed JSON → `ok:false` without killing the connection.

- [ ] **Step 2: Run** — Expected: FAIL.

- [ ] **Step 3: Implement** — accept loop, per-connection task, `BufReader::lines()`, parse → `ControlRequest`, forward through the channel, write the oneshot's JSON reply + `\n`. Remove stale socket file on bind. Set socket mode `0600`.

- [ ] **Step 4: Run** — `cargo test -p clipsyncd control` — Expected: PASS.

- [ ] **Step 5: Commit** — `git commit -am "feat: unix-socket control api"`

---

### Task 10: Daemon wiring, config, pairing session

**Files:**
- Create: `clipsyncd/src/config.rs`, `clipsyncd/src/daemon.rs`
- Modify: `clipsyncd/src/main.rs`, `clipsyncd/src/lib.rs`

**Interfaces:**
- Consumes: everything above.
- Produces:

  ```rust
  // config.rs
  pub struct Config { pub device_name: String, pub listen_port: u16 /* 0 = ephemeral */, pub data_dir: PathBuf, pub socket_path: PathBuf }
  impl Config { pub fn load() -> anyhow::Result<Self>; }
  // ~/.config/clipsync/config.toml (dirs::config_dir()); data_dir holds identity.key + known_peers.json.
  // Missing file ⇒ defaults (device_name = hostname, port 0). Write default file on first run.

  // daemon.rs — the composition root, also the seam integration tests use
  pub struct DaemonBuilder { /* identity, roster, config, backend, disable_mdns flag */ }
  impl DaemonBuilder {
      pub fn new(config: Config) -> Self;
      pub fn backend(self, b: impl ClipboardBackend) -> Self;
      pub fn no_mdns(self) -> Self;                       // integration tests inject addrs instead
      pub async fn run(self) -> anyhow::Result<DaemonHandle>;
  }
  pub struct DaemonHandle { pub port: u16, pub device_id: DeviceId, /* handle to inject peer addrs, shutdown */ }
  impl DaemonHandle { pub async fn add_peer_addr(&self, id: DeviceId, addr: SocketAddr); pub async fn shutdown(self); }
  ```

- [ ] **Step 1: Write the event loop (this task is wiring; its test is Step 3).** The daemon core task `select!`s over: backend events, peer events, discovery events, control requests, fetch-timeout timers. Translation table (engine `Action` → side effect):

  | Action | Side effect |
  |---|---|
  | `Broadcast(m)` | `peer_handle.broadcast(m)` |
  | `PlacePromise` | snapshot: `BackendCmd::ReadCurrent` → engine stores; then `BackendCmd::PlacePromise` |
  | `ClearPromise` | `BackendCmd::ClearPromise` |
  | `Fetch { peer, seq }` | `peer_handle.send_to(peer, Message::Fetch { seq })` + arm 300 ms `tokio::time::sleep` → `on_fetch_timeout` |
  | `ServePaste(c)` | `BackendCmd::ServePaste(c)`; update `last_sync` (direction `in`) |

  Inbound: `PeerEvent::Received { Announce }` → snapshot current clipboard via `ReadCurrent`, then `engine.on_remote_announce`; `Fetch` → `engine.on_fetch` → `send_to` (update `last_sync` direction `out`); `FetchReply` → `engine.on_fetch_reply` and disarm timer; `Removal { device_id }` → remove from roster. `BackendEvent::Changed` → `engine.on_local_copy(now_ms)`. `BackendEvent::Degraded(msg)` → set `last_error = Some(msg)` (spec §4: daemon stays alive, status shows it; the backend retries internally). `DiscoveryEvent::Found` → roster member? `peer_handle.add_peer_addr`; also cache non-members for `devices`/pairing. Control requests mutate/query this state; `Status` counts `peer_handle.connected()`. `Forget { device_id }` → remove from roster, drop its connection, and `broadcast(Message::Removal { device_id })` (spec §3: advisory removal gossip).

  **Pairing session state:** `PairStart` → generate code, `discovery.set_pairing_mode(true)`, accept `pair_host` streams on the main TCP listener (streams whose first frame is the literal bytes `PAIR` route to pairing; otherwise Noise — implement this route in `peers.rs` accept path, forwarding pairing streams to the daemon). 3 failed attempts or 2 minutes ⇒ exit pairing mode. `PairJoin { device_id, code }` → resolve addr from discovery cache → TCP connect → send `PAIR` frame → `pair_join` → add returned payload + roster entries to own roster.

- [ ] **Step 2: `main.rs`** — parse `--config` (clap), `tracing_subscriber::fmt().with_env_filter(EnvFilter::from_default_env())`, choose backend by `cfg(target_os)`, `DaemonBuilder::run`, wait for ctrl-c, `shutdown`.

- [ ] **Step 3: Failing wiring test** (in `daemon.rs`, using `FakeClipboard` + `no_mdns`) — build two daemons in-process on loopback with pre-populated rosters (bypass pairing here; pairing E2E lands in Task 14): copy on A via `FakeHandle`, then `paste()` on B, assert content arrives; assert B's `status` over a real control socket shows `peers_connected: 1` and a `last_sync`.

- [ ] **Step 4: Run** — `cargo test -p clipsyncd daemon` — Expected: PASS. Also `cargo run -p clipsyncd` starts and logs "listening" without panicking (manual sanity).

- [ ] **Step 5: Commit** — `git commit -am "feat: daemon composition with config and pairing session"`

---

### Task 11: `clipsync` CLI

**Files:**
- Create: `clipsync-cli/src/main.rs` (replace)

**Interfaces:**
- Consumes: control API JSON (Task 9 table), `default_socket_path` convention (duplicate the path logic; the CLI must not depend on the daemon crate — keep it a pure client).
- Produces commands:

  ```
  clipsync status                    # human-readable status
  clipsync enable | disable
  clipsync pair                      # host mode: prints code, waits, prints result
  clipsync join <device-prefix> <code>   # joiner: device chosen by unique fingerprint prefix from `devices`
  clipsync devices                   # discovered + paired devices table
  clipsync forget <device-prefix>
  clipsync --socket <path> ...       # override socket
  ```

- [ ] **Step 1: Failing test** — integration test `clipsync-cli/tests/cli.rs`: spawn a stub Unix-socket server (tokio) that answers the `status` request with canned JSON; run the binary with `--socket` via `std::process::Command` (`env!("CARGO_BIN_EXE_clipsync")`); assert stdout contains `enabled: yes`, `peers: 1/2`. Second test: `ok:false` reply ⇒ non-zero exit code, error on stderr.

- [ ] **Step 2: Run** — Expected: FAIL.

- [ ] **Step 3: Implement** — clap derive subcommands; one round-trip request per command; render status as:

  ```
  clipsync: enabled
  peers:    1/2 connected
  last sync: 2026-07-09 00:31:02 (in, from mbp)
  error:    none
  ```

  `pair` sends `pair_start`, prints `Pairing code: ABC234 (valid 2 minutes)`, then polls `devices` once per second until the peer count grows or 2 minutes pass. Device-prefix resolution: fetch `devices`, filter by id prefix, error unless exactly one match.

- [ ] **Step 4: Run** — `cargo test -p clipsync-cli` — Expected: PASS.

- [ ] **Step 5: Commit** — `git commit -am "feat: clipsync cli over control socket"`

---

### Task 12: X11 clipboard backend

**Files:**
- Create: `clipsyncd/src/backend_x11.rs`
- Modify: `clipsyncd/src/lib.rs` (`#[cfg(target_os = "linux")] pub mod backend_x11;`)

**Interfaces:**
- Consumes: `ClipboardBackend` contract (Task 6).
- Produces: `pub struct X11Backend; impl X11Backend { pub fn new() -> anyhow::Result<Self> } impl ClipboardBackend for X11Backend { ... }`

**Risk note:** this is a spike-risky task. Timebox the first attempt; the x11rb `examples/` directory and the `xclip` source are the references. All X11 work happens on one dedicated OS thread (x11rb connections are not tokio-native); it bridges to the daemon via the contract channels.

- [ ] **Step 1: Implementation outline (all on the X thread):**
  - Connect (`x11rb::connect(None)`), create an invisible 1×1 window, intern atoms: `CLIPBOARD`, `UTF8_STRING`, `TARGETS`, `CLIPSYNC_SEL` (property for transfers).
  - **Observe copies:** `xfixes::select_selection_input(win, CLIPBOARD, OWNER_NOTIFY)`. On `XfixesSelectionNotify`: if the new owner is our own window, ignore (loop prevention at the X level); else `convert_selection(win, CLIPBOARD, UTF8_STRING, CLIPSYNC_SEL, time)`, read the property on `SelectionNotify`, emit `BackendEvent::Changed`. Handle INCR replies by rejecting anything above 16 MiB (matches frame limit).
  - **PlacePromise:** `set_selection_owner(win, CLIPBOARD, time)`.
  - **Serve paste:** on `SelectionRequest` for `UTF8_STRING`: emit `BackendEvent::PasteRequested`, block this thread up to 500 ms (300 ms fetch budget + margin) waiting for `BackendCmd::ServePaste`/fallback on a std channel bridged from the async side, `change_property` + send `SelectionNotify`. For `TARGETS`: reply `[TARGETS, UTF8_STRING]` immediately. Anything else: refuse (property `NONE`).
  - **ReadCurrent:** same convert_selection dance, `None` if no owner.
  - **ClearPromise:** if we own the selection, `set_selection_owner(NONE)`.
- [ ] **Step 2: Smoke test** (`#[ignore]`, needs an X server): set content by placing a promise + serving `b"from-test"`, then `Command::new("xclip").args(["-selection","clipboard","-o"])` and assert output. Reverse: `xclip -i` some text, assert `BackendEvent::Changed` arrives. In CI (Linux job only): `sudo apt-get install -y xvfb xclip` and run `xvfb-run -a cargo test -p clipsyncd x11 -- --ignored`. Add this as a separate CI step.
- [ ] **Step 3: Run** — `xvfb-run -a cargo test -p clipsyncd x11 -- --ignored` — Expected: PASS on Linux.
- [ ] **Step 4: Commit** — `git commit -am "feat: x11 clipboard backend with lazy selection ownership"`

---

### Task 13: macOS clipboard backend

**Files:**
- Create: `clipsyncd/src/backend_macos.rs`
- Modify: `clipsyncd/src/lib.rs` (`#[cfg(target_os = "macos")] pub mod backend_macos;`)

**Interfaces:**
- Consumes: `ClipboardBackend` contract.
- Produces: `pub struct MacosBackend; impl ClipboardBackend for MacosBackend { ... }`

**Risk note:** second spike-risky task. `NSPasteboard` has no change notification — polling `changeCount` is the sanctioned approach (every 200 ms). Lazy provision uses `NSPasteboardItem` + `NSPasteboardItemDataProvider`.

- [ ] **Step 1: Implementation outline:**
  - Dedicated thread with a CFRunLoop (the data-provider callback needs a runloop; document this in a comment).
  - **Observe copies:** poll `NSPasteboard::generalPasteboard().changeCount()` every 200 ms; on change, if the change was ours (we track our own `changeCount` after writes), skip; else read `stringForType(NSPasteboardTypeString)`, emit `Changed` (UTF-8 bytes).
  - **PlacePromise:** `clearContents()` (records new changeCount as ours), create an `NSPasteboardItem`, `setDataProvider(provider, forTypes: [NSPasteboardTypeString])`, `writeObjects([item])`.
  - **Provider callback** (`pasteboard:item:provideDataForType:`): emit `PasteRequested`, block up to 500 ms for `ServePaste` bytes on a std channel, then `item.setString(_, forType: NSPasteboardTypeString)`. Implement the provider with `objc2::define_class!` (an `NSObject` subclass conforming to `NSPasteboardItemDataProvider`), holding an `std::sync::mpsc::Sender` in an ivar.
  - **ReadCurrent:** `stringForType`. **ClearPromise:** drop the provider and leave the pasteboard as-is (a provider whose item is gone is never called). Do NOT restore the snapshot onto the pasteboard: that would clobber a concurrent local copy. Document this constraint in a comment.
- [ ] **Step 2: Smoke test** (`#[ignore]`, macOS only): place promise + serve, then read back via `Command::new("pbpaste")`; reverse with `pbcopy`. The provider-callback path may not fire under headless CI — gate that assertion behind `std::env::var("CI").is_err()` per spec §5. CI macOS job runs `cargo test -p clipsyncd macos -- --ignored` and tolerates the skip.
- [ ] **Step 3: Run** — `cargo test -p clipsyncd macos -- --ignored` on the Mac — Expected: PASS.
- [ ] **Step 4: Commit** — `git commit -am "feat: macos nspasteboard backend with data-provider promises"`

---

### Task 14: End-to-end integration, packaging, manual checklist

**Files:**
- Create: `clipsyncd/tests/two_daemons.rs`, `packaging/clipsyncd.plist`, `packaging/clipsyncd.service`, `docs/manual-e2e-checklist.md`
- Modify: `README.md`

**Interfaces:**
- Consumes: `DaemonBuilder` (Task 10), `FakeClipboard`, pairing (Task 5/10).

- [ ] **Step 1: Failing integration tests** (spec §5 integration list, over real TCP + real control sockets, `no_mdns`):

```rust
#[tokio::test]
async fn pair_then_copy_paste_both_directions() { /* two daemons, empty rosters; drive pair via control sockets (pair_start on A, pair_join on B using injected addr); then copy A → paste B and copy B → paste A, asserting content */ }

#[tokio::test]
async fn no_content_bytes_cross_before_fetch() { /* copy 1 MiB on A; before any paste on B, assert A's TCP byte counter (expose via DaemonHandle::bytes_sent() test hook) is < 4 KiB — announce + noise overhead only; then paste and assert > 1 MiB */ }

#[tokio::test]
async fn dead_peer_falls_back_to_snapshot_within_budget() { /* copy on A, shutdown A, paste on B with a pre-announce snapshot present; assert served == snapshot and elapsed < 1s */ }

#[tokio::test]
async fn wrong_pairing_code_three_times_aborts_session() { /* pair_start on A; three pair_join attempts with bad codes; fourth attempt with the CORRECT code must fail because the session aborted */ }
```

- [ ] **Step 2: Make them pass** — mostly plumbing test hooks (`bytes_sent` counter in `peers.rs`, attempt counter in the pairing session).

- [ ] **Step 3: Packaging files.**

`packaging/clipsyncd.service`:

```ini
[Unit]
Description=clip-sync clipboard daemon
After=graphical-session.target

[Service]
ExecStart=%h/.local/bin/clipsyncd
Restart=on-failure
RestartSec=2

[Install]
WantedBy=default.target
```

`packaging/clipsyncd.plist` (launchd user agent, `~/Library/LaunchAgents/dev.clipsync.daemon.plist`):

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>dev.clipsync.daemon</string>
  <key>ProgramArguments</key><array><string>/usr/local/bin/clipsyncd</string></array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
</dict></plist>
```

- [ ] **Step 4: `docs/manual-e2e-checklist.md`** — the spec §5 list as literal checkboxes: pairing between the two real machines (code path and wrong-code path), copy/paste both directions, sleep/wake reconnect (close MacBook lid 1 min, wake, sync within 15 s), GNOME Wayland caveat check (`journalctl --user -u clipsyncd`; note whether fetch fires at announce or paste time), `clipsync status` fields after each step, kill -9 daemon → autostart restarts it. `README.md`: build, install, pair quickstart (10 lines).

- [ ] **Step 5: Run everything** — `cargo test --workspace` and both `--ignored` suites on their native platforms — Expected: PASS.

- [ ] **Step 6: Commit** — `git commit -am "test: end-to-end two-daemon suite; chore: packaging and manual checklist"`

---

## Post-plan follow-ups (separate plans)

- Swift menu bar app (thin control-API client; needs the control socket JSON table above and nothing else).
- `ext-data-control` native Wayland backend; tray icon; Windows/mobile clients; relay envelope encryption.
