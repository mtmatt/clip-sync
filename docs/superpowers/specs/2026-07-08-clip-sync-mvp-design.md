# clip-sync MVP design

Date: 2026-07-08
Status: approved pending user review
Source requirements: [docs/mvp_goal.md](../../mvp_goal.md)

## Scope of this cycle

The product spec covers five platforms. This design covers the first implementation
cycle only: **macOS + Linux desktop sync**. Windows, Android, and iOS are separate
future cycles that reuse the protocol defined here.

Decisions fixed during brainstorming:

| Question | Decision |
|---|---|
| First platforms | macOS + Linux |
| Sync model | Pull-on-paste (spec §2.2, taken literally) |
| Discovery | mDNS / DNS-SD (`_clipsync._tcp`) |
| Pairing | Short one-time code + SPAKE2, per-device Ed25519 keys |
| Linux environments | Native X11 and GNOME Wayland (via XWayland) |
| Linux status surface | CLI (`clipsync status`); no tray icon in MVP |
| Code organization | One Rust daemon on both platforms; Swift is UI-only |

## 1. Architecture overview

One Rust daemon, `clipsyncd`, runs on every device. It has three faces:

1. **Peer network** — mDNS advertise/browse, persistent encrypted TCP connections
   to paired peers, metadata announcements on copy, content transfer on request.
2. **Clipboard backend** — a trait with two implementations:
   - `X11Backend`: native X11, and GNOME Wayland through XWayland (Mutter bridges
     selections between X11 and Wayland clients).
   - `MacosBackend`: NSPasteboard via the `objc2` crates.
   Each backend can observe local clipboard changes, place a lazy *promise* on the
   clipboard, and serve the promise callback when an application pastes.
3. **Control API** — a Unix domain socket speaking JSON, for local UI clients:
   status queries, enable/disable, pairing start/confirm, event stream.

Two thin UI clients speak the control API and touch neither network nor clipboard:

- `clipsync` — CLI, ships on both platforms; the Linux status surface.
- macOS menu bar app — Swift, status display + enable/disable + pairing dialogs.

### Core data flow (copy on A, paste on B)

1. User copies on device A. A's backend observes the change.
2. A sends `Announce { seq, timestamp, content_hash, size }` to all connected
   peers. A few bytes; no content.
3. B's daemon snapshots B's current clipboard content into memory (the
   fallback if the later fetch fails), then places a promise on B's local
   clipboard.
4. User pastes on B. The OS calls back into B's daemon to fulfill the promise.
5. B sends `Fetch` to A over the already-established encrypted connection,
   receives the content, and serves it to the pasting application.

Content leaves a device only when a paste requests it. This is the privacy
property that motivated pull-on-paste.

**Known caveat (GNOME Wayland):** Mutter's XWayland selection bridging may
materialize the promise when the announcement arrives rather than at paste time.
On that platform the privacy property can degrade to push-like behavior. Native
`ext-data-control` support is a post-MVP improvement.

### Repository layout

Single repo, Cargo workspace:

- `clipsyncd/` — daemon
- `clipsync-cli/` — CLI client
- `clipsync-proto/` — shared message types and wire format
- `macos-app/` — Swift menu bar app
- `docs/` — specs, protocol notes, manual test checklist

## 2. Peer protocol and sync semantics

**Identity.** Each device generates a long-term X25519 keypair on first run —
the same key Noise `IK` authenticates with, so one key serves as identity.
(Amended 2026-07-09 during planning: originally Ed25519, but nothing in the
protocol signs, so a signing key would be dead weight.) The device ID is the
public key hash, displayed as a short fingerprint.

**Transport.** Persistent TCP connections between paired devices, secured with
the Noise protocol, `IK` pattern, using the long-term keys exchanged at pairing
(`snow` crate). Messages are length-prefixed; serialization format (postcard or
CBOR) is decided in the implementation plan and is not load-bearing.

**End-to-end encryption guarantee.** Connections are direct device-to-device;
there is no relay. The Noise channel is therefore end-to-end by construction:
*all* protocol messages — `Announce` metadata, `Fetch`, `FetchReply` content,
`Ping` — travel only inside it, mutually authenticated by pinned device keys.
The only plaintext on the wire is the mDNS advertisement (device name, port),
which is public because discovery is its job.

*Forward-compatibility note:* a future cloud relay (spec §5, 跨網路遠端同步)
must not be able to read content. Clipboard content is carried in a
self-contained encrypted envelope-ready struct inside `FetchReply`, so
message-level encryption can be added for relayed paths without redesigning
the protocol.

**Message types:**

| Message | Fields | Purpose |
|---|---|---|
| `Announce` | `seq, timestamp, content_hash, size` | Sent to all peers on local clipboard change; no content |
| `Fetch` | `seq` | Content pull at paste time |
| `FetchReply` | `seq, content \| gone` | Content, or "superseded since that announce" |
| `Ping` / `Pong` | — | Liveness; feeds connected-device count |

**Ordering.** `seq` is a per-device monotonic counter. "Newest" across devices
is `(timestamp, device_id)` with the announce's timestamp. Clock skew between
desktops on one LAN is acceptable for MVP; vector clocks are the post-MVP
upgrade if it bites. A newer announce replaces any held promise. A local copy
always wins on its own device (the copying app takes clipboard ownership; the
daemon simply stops promising).

**Loop prevention** (spec §4 防止重複同步). Fulfilled remote content is
remembered by hash; when the backend sees the clipboard "change" to content
matching that hash, no announce is sent.

**Enable/disable** stops announcing and drops held promises, but keeps
connections alive.

## 3. Pairing and trust

**Group model.** A sync group is a set of device public keys. Each device
stores its own roster (`known_peers` file). No central authority.

**Pairing flow** (new device N, existing device E):

1. User starts pairing on N (`clipsync pair` or menu bar → "Pair new device").
   N generates a one-time 6-character code, displays it, and advertises a
   pairing-mode flag in its mDNS record for 2 minutes.
2. On E, the user picks N from the discovered-device list and types the code.
3. Both sides run SPAKE2 over the code. The resulting key cannot be
   brute-forced offline; online guessing gets one attempt per try, and pairing
   aborts after 3 failures.
4. Inside the SPAKE2-encrypted channel, N and E exchange long-term public keys
   and device names. E sends the full group roster, so one pairing teaches N
   all members.
5. Both persist the new entries. N then connects to every member over Noise `IK`.

QR-code pairing (spec §2.4) is dropped for this cycle: desktop-to-desktop has
no camera. Code entry covers the need.

**Revocation** (MVP-minimal). `clipsync forget <device>` removes the key
locally and gossips an advisory removal notice. A compromised device cannot be
cryptographically ejected without re-keying the group; this is a stated known
limit.

**Threat model.** Protected: clipboard content and metadata are end-to-end
encrypted between paired devices; passive LAN observers see only mDNS names
and traffic sizes. Not protected: traffic analysis (an observer sees *that* a
copy happened), and a malicious group member — the trust unit is the group,
matching the spec's single-user assumption.

## 4. Error handling and status

**Fetch failure at paste time** (the sharp edge of pull-on-paste). Promise
fulfillment has a 300 ms fetch budget. On timeout or unreachable peer, the
daemon serves the in-memory snapshot taken when the promise was placed — a
paste never blocks indefinitely and never yields empty when local content
existed — and records
the failure for status ("last sync failed: could not reach MacBook"). If the
peer replies `gone`, the daemon serves the newer content if offered, else
falls back the same way.

**Peer lifecycle.** Reconnect with backoff; mDNS re-discovery handles IP
changes (DHCP, sleep/wake). A peer silent for >30 s leaves the "connected"
count but stays in the roster. On wake, devices reconnect and exchange current
`Announce` state so both sides converge without user action.

**Clipboard backend failures.** Lost X11 server, denied pasteboard access:
daemon stays alive, marks the backend degraded, surfaces it in status,
retries. The daemon never exits because of a backend hiccup (spec: 可常駐).

**Daemon restart.** Persisted: device keypair, known peers, config.
Never persisted: clipboard content — nothing written to disk in MVP, as a
privacy rule. After restart, the local clipboard is whatever the OS holds;
sync resumes on the next copy.

**Status fields** (spec §2.5), served over the control API to both UIs:
enabled flag, connected/total peer count, last sync time + direction + peer,
last error if any.

**Operations.** Logging via `tracing` to stderr/journald. The repo ships a
launchd agent plist and a systemd user unit for autostart (spec §2.1).

## 5. Testing

The testing seam is the two trait boundaries — clipboard backend and transport —
so the sync engine runs in-process with fakes.

- **Unit tests** (pure logic): ordering tie-breaks, loop prevention by hash,
  promise replacement on newer announce, enable/disable state, roster
  persistence round-trips.
- **Protocol tests:** SPAKE2 handshake between in-process endpoints, including
  wrong-code and 3-failure-abort paths; Noise session establishment with
  known-answer vectors; golden encode/decode tests to guard wire compatibility.
- **Integration tests:** two full daemons in one test process with a
  `FakeClipboard` backend and real TCP over localhost. Copy on A, paste on B,
  assert content correctness and that no content bytes crossed the wire before
  the fetch. Timeout path: kill A after announce, paste on B, assert fallback
  within budget.
- **Real-backend smoke tests:** X11 against Xvfb on the Linux CI runner; macOS
  pasteboard tests on a macOS runner, skipping promise-callback cases headless
  CI cannot deliver.
- **Manual E2E checklist** (lives in `docs/`): pairing between the two real
  machines, copy/paste in both directions, sleep/wake reconnect, GNOME Wayland
  caveat check, status output. Run before tagging a release.

CI: GitHub Actions, Linux + macOS matrices, `cargo fmt` / `clippy` / `test`.
The Swift app gets a build check only; it is a thin control-API client and the
integration tests carry the behavioral weight.

## Out of scope for this cycle

- Windows, Android, iOS clients (future cycles; same protocol)
- Cloud relay / cross-network sync
- Non-text clipboard formats (images, files)
- Clipboard history
- Tray icon on Linux; native `ext-data-control` Wayland backend
- Cryptographic group re-keying on revocation
