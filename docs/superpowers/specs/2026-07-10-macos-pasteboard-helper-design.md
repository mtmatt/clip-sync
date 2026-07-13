# macOS Pasteboard Helper Design

## Context

The original macOS backend put `NSPasteboardItemDataProvider` on a dedicated
worker thread. Native registration succeeded, but a cross-process `pbpaste`
request never dispatched the provider callback on that worker run loop. Calling
`NSApplication.sharedApplication` on the worker did not fix dispatch and
conflicts with AppKit's process-main-thread lifecycle.

The backend must retain pull-on-paste behavior: remote clipboard bytes may not
be written eagerly and may cross the network only after a local paste request.

## Decision

`clipsyncd` will self-spawn in a private macOS helper mode. The child enters the
helper before constructing a Tokio runtime, initializes `NSApplication`, and
runs AppKit plus the general pasteboard on the process main thread. This avoids
shipping or locating a second executable while isolating AppKit's lifecycle
from the daemon runtime.

The parent and child use length-prefixed postcard frames over piped stdin and
stdout. Stderr remains available for diagnostics. The protocol is private and
versioned with the binary; parent and helper always come from the same
executable.

## Components

### Parent backend

`MacosBackend` stores the helper executable path. `new()` uses
`std::env::current_exe()`. A documented test constructor accepts the Cargo-built
daemon path for integration tests.

`ClipboardBackend::start` spawns `clipsyncd --macos-pasteboard-helper`, maps
`BackendCmd` values to helper commands, maps helper events back to
`BackendEvent`, and resolves `ReadCurrent` replies. Closing the command channel
terminates the helper. Unexpected helper exit emits `Degraded` and is retried
with bounded backoff while the backend remains alive.

### Helper main thread

The synchronous `main` function checks the exact private helper argument before
creating the Tokio runtime. In helper mode it initializes AppKit and drives the
main run loop in short bounded intervals. It drains ordinary commands and polls
`NSPasteboard.changeCount` every 200 ms.

A dedicated stdin reader thread decodes parent commands. `ServePaste` is routed
directly to the currently blocked provider callback; other commands enter the
main-thread command queue. A dedicated stdout writer serializes helper events,
so the provider and polling code never interleave frame bytes.

### Promise fulfillment

`PlacePromise` clears the pasteboard and writes an `NSPasteboardItem` with an
`NSPasteboardItemDataProvider` for `NSPasteboardTypeString`. The helper retains
the item and provider while the promise is active.

When another process requests the string, the provider emits
`PasteRequested`, installs a one-shot reply sender, and waits at most 500 ms for
`ServePaste`. On success it sets the requested item string. Timeout or channel
failure leaves the item empty and emits `Degraded`; it never blocks AppKit
indefinitely.

`ClearPromise` drops helper-owned provider/item state without restoring a
snapshot, because restoring could overwrite a concurrent local copy.

## Error Handling

Malformed or oversized helper frames terminate that helper instance. The parent
reports a degraded backend and restarts it. Helper frames use the existing 16
MiB maximum, and no clipboard payload larger than that is accepted.

Only one paste fulfillment may be pending. An unexpected `ServePaste` is
discarded and reported as degraded rather than retained for a later request.

## Tests

1. Framing tests round-trip every private command/event and reject oversized
   lengths.
2. A macOS ignored integration test spawns the real daemon binary as helper,
   places a promise, starts `pbpaste`, observes `PasteRequested`, serves bytes,
   and asserts `pbpaste` receives them.
3. The same test writes with `pbcopy` and asserts `Changed` is emitted.
4. A helper-exit test verifies `Degraded` and restart without leaking a child.
5. Workspace tests, formatting, and clippy remain green; Linux continues to
   compile without AppKit code.

