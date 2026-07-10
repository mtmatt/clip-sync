//! Sans-IO sync engine: the pull-on-paste state machine.
//!
//! This module contains no clocks, no sockets, no clipboard access. It is a
//! pure function of (state, event) -> (state, actions). The caller (the
//! daemon's async runtime) is responsible for wiring real time, real network
//! messages, and the real clipboard backend to this state machine.

use clipsync_proto::{DeviceId, Message};
use std::collections::VecDeque;

/// How many recent fulfillment hashes to remember for loop prevention.
/// Multiple slots are needed because back-to-back fulfillments can outrun the
/// backend's `Changed` echoes: fulfill A, then fulfill B before the Changed(A)
/// echo is delivered — both echoes must still be recognized and suppressed.
const FULFILLED_RING_CAPACITY: usize = 8;

/// A remote peer's clipboard announcement, decoded from `Message::Announce`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnnounceData {
    pub seq: u64,
    pub timestamp_ms: u64,
    pub content_hash: [u8; 32],
    pub size: u64,
}

/// Side effects the engine wants performed. The caller executes these against
/// the network and the clipboard backend.
#[derive(Debug, PartialEq)]
pub enum Action {
    /// Broadcast this message to all connected peers.
    Broadcast(Message),
    /// Ask the clipboard backend to place a lazy-render promise.
    PlacePromise,
    /// Ask the clipboard backend to drop any promise it's holding.
    ClearPromise,
    /// Fetch the full content for `seq` from `peer`.
    Fetch { peer: DeviceId, seq: u64 },
    /// Fulfill the clipboard backend's pending paste request with this content.
    ServePaste(Vec<u8>),
}

/// The pull-on-paste sync state machine.
///
/// State:
/// - `enabled`: sync on/off; when off, no announces go out and no promises
///   are placed.
/// - `my_seq`: monotonically increasing sequence number for content this
///   device has announced.
/// - `current`: the `(seq, content)` this device last announced, served to
///   peers that `Fetch` us.
/// - `promised`: the `(peer, announce)` of the remote content we're currently
///   holding a promise for, if any. The "incumbent" for newest-wins
///   comparisons.
/// - `snapshot`: this device's own clipboard content at the moment the
///   current promise was placed, served if the fetch times out or the peer
///   is gone with nothing to offer.
/// - `pending_paste`: whether the backend has an outstanding paste request
///   waiting on a `Fetch` we issued.
/// - `fulfilled_hashes`: hashes of content recently served via `ServePaste`,
///   so we can suppress the local "change" notification each fulfillment
///   causes (loop prevention). A small ring rather than a single slot, so a
///   delayed echo survives a second fulfillment happening before it arrives;
///   each entry suppresses exactly one echo.
pub struct Engine {
    enabled: bool,
    my_seq: u64,
    current: Option<(u64, Vec<u8>)>,
    promised: Option<(DeviceId, AnnounceData)>,
    snapshot: Option<Vec<u8>>,
    pending_paste: bool,
    fulfilled_hashes: VecDeque<[u8; 32]>,
}

impl Engine {
    /// Creates a new engine for device `me`. Starts enabled.
    pub fn new(_me: DeviceId) -> Self {
        Engine {
            enabled: true,
            my_seq: 0,
            current: None,
            promised: None,
            snapshot: None,
            pending_paste: false,
            fulfilled_hashes: VecDeque::with_capacity(FULFILLED_RING_CAPACITY),
        }
    }

    /// Enables or disables sync. Disabling clears any held promise.
    pub fn set_enabled(&mut self, on: bool) -> Vec<Action> {
        self.enabled = on;
        if !on {
            self.fulfilled_hashes.clear();
        }
        if !on && self.promised.take().is_some() {
            self.snapshot = None;
            self.pending_paste = false;
            vec![Action::ClearPromise]
        } else {
            vec![]
        }
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// The user copied `content` locally at `now_ms`.
    pub fn on_local_copy(&mut self, content: Vec<u8>, now_ms: u64) -> Vec<Action> {
        if !self.enabled {
            return vec![];
        }
        let hash = *blake3::hash(&content).as_bytes();
        if let Some(index) = self
            .fulfilled_hashes
            .iter()
            .position(|fulfilled| *fulfilled == hash)
        {
            // This is the clipboard "change" caused by our own ServePaste
            // resolving; suppress the reannounce exactly once.
            self.fulfilled_hashes.remove(index);
            return vec![];
        }
        // A real local copy supersedes any remote promise we were holding.
        self.promised = None;
        self.snapshot = None;
        self.pending_paste = false;
        self.my_seq += 1;
        let size = content.len() as u64;
        self.current = Some((self.my_seq, content));
        vec![Action::Broadcast(Message::Announce {
            seq: self.my_seq,
            timestamp_ms: now_ms,
            content_hash: hash,
            size,
        })]
    }

    /// A peer announced new clipboard content. `local_snapshot` is this
    /// device's own current clipboard content, captured at promise placement
    /// time, to fall back on if the fetch fails.
    pub fn on_remote_announce(
        &mut self,
        peer: DeviceId,
        ann: AnnounceData,
        local_snapshot: Option<Vec<u8>>,
    ) -> Vec<Action> {
        if !self.enabled {
            return vec![];
        }
        let is_newer = match &self.promised {
            None => true,
            Some((cur_peer, cur_ann)) => {
                (ann.timestamp_ms, peer) > (cur_ann.timestamp_ms, *cur_peer)
            }
        };
        if !is_newer {
            return vec![];
        }
        self.promised = Some((peer, ann));
        self.snapshot = local_snapshot;
        self.pending_paste = false;
        vec![Action::PlacePromise]
    }

    /// The clipboard backend reports an app is pasting from our promise.
    pub fn on_paste_request(&mut self) -> Vec<Action> {
        match &self.promised {
            Some((peer, ann)) => {
                self.pending_paste = true;
                vec![Action::Fetch {
                    peer: *peer,
                    seq: ann.seq,
                }]
            }
            None => vec![],
        }
    }

    /// A peer sent us `Fetch { seq }`. Build the reply.
    pub fn on_fetch(&self, _seq: u64) -> Message {
        match &self.current {
            Some((seq, content)) => Message::FetchReply {
                seq: *seq,
                content: Some(content.clone()),
            },
            None => Message::FetchReply {
                seq: self.my_seq,
                content: None,
            },
        }
    }

    /// A peer replied to our `Fetch` with `content` for `seq`.
    pub fn on_fetch_reply(&mut self, seq: u64, content: Option<Vec<u8>>) -> Vec<Action> {
        if !self.pending_paste {
            return vec![];
        }
        let Some((_, ann)) = &self.promised else {
            return vec![];
        };
        if ann.seq != seq {
            return vec![];
        }
        let serve_content = match content.or_else(|| self.snapshot.clone()) {
            Some(c) => c,
            None => {
                self.promised = None;
                self.snapshot = None;
                self.pending_paste = false;
                return vec![];
            }
        };
        self.fulfill(serve_content)
    }

    /// Our outstanding `Fetch` timed out.
    pub fn on_fetch_timeout(&mut self) -> Vec<Action> {
        if !self.pending_paste {
            return vec![];
        }
        match self.snapshot.take() {
            Some(s) => self.fulfill(s),
            None => {
                self.promised = None;
                self.pending_paste = false;
                vec![]
            }
        }
    }

    /// Serve `content` to the pending paste, clear promise state, and arm
    /// loop-prevention for the local "change" event that follows.
    fn fulfill(&mut self, content: Vec<u8>) -> Vec<Action> {
        if self.fulfilled_hashes.len() == FULFILLED_RING_CAPACITY {
            self.fulfilled_hashes.pop_front();
        }
        self.fulfilled_hashes
            .push_back(*blake3::hash(&content).as_bytes());
        self.promised = None;
        self.snapshot = None;
        self.pending_paste = false;
        vec![Action::ServePaste(content)]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ann(seq: u64, ts: u64, hash: u8) -> AnnounceData {
        AnnounceData {
            seq,
            timestamp_ms: ts,
            content_hash: [hash; 32],
            size: 1,
        }
    }

    #[test]
    fn local_copy_broadcasts_announce_with_hash() {
        let mut e = Engine::new([0; 32]);
        let acts = e.on_local_copy(b"hi".to_vec(), 1000);
        match &acts[..] {
            [Action::Broadcast(Message::Announce {
                seq: 1,
                timestamp_ms: 1000,
                content_hash,
                size: 2,
            })] => assert_eq!(*content_hash, *blake3::hash(b"hi").as_bytes()),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn remote_announce_places_promise_and_paste_fetches() {
        let mut e = Engine::new([0; 32]);
        let acts = e.on_remote_announce([5; 32], ann(3, 2000, 7), Some(b"old".to_vec()));
        assert_eq!(acts, vec![Action::PlacePromise]);
        assert_eq!(
            e.on_paste_request(),
            vec![Action::Fetch {
                peer: [5; 32],
                seq: 3
            }]
        );
        assert_eq!(
            e.on_fetch_reply(3, Some(b"new".to_vec())),
            vec![Action::ServePaste(b"new".to_vec())]
        );
    }

    #[test]
    fn newer_announce_replaces_promise_older_is_ignored() {
        let mut e = Engine::new([0; 32]);
        e.on_remote_announce([5; 32], ann(3, 2000, 7), None);
        assert_eq!(
            e.on_remote_announce([6; 32], ann(1, 3000, 8), None),
            vec![Action::PlacePromise]
        );
        assert_eq!(e.on_remote_announce([7; 32], ann(9, 1000, 9), None), vec![]); // older timestamp: ignored
        assert_eq!(
            e.on_paste_request(),
            vec![Action::Fetch {
                peer: [6; 32],
                seq: 1
            }]
        );
    }

    #[test]
    fn timestamp_tie_breaks_by_device_id() {
        let mut e = Engine::new([0; 32]);
        e.on_remote_announce([5; 32], ann(1, 2000, 7), None);
        assert_eq!(
            e.on_remote_announce([6; 32], ann(1, 2000, 8), None),
            vec![Action::PlacePromise]
        ); // higher id wins
        assert_eq!(e.on_remote_announce([4; 32], ann(1, 2000, 9), None), vec![]);
    }

    #[test]
    fn fetch_timeout_serves_snapshot() {
        let mut e = Engine::new([0; 32]);
        e.on_remote_announce([5; 32], ann(3, 2000, 7), Some(b"snapshot".to_vec()));
        e.on_paste_request();
        assert_eq!(
            e.on_fetch_timeout(),
            vec![Action::ServePaste(b"snapshot".to_vec())]
        );
    }

    #[test]
    fn gone_reply_with_no_content_serves_snapshot() {
        let mut e = Engine::new([0; 32]);
        e.on_remote_announce([5; 32], ann(3, 2000, 7), Some(b"snapshot".to_vec()));
        e.on_paste_request();
        assert_eq!(
            e.on_fetch_reply(3, None),
            vec![Action::ServePaste(b"snapshot".to_vec())]
        );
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
        assert_eq!(
            e.on_fetch(1),
            Message::FetchReply {
                seq: 1,
                content: Some(b"mine".to_vec())
            }
        );
        e.on_local_copy(b"newer".to_vec(), 2000); // seq 2
                                                  // stale seq: reply with CURRENT content and current seq (spec: "serves newer content if offered")
        assert_eq!(
            e.on_fetch(1),
            Message::FetchReply {
                seq: 2,
                content: Some(b"newer".to_vec())
            }
        );
    }

    #[test]
    fn back_to_back_fulfillments_suppress_both_delayed_echoes() {
        let mut e = Engine::new([0; 32]);
        // Fulfill promise A.
        e.on_remote_announce([5; 32], ann(3, 2000, 7), None);
        e.on_paste_request();
        e.on_fetch_reply(3, Some(b"content-A".to_vec()));
        // Before the backend delivers the Changed(A) echo, a newer announce B
        // is placed and fulfilled as well.
        e.on_remote_announce([6; 32], ann(4, 3000, 8), None);
        e.on_paste_request();
        e.on_fetch_reply(4, Some(b"content-B".to_vec()));
        // The delayed Changed(A) echo must still be suppressed...
        assert_eq!(e.on_local_copy(b"content-A".to_vec(), 5000), vec![]);
        // ...as is the Changed(B) echo...
        assert_eq!(e.on_local_copy(b"content-B".to_vec(), 5001), vec![]);
        // ...but a genuinely new copy still announces.
        assert_eq!(e.on_local_copy(b"fresh".to_vec(), 6000).len(), 1);
    }

    #[test]
    fn disable_reenable_clears_loop_prevention_markers() {
        let mut e = Engine::new([0; 32]);
        // Fulfill promise A, arming the loop-prevention marker.
        e.on_remote_announce([5; 32], ann(3, 2000, 7), None);
        e.on_paste_request();
        e.on_fetch_reply(3, Some(b"content-A".to_vec()));
        e.set_enabled(false);
        e.set_enabled(true);
        // The stale marker must not suppress a genuine copy of the same bytes.
        assert_eq!(e.on_local_copy(b"content-A".to_vec(), 5000).len(), 1);
    }

    #[test]
    fn disable_clears_promise_and_stops_announcing() {
        let mut e = Engine::new([0; 32]);
        e.on_remote_announce([5; 32], ann(3, 2000, 7), None);
        assert_eq!(e.set_enabled(false), vec![Action::ClearPromise]);
        assert_eq!(e.on_local_copy(b"x".to_vec(), 1000), vec![]);
        assert_eq!(e.on_remote_announce([5; 32], ann(4, 3000, 8), None), vec![]);
    }
}
