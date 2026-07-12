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
const FULFILLMENT_MARKER_TTL_MS: u64 = 5_000;

/// A remote peer's clipboard announcement, decoded from `Message::Announce`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnnounceData {
    pub seq: u64,
    pub timestamp_ms: u64,
    pub content_hash: [u8; 32],
    pub size: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteAnnounceDisposition {
    Ignore,
    CaptureSnapshot,
    ReuseSnapshot,
}

#[derive(Clone)]
struct LocalContent {
    announcement: AnnounceData,
    content: Vec<u8>,
}

#[derive(Clone, Copy)]
struct PendingPaste {
    generation: u64,
    peer: DeviceId,
    requested_seq: u64,
}

struct FulfillmentMarker {
    hash: [u8; 32],
    expires_at_ms: u64,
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
    me: DeviceId,
    enabled: bool,
    my_seq: u64,
    current: Option<LocalContent>,
    winner: Option<(u64, DeviceId, u64)>,
    promised: Option<(DeviceId, AnnounceData)>,
    queued_promise: Option<(DeviceId, AnnounceData)>,
    snapshot: Option<Vec<u8>>,
    snapshot_captured: bool,
    pending_paste: Option<PendingPaste>,
    next_fetch_generation: u64,
    fulfilled_hashes: VecDeque<FulfillmentMarker>,
}

impl Engine {
    /// Creates a new engine for device `me`. Starts enabled.
    pub fn new(me: DeviceId) -> Self {
        Engine {
            me,
            enabled: true,
            my_seq: 0,
            current: None,
            winner: None,
            promised: None,
            queued_promise: None,
            snapshot: None,
            snapshot_captured: false,
            pending_paste: None,
            next_fetch_generation: 0,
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
            self.queued_promise = None;
            self.snapshot = None;
            self.snapshot_captured = false;
            self.pending_paste = None;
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
        if !self.enabled || clipsync_proto::validate_content_len(content.len()).is_err() {
            self.record_unretained_local_ownership(now_ms);
            return vec![];
        }
        let hash = *blake3::hash(&content).as_bytes();
        self.fulfilled_hashes
            .retain(|marker| now_ms < marker.expires_at_ms);
        if let Some(index) = self
            .fulfilled_hashes
            .iter()
            .position(|fulfilled| fulfilled.hash == hash)
        {
            // This is the clipboard "change" caused by our own ServePaste
            // resolving; suppress the reannounce exactly once.
            self.fulfilled_hashes.remove(index);
            return vec![];
        }
        // A real local copy supersedes any remote promise we were holding.
        self.promised = None;
        self.queued_promise = None;
        self.snapshot = None;
        self.snapshot_captured = false;
        self.pending_paste = None;
        self.my_seq += 1;
        let size = content.len() as u64;
        let announcement = AnnounceData {
            seq: self.my_seq,
            timestamp_ms: now_ms,
            content_hash: hash,
            size,
        };
        self.winner = Some((now_ms, self.me, self.my_seq));
        self.current = Some(LocalContent {
            announcement: announcement.clone(),
            content,
        });
        vec![Action::Broadcast(announcement.into_message())]
    }

    fn record_unretained_local_ownership(&mut self, now_ms: u64) {
        self.promised = None;
        self.queued_promise = None;
        self.snapshot = None;
        self.snapshot_captured = false;
        self.pending_paste = None;
        self.current = None;
        self.my_seq = self.my_seq.wrapping_add(1);
        self.winner = Some((now_ms, self.me, self.my_seq));
        self.fulfilled_hashes.clear();
    }

    pub fn remote_announce_disposition(
        &self,
        peer: DeviceId,
        ann: &AnnounceData,
    ) -> RemoteAnnounceDisposition {
        if !self.enabled
            || ann.size > clipsync_proto::MAX_CONTENT_BYTES as u64
            || self
                .winner
                .is_some_and(|winner| (ann.timestamp_ms, peer, ann.seq) <= winner)
        {
            return RemoteAnnounceDisposition::Ignore;
        }
        if self.snapshot_captured {
            RemoteAnnounceDisposition::ReuseSnapshot
        } else {
            RemoteAnnounceDisposition::CaptureSnapshot
        }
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
        let disposition = self.remote_announce_disposition(peer, &ann);
        if disposition == RemoteAnnounceDisposition::Ignore {
            return vec![];
        }
        self.winner = Some((ann.timestamp_ms, peer, ann.seq));
        if disposition == RemoteAnnounceDisposition::CaptureSnapshot {
            self.snapshot = local_snapshot;
            self.snapshot_captured = true;
        }
        if self.pending_paste.is_some() {
            self.queued_promise = Some((peer, ann));
            return vec![];
        }
        self.promised = Some((peer, ann));
        vec![Action::PlacePromise]
    }

    /// The clipboard backend reports an app is pasting from our promise.
    pub fn on_paste_request(&mut self) -> Vec<Action> {
        if self.pending_paste.is_some() {
            return vec![];
        }
        match &self.promised {
            Some((peer, ann)) => {
                self.next_fetch_generation = self.next_fetch_generation.wrapping_add(1);
                self.pending_paste = Some(PendingPaste {
                    generation: self.next_fetch_generation,
                    peer: *peer,
                    requested_seq: ann.seq,
                });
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
        if !self.enabled {
            return Message::FetchReply {
                seq: self.my_seq,
                content: None,
            };
        }
        match &self.current {
            Some(current) => Message::FetchReply {
                seq: current.announcement.seq,
                content: Some(current.content.clone()),
            },
            None => Message::FetchReply {
                seq: self.my_seq,
                content: None,
            },
        }
    }

    /// A peer replied to our `Fetch` with `content` for `seq`.
    pub fn on_fetch_reply(&mut self, seq: u64, content: Option<Vec<u8>>) -> Vec<Action> {
        let Some(pending) = self.pending_paste else {
            return Vec::new();
        };
        let now_ms = self.winner.map(|winner| winner.0).unwrap_or_default();
        self.on_fetch_reply_from(pending.peer, seq, content, now_ms)
    }

    pub fn on_fetch_reply_from(
        &mut self,
        peer: DeviceId,
        seq: u64,
        content: Option<Vec<u8>>,
        now_ms: u64,
    ) -> Vec<Action> {
        let Some(pending) = self.pending_paste else {
            return vec![];
        };
        if pending.peer != peer || seq < pending.requested_seq {
            return vec![];
        }
        let content =
            content.filter(|value| clipsync_proto::validate_content_len(value.len()).is_ok());
        if content.is_some()
            && self
                .queued_promise
                .as_ref()
                .is_some_and(|(queued_peer, queued)| *queued_peer == peer && queued.seq <= seq)
        {
            self.queued_promise = None;
        }
        let used_remote_content = content.is_some();
        let fallback = self
            .snapshot_captured
            .then(|| self.snapshot.clone().unwrap_or_default());
        let serve_content = match content.or(fallback) {
            Some(c) => c,
            None => {
                self.promised = None;
                self.queued_promise = None;
                self.snapshot = None;
                self.snapshot_captured = false;
                self.pending_paste = None;
                return vec![];
            }
        };
        self.fulfill(serve_content, now_ms, used_remote_content)
    }

    /// Our outstanding `Fetch` timed out.
    pub fn on_fetch_timeout(&mut self) -> Vec<Action> {
        let Some(pending) = self.pending_paste else {
            return Vec::new();
        };
        let now_ms = self.winner.map(|winner| winner.0).unwrap_or_default();
        self.on_fetch_timeout_for(pending.generation, now_ms)
    }

    pub fn pending_fetch_generation(&self) -> Option<u64> {
        self.pending_paste.map(|pending| pending.generation)
    }

    pub fn on_fetch_timeout_for(&mut self, generation: u64, now_ms: u64) -> Vec<Action> {
        if self
            .pending_paste
            .is_none_or(|pending| pending.generation != generation)
        {
            return vec![];
        }
        if self.snapshot_captured {
            self.fulfill(self.snapshot.clone().unwrap_or_default(), now_ms, false)
        } else {
            self.promised = None;
            self.queued_promise = None;
            self.pending_paste = None;
            self.snapshot_captured = false;
            vec![]
        }
    }

    pub fn current_announcement(&self) -> Option<Message> {
        if !self.enabled {
            return None;
        }
        self.current
            .as_ref()
            .map(|current| current.announcement.clone().into_message())
    }

    /// Serve `content` to the pending paste, clear promise state, and arm
    /// loop-prevention for the local "change" event that follows.
    fn fulfill(&mut self, content: Vec<u8>, now_ms: u64, remote_content: bool) -> Vec<Action> {
        if self.fulfilled_hashes.len() == FULFILLED_RING_CAPACITY {
            self.fulfilled_hashes.pop_front();
        }
        self.fulfilled_hashes.push_back(FulfillmentMarker {
            hash: *blake3::hash(&content).as_bytes(),
            expires_at_ms: now_ms.saturating_add(FULFILLMENT_MARKER_TTL_MS),
        });
        if remote_content {
            self.current = None;
        }
        self.pending_paste = None;
        let mut actions = vec![Action::ServePaste(content)];
        if let Some(next) = self.queued_promise.take() {
            self.promised = Some(next);
            actions.push(Action::PlacePromise);
        } else {
            self.promised = None;
            self.snapshot = None;
            self.snapshot_captured = false;
        }
        actions
    }
}

impl AnnounceData {
    fn into_message(self) -> Message {
        Message::Announce {
            seq: self.seq,
            timestamp_ms: self.timestamp_ms,
            content_hash: self.content_hash,
            size: self.size,
        }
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

    #[test]
    fn replacement_reuses_original_snapshot_without_materializing_owned_promise() {
        let mut e = Engine::new([0; 32]);
        assert_eq!(
            e.remote_announce_disposition([5; 32], &ann(1, 1000, 1)),
            RemoteAnnounceDisposition::CaptureSnapshot
        );
        e.on_remote_announce([5; 32], ann(1, 1000, 1), Some(b"original".to_vec()));

        assert_eq!(
            e.remote_announce_disposition([6; 32], &ann(1, 2000, 2)),
            RemoteAnnounceDisposition::ReuseSnapshot
        );
        e.on_remote_announce([6; 32], ann(1, 2000, 2), None);
        e.on_paste_request();

        assert_eq!(
            e.on_fetch_timeout_for(e.pending_fetch_generation().unwrap(), 2500),
            vec![Action::ServePaste(b"original".to_vec())]
        );
    }

    #[test]
    fn global_winner_rejects_stale_remote_after_local_copy_and_fulfillment() {
        let me = [9; 32];
        let mut e = Engine::new(me);
        e.on_local_copy(b"local".to_vec(), 3000);
        assert_eq!(
            e.remote_announce_disposition([5; 32], &ann(20, 2000, 1)),
            RemoteAnnounceDisposition::Ignore
        );

        e.on_remote_announce([5; 32], ann(21, 4000, 2), Some(b"local".to_vec()));
        e.on_paste_request();
        e.on_fetch_reply_from([5; 32], 21, Some(b"remote".to_vec()), 4100);
        assert_eq!(
            e.remote_announce_disposition([5; 32], &ann(21, 4000, 2)),
            RemoteAnnounceDisposition::Ignore
        );
    }

    #[test]
    fn winner_order_uses_sequence_after_timestamp_and_device() {
        let mut e = Engine::new([0; 32]);
        e.on_remote_announce([5; 32], ann(2, 1000, 1), Some(b"fallback".to_vec()));
        assert_eq!(
            e.remote_announce_disposition([5; 32], &ann(1, 1000, 2)),
            RemoteAnnounceDisposition::Ignore
        );
        assert_eq!(
            e.remote_announce_disposition([5; 32], &ann(3, 1000, 3)),
            RemoteAnnounceDisposition::ReuseSnapshot
        );
    }

    #[test]
    fn stale_timeout_and_wrong_peer_reply_cannot_fulfill_new_paste() {
        let mut e = Engine::new([0; 32]);
        e.on_remote_announce([5; 32], ann(1, 1000, 1), Some(b"fallback".to_vec()));
        e.on_paste_request();
        let first = e.pending_fetch_generation().unwrap();
        assert_eq!(
            e.on_fetch_reply_from([6; 32], 1, Some(b"wrong".to_vec()), 1100),
            vec![]
        );
        assert_eq!(
            e.on_fetch_timeout_for(first, 1300),
            vec![Action::ServePaste(b"fallback".to_vec())]
        );

        e.on_remote_announce([5; 32], ann(2, 2000, 2), Some(b"fallback".to_vec()));
        e.on_paste_request();
        assert_ne!(e.pending_fetch_generation().unwrap(), first);
        assert_eq!(e.on_fetch_timeout_for(first, 2300), vec![]);
    }

    #[test]
    fn newer_reply_from_requested_peer_satisfies_stale_sequence_fetch() {
        let mut e = Engine::new([0; 32]);
        e.on_remote_announce([5; 32], ann(1, 1000, 1), Some(b"fallback".to_vec()));
        e.on_paste_request();
        assert_eq!(
            e.on_fetch_reply_from([5; 32], 2, Some(b"newer".to_vec()), 1100),
            vec![Action::ServePaste(b"newer".to_vec())]
        );
    }

    #[test]
    fn announcement_during_fetch_is_queued_for_next_paste() {
        let mut e = Engine::new([0; 32]);
        e.on_remote_announce([5; 32], ann(1, 1000, 1), Some(b"fallback".to_vec()));
        e.on_paste_request();
        assert_eq!(e.on_remote_announce([6; 32], ann(1, 2000, 2), None), vec![]);
        assert_eq!(
            e.on_fetch_reply_from([5; 32], 1, Some(b"first".to_vec()), 2100),
            vec![Action::ServePaste(b"first".to_vec()), Action::PlacePromise]
        );
        assert_eq!(
            e.on_paste_request(),
            vec![Action::Fetch {
                peer: [6; 32],
                seq: 1
            }]
        );
    }

    #[test]
    fn fulfillment_marker_expires_before_identical_genuine_copy() {
        let mut e = Engine::new([0; 32]);
        e.on_remote_announce([5; 32], ann(1, 1000, 1), None);
        e.on_paste_request();
        e.on_fetch_reply_from([5; 32], 1, Some(b"same".to_vec()), 1100);
        assert_eq!(e.on_local_copy(b"same".to_vec(), 10_000).len(), 1);
    }

    #[test]
    fn connected_peer_can_receive_current_announcement_metadata() {
        let mut e = Engine::new([0; 32]);
        let [Action::Broadcast(expected)] = &e.on_local_copy(b"current".to_vec(), 1234)[..] else {
            panic!("expected one announcement")
        };
        assert_eq!(e.current_announcement(), Some(expected.clone()));
    }

    #[test]
    fn oversized_local_content_is_not_announced_or_retained() {
        let mut e = Engine::new([0; 32]);
        assert_eq!(
            e.on_local_copy(vec![0; clipsync_proto::MAX_CONTENT_BYTES + 1], 1000),
            vec![]
        );
        assert_eq!(e.current_announcement(), None);
    }

    #[test]
    fn oversized_remote_announcement_does_not_place_unfulfillable_promise() {
        let mut e = Engine::new([0; 32]);
        let oversized = AnnounceData {
            seq: 1,
            timestamp_ms: 1000,
            content_hash: [1; 32],
            size: clipsync_proto::MAX_CONTENT_BYTES as u64 + 1,
        };
        assert_eq!(
            e.remote_announce_disposition([5; 32], &oversized),
            RemoteAnnounceDisposition::Ignore
        );
        assert_eq!(
            e.on_remote_announce([5; 32], oversized, Some(b"fallback".to_vec())),
            vec![]
        );
    }

    #[test]
    fn remote_fulfillment_revokes_superseded_local_fetch_content() {
        let mut e = Engine::new([0; 32]);
        e.on_local_copy(b"old-local".to_vec(), 1000);
        e.on_remote_announce([5; 32], ann(7, 2000, 1), Some(b"old-local".to_vec()));
        e.on_paste_request();
        e.on_fetch_reply_from([5; 32], 7, Some(b"remote".to_vec()), 2100);

        assert_eq!(e.current_announcement(), None);
        assert_eq!(
            e.on_fetch(1),
            Message::FetchReply {
                seq: 1,
                content: None
            }
        );
    }

    #[test]
    fn captured_empty_snapshot_is_reused_during_pending_paste_replacement() {
        let mut e = Engine::new([0; 32]);
        assert_eq!(
            e.remote_announce_disposition([5; 32], &ann(1, 1000, 1)),
            RemoteAnnounceDisposition::CaptureSnapshot
        );
        e.on_remote_announce([5; 32], ann(1, 1000, 1), None);
        e.on_paste_request();

        assert_eq!(
            e.remote_announce_disposition([6; 32], &ann(1, 2000, 2)),
            RemoteAnnounceDisposition::ReuseSnapshot
        );
        assert_eq!(e.on_remote_announce([6; 32], ann(1, 2000, 2), None), vec![]);
        let generation = e.pending_fetch_generation().unwrap();
        assert_eq!(
            e.on_fetch_timeout_for(generation, 2300),
            vec![Action::ServePaste(Vec::new()), Action::PlacePromise]
        );
        assert_eq!(
            e.on_paste_request(),
            vec![Action::Fetch {
                peer: [6; 32],
                seq: 1
            }]
        );
    }

    #[test]
    fn disabled_engine_neither_announces_on_reconnect_nor_serves_fetch() {
        let mut e = Engine::new([0; 32]);
        e.on_local_copy(b"retained".to_vec(), 1000);
        e.set_enabled(false);

        assert_eq!(e.current_announcement(), None);
        assert_eq!(
            e.on_fetch(1),
            Message::FetchReply {
                seq: 1,
                content: None
            }
        );
    }

    #[test]
    fn oversized_copy_revokes_prior_content_promise_and_pending_fetch() {
        let me = [9; 32];
        let mut e = Engine::new(me);
        e.on_local_copy(b"old-local".to_vec(), 1000);
        e.on_remote_announce([5; 32], ann(7, 2000, 1), Some(b"old-local".to_vec()));
        e.on_paste_request();
        let pending = e.pending_fetch_generation().unwrap();

        assert_eq!(
            e.on_local_copy(vec![0; clipsync_proto::MAX_CONTENT_BYTES + 1], 3000),
            vec![]
        );
        assert_eq!(e.current_announcement(), None);
        assert_eq!(e.pending_fetch_generation(), None);
        assert_eq!(e.on_fetch_timeout_for(pending, 3300), vec![]);
        assert_eq!(
            e.on_fetch(1),
            Message::FetchReply {
                seq: 2,
                content: None
            }
        );
        assert_eq!(
            e.remote_announce_disposition([8; 32], &ann(99, 2500, 3)),
            RemoteAnnounceDisposition::Ignore
        );
    }

    #[test]
    fn disabled_local_copy_revokes_stale_content_without_retaining_new_bytes() {
        let mut e = Engine::new([9; 32]);
        e.on_local_copy(b"old".to_vec(), 1000);
        e.on_remote_announce([5; 32], ann(7, 2000, 1), Some(b"old".to_vec()));
        e.on_paste_request();
        let pending = e.pending_fetch_generation().unwrap();
        e.set_enabled(false);

        assert_eq!(
            e.on_local_copy(b"private-while-disabled".to_vec(), 3000),
            vec![]
        );
        e.set_enabled(true);

        assert_eq!(e.current_announcement(), None);
        assert_eq!(e.pending_fetch_generation(), None);
        assert_eq!(e.on_fetch_timeout_for(pending, 3300), vec![]);
        assert_eq!(
            e.on_fetch(1),
            Message::FetchReply {
                seq: 2,
                content: None
            }
        );
        assert_eq!(
            e.remote_announce_disposition([8; 32], &ann(99, 2500, 2)),
            RemoteAnnounceDisposition::Ignore
        );
    }

    #[test]
    fn oversized_disabled_copy_has_the_same_revocation_semantics() {
        let mut e = Engine::new([9; 32]);
        e.on_local_copy(b"old".to_vec(), 1000);
        e.set_enabled(false);
        e.on_local_copy(vec![0; clipsync_proto::MAX_CONTENT_BYTES + 1], 3000);
        e.set_enabled(true);

        assert_eq!(e.current_announcement(), None);
        assert_eq!(
            e.on_fetch(1),
            Message::FetchReply {
                seq: 2,
                content: None
            }
        );
    }
}
