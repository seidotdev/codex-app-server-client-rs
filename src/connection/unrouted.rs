//! Bounded `UnroutedBuckets` keyed by real `threadId`, with TTL and `InitialFramesLost` tracking.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use tokio::time::Instant;

use super::actor::InboundFrame;

/// Most frames held across all buckets (spec §6.2).
const MAX_FRAMES: usize = 2_000;
/// Most bytes held across all buckets (spec §6.2).
const MAX_BYTES: usize = 16 * 1024 * 1024;
/// How long an unclaimed bucket lives once no open is pending (spec §6.2).
const TTL: Duration = Duration::from_secs(30);
/// Most threads remembered as lost; past it every claim counts as lost until opens settle.
const MAX_LOST_THREADS: usize = 4_096;

/// Frames for threads nobody owns yet, such as `thread/started` read before the `thread/start`
/// reply, or a subagent's frames read before the item that announces it.
// Ported from Orca src/main/codex/app-server/shared-servers/codex-shared-server-unrouted.ts, plus the byte cap.
#[derive(Default)]
pub(crate) struct UnroutedBuckets {
    buckets: HashMap<String, Bucket>,
    /// Bucket creation order, keyed by each bucket's first `wire_seq`: the oldest goes first.
    order: BTreeMap<u64, String>,
    frames: usize,
    bytes: usize,
    /// Threads whose frames were evicted while an open was pending.
    lost: HashSet<String>,
    lost_unknown: bool,
    /// Server requests whose bucket was dropped; each is still owed an answer.
    orphans: Vec<InboundFrame>,
}

struct Bucket {
    frames: Vec<InboundFrame>,
    first_seq: u64,
    since: Instant,
}

impl UnroutedBuckets {
    /// Holds `frame` for `thread_id`, then evicts whole buckets, oldest first, past the caps.
    /// An eviction while an open is pending marks the thread lost.
    pub(crate) fn hold(&mut self, thread_id: &str, frame: InboundFrame, opens_pending: bool) {
        self.frames += 1;
        self.bytes += frame.byte_len;
        let bucket = self.buckets.entry(thread_id.to_owned()).or_insert_with(|| {
            self.order.insert(frame.wire_seq, thread_id.to_owned());
            Bucket {
                frames: Vec::new(),
                first_seq: frame.wire_seq,
                since: Instant::now(),
            }
        });
        bucket.frames.push(frame);
        while self.frames > MAX_FRAMES || self.bytes > MAX_BYTES {
            let Some((_, oldest)) = self.order.first_key_value() else {
                break;
            };
            let oldest = oldest.clone();
            self.discard(&oldest);
            tracing::debug!(thread_id = %oldest, "unrouted codex frames evicted");
            if opens_pending {
                if self.lost.len() < MAX_LOST_THREADS {
                    self.lost.insert(oldest);
                } else {
                    self.lost_unknown = true;
                }
            }
        }
    }

    /// The frames held for `thread_id`, in wire order; the bucket is gone afterwards.
    pub(crate) fn take(&mut self, thread_id: &str) -> Vec<InboundFrame> {
        let Some(bucket) = self.buckets.remove(thread_id) else {
            return Vec::new();
        };
        self.order.remove(&bucket.first_seq);
        self.frames -= bucket.frames.len();
        self.bytes -= bucket
            .frames
            .iter()
            .map(|frame| frame.byte_len)
            .sum::<usize>();
        bucket.frames
    }

    /// Every held thread with its frames, in wire order.
    pub(crate) fn held(&self) -> impl Iterator<Item = (&str, &[InboundFrame])> {
        self.buckets
            .iter()
            .map(|(thread_id, bucket)| (thread_id.as_str(), bucket.frames.as_slice()))
    }

    /// Drops the frames held for `thread_id`, keeping its server requests for `take_orphans`.
    // Ported from Orca codex-shared-server-unrouted.ts (discard, with its `drop` callback).
    pub(crate) fn discard(&mut self, thread_id: &str) {
        let frames = self.take(thread_id);
        let requests = frames
            .into_iter()
            .filter(|frame| frame.request_id.is_some());
        self.orphans.extend(requests);
    }

    /// The held server requests dropped since the last call; none of them was answered.
    pub(crate) fn take_orphans(&mut self) -> Vec<InboundFrame> {
        std::mem::take(&mut self.orphans)
    }

    /// `true` when frames for `thread_id` may have been evicted before its open settled.
    pub(crate) fn take_lost(&mut self, thread_id: &str) -> bool {
        self.lost.remove(thread_id) || self.lost_unknown
    }

    /// Call only with no open pending: nobody waits for evicted frames any more, and buckets past
    /// their TTL are dropped.
    pub(crate) fn sweep(&mut self) {
        self.lost.clear();
        self.lost_unknown = false;
        while let Some((_, thread_id)) = self.order.first_key_value() {
            if self.buckets[thread_id].since.elapsed() < TTL {
                break;
            }
            let thread_id = thread_id.clone();
            self.discard(&thread_id);
            tracing::debug!(thread_id = %thread_id, "unrouted codex frames expired");
        }
    }

    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(wire_seq: u64, byte_len: usize) -> InboundFrame {
        InboundFrame {
            wire_seq,
            byte_len,
            method: "turn/started".into(),
            params: None,
            request_id: None,
        }
    }

    #[test]
    fn the_byte_cap_evicts_the_oldest_bucket_and_marks_it_lost_only_while_an_open_is_pending() {
        let mut buckets = UnroutedBuckets::default();
        let ten_mib = 10 * 1024 * 1024;
        buckets.hold("a", frame(1, ten_mib), true);
        buckets.hold("b", frame(2, ten_mib), true);
        assert!(buckets.take("a").is_empty());
        assert!(buckets.take_lost("a"));
        assert_eq!(buckets.take("b").len(), 1);

        buckets.hold("c", frame(3, ten_mib), false);
        buckets.hold("d", frame(4, ten_mib), false);
        assert!(buckets.take("c").is_empty());
        assert!(!buckets.take_lost("c"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_sweep_drops_buckets_past_their_ttl_and_forgets_lost_threads() {
        let mut buckets = UnroutedBuckets::default();
        buckets.hold("old", frame(1, 10), false);
        tokio::time::advance(TTL).await;
        buckets.hold("new", frame(2, 10), false);
        buckets.lost.insert("gone".into());

        buckets.sweep();
        assert!(buckets.take("old").is_empty());
        assert_eq!(buckets.take("new").len(), 1);
        assert!(!buckets.take_lost("gone"));
    }
}
