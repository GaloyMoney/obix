use std::sync::Arc;

use es_entity::clock::{Clock, ClockHandle};
use serde::{Deserialize, Serialize};

pub const DEFAULT_PERSIST_EVENTS_BATCH_SIZE: usize = 5000;

/// How long the persistent cache waits before the first gap-fill attempt
/// for a stalled broadcast sequence. Most gaps are in-flight transactions
/// that committed out of sequence-allocation order and resolve on their own
/// within a few ms (and this process's own commit-failed allocations are
/// compensated reactively, never waiting for a fill attempt at all);
/// attempting immediately wastes a page re-read per gap. At high posting
/// rates (hundreds of sequences/s) there is nearly always an in-flight
/// frontier gap, so a sub-second grace is guaranteed-too-short and turns
/// the fill into a permanent background load — hence seconds, not
/// milliseconds. Attempts are read-only until the missing sequences are
/// *provably abandoned* (every transaction that could have produced them
/// has ended — see `MailboxTables::abandonment_proof_passed`), so a fill
/// can never collide with a live writer regardless of this setting.
///
/// This grace no longer paces draining a backlog of *committed* rows — the
/// feeder drains those from memory, or reads them at DB speed. It governs the
/// hole case exactly as before.
pub const DEFAULT_GAP_FILL_GRACE: std::time::Duration = std::time::Duration::from_secs(2);

/// Ceiling on the rows a single backfill page read may return, and the width
/// of a gap-fill stall episode's window (an episode's re-read is a page read,
/// so one episode covers what one page read can see).
///
/// A query-shape knob, distinct from `event_cache_size` (how far behind a
/// listener may fall and still be served from memory) and `event_buffer_size`
/// (how much may be in flight): this bounds how long a catch-up read holds a
/// pooled connection and how large a result set it materialises. Keep it well
/// under `event_cache_size`, so a listener that consumes a page lands back
/// inside the memory window instead of paging forever.
///
/// It is also the depth of the channel a backfill delivers through, so it
/// bounds how far the reader may run ahead of its consumer — one page in
/// flight while the next is fetched. Sizing that channel by `event_buffer_size`
/// instead would let the reader outrun a slow consumer by a whole second
/// buffer's worth of events, all of it read from the database and then evicted.
pub const DEFAULT_BACKFILL_PAGE_SIZE: usize = 1000;

/// Maximum number of placeholder rows a single gap-fill query may insert.
/// Bounds the worst case (a mass rollback or long outage leaving thousands
/// of lost sequences) to a small, predictable statement instead of one
/// giant insert; the fixed 1s retry cadence picks up the remainder, so a
/// cap delays recovery of a pathological backlog without ever losing
/// sequences.
///
/// This caps one *insert*, not an episode: the episode window is the
/// [`backfill page`](DEFAULT_BACKFILL_PAGE_SIZE), so a gap wider than this cap
/// fills across several passes of one episode — one grace period, one marker,
/// batches at the loop cadence.
pub const DEFAULT_GAP_FILL_BATCH_LIMIT: usize = 1000;

/// How long the per-process notifier coalesces committed-batch reports
/// before emitting one `pg_notify` wake-up hint. Notify-bearing commits
/// serialize on a cluster-wide lock, so app transactions no longer notify;
/// this bounds the added cross-process wake-up latency (in-process delivery
/// is unaffected).
pub const DEFAULT_NOTIFY_DEBOUNCE: std::time::Duration = std::time::Duration::from_millis(25);

/// How long the persistent cache goes without authoritative progress (a
/// newly-seen committed row or a confirmed head read) before polling the
/// sequence head (the O(1) `last_value` query). Backstops lost wake-ups: a
/// writer crashing between commit and notify, a dead remote notifier, or
/// external writers that never notify.
pub const DEFAULT_IDLE_RESYNC_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);

/// Width, in `sequence` units, of each `persistent_outbox_events` partition.
///
/// A fixed schema constant, deliberately **not** runtime-configurable: it must
/// equal the range of the initial `p0` partition hard-coded in the migration
/// (`[0, 2_000_000)`), or the maintainer would create partitions that overlap
/// `p0`. Changing the size means editing both this constant and the migration
/// together.
///
/// Sized from real event data: outbox rows measure ~760 B each (payloads
/// average a few hundred bytes and rarely TOAST), so 2M rows ≈ ~1.5 GB per
/// partition — small enough that the hot partition stays cache-resident and a
/// per-partition vacuum is quick, while keeping the partition count low.
pub const DEFAULT_PARTITION_WIDTH: u64 = 2_000_000;

/// How many partitions ahead of the current sequence head the maintainer
/// keeps created — including on the initial synchronous `ensure` at
/// registration, so a fresh install starts with a multi-partition runway
/// (the migration itself ships only `p0` + `DEFAULT`). `premake * width` must
/// comfortably exceed the events produced between two maintainer ticks so the
/// head never reaches the last pre-made boundary (which would spill into the
/// `DEFAULT` partition). Empty partitions are cheap, so this errs generous:
/// 5 * 2M = 10M sequences of headroom by default.
pub const DEFAULT_PARTITION_PREMAKE: u64 = 5;

/// How often the partition maintainer wakes to pre-create partitions ahead of
/// the head. Each tick is idempotent (`CREATE ... IF NOT EXISTS`), so this is
/// a cheap steady-state poll; premake margin, not cadence, is the safety
/// budget against bursts.
pub const DEFAULT_PARTITION_MAINTAINER_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(3600);

/// How many groups the commit-lane fold emits between sparse checkpoints. The
/// order is computed, so a checkpoint only bounds how far a restart or a
/// lagging subscriber's backfill has to re-fold.
pub const DEFAULT_COMMIT_CHECKPOINT_EVERY: usize = 1_000;

/// Longest the commit-lane fold goes without a checkpoint while emitting,
/// regardless of group count; see [`DEFAULT_COMMIT_CHECKPOINT_EVERY`].
pub const DEFAULT_COMMIT_CHECKPOINT_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(5);

/// Pages of look-ahead the backfill reader keeps in flight. One is the
/// historical behaviour (the reader blocks on `send` before the next read,
/// so the DB is idle while the consumer drains); two leaves the next page's
/// query overlapping that drain, and each further page trades memory for a
/// smaller share of the read/consume stagger. Off by default because the
/// extra buffering changes how many rows a backfill has in hand, which
/// read-count-sensitive callers should opt into deliberately.
pub const DEFAULT_BACKFILL_READ_AHEAD: usize = 1;

/// How far ahead of the broadcast cursor committed local rows are held in
/// memory, in rows. See `MailboxConfig::forward_window`.
pub const DEFAULT_FORWARD_WINDOW: usize = 65_536;

/// Default [`job::RetrySettings`] for resident outbox subscribers
/// ([`OutboxEventJobConfig`](crate::OutboxEventJobConfig),
/// [`JoinableSubscriberConfig`](crate::JoinableSubscriberConfig)'s tip, and
/// [`EphemeralSubscriberConfig`](crate::EphemeralSubscriberConfig)).
///
/// [`job::RetrySettings::default`] is tuned for finite jobs: a 1s..512s..6h
/// backoff curve with a 1-hour healthy-run reset. For an always-on outbox
/// listener under sustained load, occasional transient database deadlocks
/// occurring more often than once an hour prevent the attempt counter from
/// ever resetting, escalating retries into the fatal band and stalling the
/// pipeline for tens of minutes to hours.
///
/// This curve keeps resident recovery fast while still escalating chronic
/// failures loudly:
/// - `transient_min = 1s`, `fatal_min = 8s`, `max = 30s`, `jitter_pct = 20`
///   (1s, 2s, 4s on the transient `WARN` band, then 8s, 16s, 30s on the
///   fatal `ERROR` band).
/// - `attempt_reset_after_healthy_run = Some(60s)`: staying up for a minute
///   forgives accumulated attempts back to `1`, while a deterministic
///   poison-event failure fails in milliseconds and stays pinned at 30s on
///   the fatal band until fixed.
///
/// Override per registration with `.with_retry_settings(...)`.
pub const DEFAULT_RESIDENT_RETRY_SETTINGS: job::RetrySettings = job::RetrySettings {
    backoff: job::Backoff::new(
        std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(8),
        std::time::Duration::from_secs(30),
        20,
    ),
    attempt_reset_after_healthy_run: Some(std::time::Duration::from_secs(60)),
};

/// Whether this outbox runs the commit-ordered lane. Opt-in: the fold passes
/// over every event, in every process that runs the outbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommitLane {
    /// No sequencer runs here: registering a
    /// [`CommitOrder`](crate::CommitOrder) subscriber fails with
    /// [`CommitLaneDisabled`](crate::out::CommitLaneDisabled).
    #[default]
    Disabled,
    /// This process sequences the commit lane and can host `CommitOrder`
    /// subscribers.
    Enabled,
}

pub type EventContextSource = Arc<dyn Fn() -> Option<serde_json::Value> + Send + Sync>;

#[derive(Clone, bon::Builder)]
pub struct MailboxConfig {
    #[builder(default = 100)]
    pub event_buffer_size: usize,
    #[builder(default = 1000)]
    pub event_cache_size: usize,
    #[builder(default = 10)]
    pub event_cache_trim_percent: u8,
    #[builder(default = DEFAULT_PERSIST_EVENTS_BATCH_SIZE)]
    pub persist_events_batch_size: usize,
    /// Rows a single backfill page read may return; see
    /// [`DEFAULT_BACKFILL_PAGE_SIZE`]. The reader waits for the consumer to
    /// have room before issuing a read, but the read itself is this size.
    #[builder(default = DEFAULT_BACKFILL_PAGE_SIZE)]
    pub backfill_page_size: usize,
    /// How many rows ahead of the broadcast cursor a committed local row is
    /// held in memory; see [`DEFAULT_FORWARD_WINDOW`]. A local row whose
    /// sequence is above `cursor + forward_window` is not held: it is read
    /// back from the database when the cursor gets there, at page speed.
    ///
    /// This counts rows, not bytes: size it as `forward_window` times the
    /// typical event size, per outbox. `0` disables the memory path, so every
    /// row is read back from the database. It does not change
    /// `event_cache_size` or `event_buffer_size`.
    #[builder(default = DEFAULT_FORWARD_WINDOW)]
    pub forward_window: usize,
    /// Pages the backfill reader may hold in flight ahead of the consumer;
    /// see [`DEFAULT_BACKFILL_READ_AHEAD`]. `0` is treated as `1`.
    ///
    /// Scope: this deepens the insert-lane backfill channel (capacity
    /// `backfill_page_size * backfill_read_ahead`). A commit-lane backfill
    /// reads its own payload-free order pages instead, and uses that channel
    /// only if it falls back on a gap. It does not deepen the commit-lane
    /// delivery channel, which stays `backfill_page_size` deep. Memory cost is about
    /// `backfill_page_size * backfill_read_ahead` events. Measured at
    /// `backfill_page_size(1000)`: 1 -> 2 took a 400k-event replay from
    /// 15.21s to 13.95s (min of 8), 4 pages to 13.70s.
    #[builder(default = DEFAULT_BACKFILL_READ_AHEAD)]
    pub backfill_read_ahead: usize,
    /// Grace period before the first proactive gap-fill attempt for a
    /// stalled broadcast sequence; see [`DEFAULT_GAP_FILL_GRACE`]. Retries
    /// after a fill attempt are unaffected (fixed 1s interval).
    #[builder(default = DEFAULT_GAP_FILL_GRACE)]
    pub gap_fill_grace: std::time::Duration,
    /// Maximum placeholder rows a single gap-fill query may insert; see
    /// [`DEFAULT_GAP_FILL_BATCH_LIMIT`]. The remainder is picked up by
    /// subsequent attempts — sequences are never skipped, only filled
    /// later.
    #[builder(default = DEFAULT_GAP_FILL_BATCH_LIMIT)]
    pub gap_fill_batch_limit: usize,
    /// Coalescing window of the per-process debounced notifier; see
    /// [`DEFAULT_NOTIFY_DEBOUNCE`]. Deliberately no per-commit escape hatch.
    #[builder(default = DEFAULT_NOTIFY_DEBOUNCE)]
    pub notify_debounce: std::time::Duration,
    /// Progress-silence threshold before the persistent cache polls the
    /// sequence head; see [`DEFAULT_IDLE_RESYNC_INTERVAL`].
    #[builder(default = DEFAULT_IDLE_RESYNC_INTERVAL)]
    pub idle_resync_interval: std::time::Duration,
    /// How many partitions ahead of the head the maintainer keeps created;
    /// see [`DEFAULT_PARTITION_PREMAKE`]. (Partition *width* is the fixed
    /// [`DEFAULT_PARTITION_WIDTH`] constant, not configurable — it is coupled to
    /// the migration's `p0` range.)
    #[builder(default = DEFAULT_PARTITION_PREMAKE)]
    pub partition_premake: u64,
    /// Poll interval of the partition maintainer job; see
    /// [`DEFAULT_PARTITION_MAINTAINER_INTERVAL`].
    #[builder(default = DEFAULT_PARTITION_MAINTAINER_INTERVAL)]
    pub partition_maintainer_interval: std::time::Duration,
    /// Whether this outbox runs the commit-ordered lane; see [`CommitLane`].
    /// Defaults to [`Disabled`](CommitLane::Disabled).
    #[builder(default)]
    pub commit_lane: CommitLane,
    /// Groups between sparse checkpoints of the commit-lane fold; see
    /// [`DEFAULT_COMMIT_CHECKPOINT_EVERY`]. Ignored when the lane is
    /// `Disabled`.
    #[builder(default = DEFAULT_COMMIT_CHECKPOINT_EVERY)]
    pub commit_checkpoint_every: usize,
    /// Longest the commit-lane fold goes without a checkpoint while
    /// emitting; see [`DEFAULT_COMMIT_CHECKPOINT_INTERVAL`].
    #[builder(default = DEFAULT_COMMIT_CHECKPOINT_INTERVAL)]
    pub commit_checkpoint_interval: std::time::Duration,
    #[builder(default = Clock::handle().clone())]
    pub clock: ClockHandle,
    /// Called once per publish call, on the publishing task; its value is
    /// stored verbatim on every row of that batch. `None` (the default)
    /// never writes the column. This is not the es-entity `EventContext`:
    /// the application chooses what the closure returns.
    pub event_context_source: Option<EventContextSource>,
}

impl MailboxConfig {
    /// Rows one hand-over to the cache loop may carry: a page, but never
    /// more than half the listener broadcast, so the loop's own bursts do
    /// not lag tip listeners.
    pub(crate) fn feed_page_size(&self) -> usize {
        self.backfill_page_size
            .clamp(1, (self.event_buffer_size / 2).max(1))
    }

    /// How far above the cursor the cache itself will hold a row. Covers a
    /// database page, a gap-filler page and a notified range next to the
    /// cursor. Deliberately independent of `forward_window`, so
    /// `forward_window(0)` still delivers.
    pub(crate) fn cache_forward_bound(&self) -> u64 {
        2 * self.backfill_page_size.max(1) as u64
    }
}

#[cfg(test)]
mod tests {
    use super::DEFAULT_RESIDENT_RETRY_SETTINGS;
    use crate::out::CommitLaneDisabled;
    use es_entity::errlanes::{Fail, lanes};
    use std::time::Duration;

    /// `CommitLaneDisabled` is the one rejected case the lane carrier can
    /// carry — a bare `?`/`.into()` must land it in the `Rejected` lane, not
    /// get swallowed into `Fatal` as an unclassified error would.
    #[test]
    fn commit_lane_disabled_enters_the_lane_carrier_as_rejected() {
        let err: Fail<CommitLaneDisabled, lanes!(Transient, Fatal)> = CommitLaneDisabled.into();
        assert!(matches!(err, Fail::Rejected(CommitLaneDisabled)));
    }

    #[test]
    fn default_resident_retry_settings_are_bounded_and_forgive_after_one_minute() {
        let settings = DEFAULT_RESIDENT_RETRY_SETTINGS;
        assert_eq!(settings.backoff.transient_min(), Duration::from_secs(1));
        assert_eq!(settings.backoff.fatal_min(), Duration::from_secs(8));
        assert_eq!(settings.backoff.max(), Duration::from_secs(30));
        assert_eq!(settings.backoff.jitter_pct(), 20);
        assert_eq!(
            settings.attempt_reset_after_healthy_run,
            Some(Duration::from_secs(60))
        );
    }
}
