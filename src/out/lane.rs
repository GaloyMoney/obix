//! The delivery lane as a type: [`InsertOrder`] positions deliveries by
//! [`crate::EventSequence`], [`CommitOrder`] by [`crate::CommitSequence`]. The
//! lane is a type parameter on everything a subscriber touches, so the compiler
//! refuses to run a commit-lane handler on the insert lane.

use es_entity::errlanes::{Fail, lanes};
use serde::{Serialize, de::DeserializeOwned};
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::{BroadcastStream, ReceiverStream};

use std::sync::{
    Arc,
    atomic::{self, AtomicU64},
};
use std::time::Duration;

use super::Outbox;
pub use super::error::CommitLaneDisabled;
use super::event::Transport;
use super::subscription::singleton::{LaneChoice, Ordering, decide_lane};
use super::subscription::{
    StreamPosition, Subscription, SubscriptionRejection, await_caught_up_commit_lane,
    await_caught_up_insert_lane, read_frontier,
};
use crate::sequence::{CommitSequence, EventSequence};
use crate::tables::MailboxTables;

pub(crate) mod sealed {
    /// Seals [`Lane`](super::Lane): exactly two lanes exist.
    pub trait Sealed {}
}

/// A delivery lane, and with it what a "position" means.
///
/// Sealed — the two implementors are [`InsertOrder`] and [`CommitOrder`].
pub trait Lane: sealed::Sealed + Sized + Send + Sync + 'static {
    /// Where a delivery sits on this lane.
    type Position: Copy
        + Ord
        + std::fmt::Debug
        + std::fmt::Display
        + Into<StreamPosition>
        + Send
        + Sync
        + Unpin
        + 'static;

    /// The dynamic name of this lane, as stored state reports it.
    const ORDERING: Ordering;

    #[doc(hidden)]
    fn require<P, Tables>(outbox: &Outbox<P, Tables>) -> Result<(), CommitLaneDisabled>
    where
        P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
        Tables: MailboxTables;

    /// This lane's source handle on `outbox`: the insert cache or the sequencer.
    #[doc(hidden)]
    fn handle<P, Tables>(
        outbox: &Outbox<P, Tables>,
    ) -> Result<LaneHandle<Self, P>, CommitLaneDisabled>
    where
        P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
        Tables: MailboxTables;

    #[doc(hidden)]
    fn begin() -> Self::Position;

    #[doc(hidden)]
    fn next(position: Self::Position) -> Self::Position;

    #[doc(hidden)]
    fn position_to_u64(position: Self::Position) -> u64;

    #[doc(hidden)]
    fn position_from_u64(value: u64) -> Self::Position;

    #[doc(hidden)]
    fn checkpoint(sequence: EventSequence, commit: Option<CommitSequence>) -> Self::Position;

    #[doc(hidden)]
    fn resume_from(
        sequence: EventSequence,
        commit: Option<CommitSequence>,
    ) -> Result<Self::Position, super::error::LaneMismatch>;

    #[doc(hidden)]
    fn record(commit_cursor: &mut Option<CommitSequence>, position: Self::Position);

    /// The `(sequence, commit_sequence)` cursors after moving this lane's
    /// cursor to `position`, given the stored ones. At this lane's beginning
    /// that is the pair of a subscriber that never ran.
    #[doc(hidden)]
    fn rewound(
        sequence: EventSequence,
        commit: Option<CommitSequence>,
        position: Self::Position,
    ) -> (EventSequence, Option<CommitSequence>);

    /// This lane's frontier: the sequence generator, or this process's fold head.
    #[doc(hidden)]
    fn frontier<'a, P, Tables>(
        subscription: &'a Subscription<P, Self, Tables>,
    ) -> impl std::future::Future<
        Output = Result<Self::Position, Fail<SubscriptionRejection, lanes!(Transient, Fatal)>>,
    > + Send
    + 'a
    where
        P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
        Tables: MailboxTables;

    #[doc(hidden)]
    fn outbox_frontier<'a, P, Tables>(
        outbox: &'a Outbox<P, Tables>,
    ) -> impl std::future::Future<
        Output = Result<Self::Position, Fail<CommitLaneDisabled, lanes!(Transient, Fatal)>>,
    > + Send
    + 'a
    where
        P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
        Tables: MailboxTables;

    #[doc(hidden)]
    fn await_caught_up<'a, P, Tables>(
        subscription: &'a Subscription<P, Self, Tables>,
        timeout: Duration,
    ) -> impl std::future::Future<
        Output = Result<(), Fail<SubscriptionRejection, lanes!(Transient, Fatal)>>,
    > + Send
    + 'a
    where
        P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
        Tables: MailboxTables;
}

/// Insert order: a contiguous, gap-filled [`EventSequence`]. The default lane.
pub struct InsertOrder;

/// Commit order: a dense [`CommitSequence`]. A source transaction's events
/// arrive contiguously and a batch flush never splits one. Requires
/// [`commit_lane`](crate::MailboxConfig::commit_lane) =
/// [`Enabled`](crate::CommitLane::Enabled), and a singleton subscriber.
pub struct CommitOrder;

impl sealed::Sealed for InsertOrder {}
impl sealed::Sealed for CommitOrder {}

impl Lane for InsertOrder {
    type Position = EventSequence;
    const ORDERING: Ordering = Ordering::Insert;

    fn require<P, Tables>(_outbox: &Outbox<P, Tables>) -> Result<(), CommitLaneDisabled>
    where
        P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
        Tables: MailboxTables,
    {
        Ok(())
    }

    fn handle<P, Tables>(
        outbox: &Outbox<P, Tables>,
    ) -> Result<LaneHandle<Self, P>, CommitLaneDisabled>
    where
        P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
        Tables: MailboxTables,
    {
        Ok(outbox.persistent_cache_handle())
    }

    fn begin() -> EventSequence {
        EventSequence::BEGIN
    }

    fn next(position: EventSequence) -> EventSequence {
        position.next()
    }

    fn position_to_u64(position: EventSequence) -> u64 {
        u64::from(position)
    }

    fn position_from_u64(value: u64) -> EventSequence {
        EventSequence::from(value)
    }

    fn checkpoint(sequence: EventSequence, _commit: Option<CommitSequence>) -> EventSequence {
        sequence
    }

    fn resume_from(
        sequence: EventSequence,
        commit: Option<CommitSequence>,
    ) -> Result<EventSequence, super::error::LaneMismatch> {
        Ok(decide_lane(commit, sequence, Self::ORDERING)?
            .insert()
            .unwrap_or_else(|| unreachable_lane_choice(Self::ORDERING)))
    }

    fn record(_commit_cursor: &mut Option<CommitSequence>, _position: EventSequence) {}

    fn rewound(
        _sequence: EventSequence,
        _commit: Option<CommitSequence>,
        position: EventSequence,
    ) -> (EventSequence, Option<CommitSequence>) {
        (position, None)
    }

    async fn frontier<P, Tables>(
        subscription: &Subscription<P, Self, Tables>,
    ) -> Result<EventSequence, Fail<SubscriptionRejection, lanes!(Transient, Fatal)>>
    where
        P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
        Tables: MailboxTables,
    {
        Ok(read_frontier::<Tables>(subscription.pool()).await?)
    }

    async fn outbox_frontier<P, Tables>(
        outbox: &Outbox<P, Tables>,
    ) -> Result<EventSequence, Fail<CommitLaneDisabled, lanes!(Transient, Fatal)>>
    where
        P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
        Tables: MailboxTables,
    {
        Ok(read_frontier::<Tables>(outbox.pool()).await?)
    }

    fn await_caught_up<'a, P, Tables>(
        subscription: &'a Subscription<P, Self, Tables>,
        timeout: Duration,
    ) -> impl std::future::Future<
        Output = Result<(), Fail<SubscriptionRejection, lanes!(Transient, Fatal)>>,
    > + Send
    + 'a
    where
        P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
        Tables: MailboxTables,
    {
        await_caught_up_insert_lane(subscription, timeout)
    }
}

impl Lane for CommitOrder {
    type Position = CommitSequence;
    const ORDERING: Ordering = Ordering::Commit;

    fn require<P, Tables>(outbox: &Outbox<P, Tables>) -> Result<(), CommitLaneDisabled>
    where
        P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
        Tables: MailboxTables,
    {
        outbox.commit_lane()?;
        Ok(())
    }

    fn handle<P, Tables>(
        outbox: &Outbox<P, Tables>,
    ) -> Result<LaneHandle<Self, P>, CommitLaneDisabled>
    where
        P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
        Tables: MailboxTables,
    {
        Ok(outbox.commit_lane()?.handle())
    }

    fn begin() -> CommitSequence {
        CommitSequence::BEGIN
    }

    fn next(position: CommitSequence) -> CommitSequence {
        position.next()
    }

    fn position_to_u64(position: CommitSequence) -> u64 {
        u64::from(position)
    }

    fn position_from_u64(value: u64) -> CommitSequence {
        CommitSequence::from(value)
    }

    fn checkpoint(_sequence: EventSequence, commit: Option<CommitSequence>) -> CommitSequence {
        commit.unwrap_or_default()
    }

    fn resume_from(
        sequence: EventSequence,
        commit: Option<CommitSequence>,
    ) -> Result<CommitSequence, super::error::LaneMismatch> {
        Ok(decide_lane(commit, sequence, Self::ORDERING)?
            .commit()
            .unwrap_or_else(|| unreachable_lane_choice(Self::ORDERING)))
    }

    fn record(commit_cursor: &mut Option<CommitSequence>, position: CommitSequence) {
        *commit_cursor = Some(position);
    }

    /// `sequence` is kept: a commit position does not say which insert
    /// sequence it matches, and on this lane `sequence` is trace-only until
    /// the loop overwrites it with the next handled event.
    fn rewound(
        sequence: EventSequence,
        _commit: Option<CommitSequence>,
        position: CommitSequence,
    ) -> (EventSequence, Option<CommitSequence>) {
        if position == CommitSequence::BEGIN {
            return (EventSequence::BEGIN, None);
        }
        (sequence, Some(position))
    }

    async fn frontier<P, Tables>(
        subscription: &Subscription<P, Self, Tables>,
    ) -> Result<CommitSequence, Fail<SubscriptionRejection, lanes!(Transient, Fatal)>>
    where
        P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
        Tables: MailboxTables,
    {
        subscription.sequencer_positions().map(|p| p.commit_head())
    }

    async fn outbox_frontier<P, Tables>(
        outbox: &Outbox<P, Tables>,
    ) -> Result<CommitSequence, Fail<CommitLaneDisabled, lanes!(Transient, Fatal)>>
    where
        P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
        Tables: MailboxTables,
    {
        Ok(outbox.commit_lane()?.positions().commit_head())
    }

    fn await_caught_up<'a, P, Tables>(
        subscription: &'a Subscription<P, Self, Tables>,
        timeout: Duration,
    ) -> impl std::future::Future<
        Output = Result<(), Fail<SubscriptionRejection, lanes!(Transient, Fatal)>>,
    > + Send
    + 'a
    where
        P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
        Tables: MailboxTables,
    {
        await_caught_up_commit_lane(subscription, timeout)
    }
}

/// What a listener needs from whichever source produces its lane: the head,
/// the live fan-out, and a way to ask for what it missed.
pub struct LaneHandle<L, P>
where
    L: Lane,
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    head: Arc<AtomicU64>,
    /// Snapshot of `head` taken atomically with `receiver` subscription when
    /// provided, so a listener created concurrently with a broadcast cannot
    /// miss the event between `subscribe()` and its first `head()` read.
    initial_head: Option<u64>,
    /// Optional live-tip counter in `L::Position` units, used as the default
    /// starting cursor when a listener is constructed with `start_after = None`.
    /// On the insert lane this is `highest_known_sequence` while `head` tracks
    /// the published broadcast cursor (`broadcast_head`) so `LaneListener`'s
    /// gap-proof invariant holds.
    live_tip: Option<Arc<AtomicU64>>,
    receiver: Option<broadcast::Receiver<Transport<L, P>>>,
    backfill_request: BackfillRequests<L, P>,
    backfill_buffer_size: usize,
    upstream: Option<Upstream>,
}

/// A computed lane's view of the stream it is derived from: the source's
/// head and how far the derivation has got. The commit lane is folded from
/// the insert lane, so on a fresh boot its own head starts at the newest
/// checkpoint and climbs as the fold proceeds; the gap between these two
/// counters is the backlog its head does not show yet.
#[derive(Clone)]
pub(crate) struct Upstream {
    pub(crate) source_head: Arc<AtomicU64>,
    pub(crate) derived_through: Arc<AtomicU64>,
}

impl Upstream {
    /// Source positions not yet derived. Approximate: the insert head counts
    /// allocated but uncommitted sequences and rolled-back holes.
    fn pending(&self) -> u64 {
        self.source_head
            .load(atomic::Ordering::Acquire)
            .saturating_sub(self.derived_through.load(atomic::Ordering::Acquire))
    }
}

/// A listener's "serve me everything after this position" channel.
pub type BackfillRequests<L, P> =
    mpsc::UnboundedSender<(<L as Lane>::Position, mpsc::Sender<Transport<L, P>>)>;

impl<L, P> LaneHandle<L, P>
where
    L: Lane,
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    pub(crate) fn new(
        head: Arc<AtomicU64>,
        receiver: broadcast::Receiver<Transport<L, P>>,
        backfill_request: BackfillRequests<L, P>,
        backfill_buffer_size: usize,
    ) -> Self {
        Self {
            head,
            initial_head: None,
            live_tip: None,
            receiver: Some(receiver),
            backfill_request,
            backfill_buffer_size,
            upstream: None,
        }
    }

    /// Attach a `head` snapshot taken atomically with `receiver` subscription.
    pub(crate) fn with_initial_head(mut self, head: u64) -> Self {
        self.initial_head = Some(head);
        self
    }

    /// Attach the live-tip counter for `start_after = None` listeners.
    pub(crate) fn with_live_tip(mut self, tip: Arc<AtomicU64>) -> Self {
        self.live_tip = Some(tip);
        self
    }

    /// Attach the source this lane is derived from; see [`Upstream`].
    pub(crate) fn with_upstream(mut self, upstream: Upstream) -> Self {
        self.upstream = Some(upstream);
        self
    }

    /// The highest position this source has published to its broadcast channel
    /// (or known pre-existing at startup).
    pub(crate) fn head(&self) -> L::Position {
        L::position_from_u64(self.head.load(atomic::Ordering::Acquire))
    }

    /// The `head` observed at handle creation.
    pub(crate) fn initial_head(&self) -> L::Position {
        self.initial_head
            .map(L::position_from_u64)
            .unwrap_or_else(|| self.head())
    }

    /// Default starting cursor when a listener starts at the tip
    /// (`start_after = None`).
    pub(crate) fn live_tip(&self) -> L::Position {
        self.live_tip
            .as_ref()
            .map(|tip| L::position_from_u64(tip.load(atomic::Ordering::Acquire)))
            .unwrap_or_else(|| self.head())
    }

    /// Events known to exist upstream that this lane has not positioned yet:
    /// zero for a lane read straight from the database.
    pub(crate) fn upstream_pending(&self) -> u64 {
        self.upstream.as_ref().map_or(0, Upstream::pending)
    }

    /// Take the live fan-out. Once per handle — a listener owns its receiver.
    pub(crate) fn event_stream(&mut self) -> BroadcastStream<Transport<L, P>> {
        BroadcastStream::new(self.receiver.take().expect("receiver already taken"))
    }

    pub(crate) fn request_backfill(
        &self,
        start_after: L::Position,
    ) -> ReceiverStream<Transport<L, P>> {
        let (tx, rx) = mpsc::channel(self.backfill_buffer_size);
        let _ = self.backfill_request.send((start_after, tx));
        ReceiverStream::new(rx)
    }
}

/// Unreachable: `decide_lane` is total on each `(state, ordering)` pair —
/// the `LaneChoice` variant it returns always matches `configured`, so
/// `.insert()`/`.commit()` on that result can never miss. A panic, not a
/// typed error: nothing a caller could act on, and the whole point of
/// `resume_from`'s `LaneMismatch` is to carry a real `(stored, configured)`
/// pair, which this call site does not have.
fn unreachable_lane_choice(ordering: Ordering) -> ! {
    unreachable!("lane resolution yielded the other lane's cursor for Ordering::{ordering:?}")
}

impl LaneChoice {
    pub(crate) fn insert(self) -> Option<EventSequence> {
        match self {
            Self::Insert(sequence) => Some(sequence),
            Self::Commit(_) => None,
        }
    }

    pub(crate) fn commit(self) -> Option<CommitSequence> {
        match self {
            Self::Commit(commit_sequence) => Some(commit_sequence),
            Self::Insert(_) => None,
        }
    }
}
