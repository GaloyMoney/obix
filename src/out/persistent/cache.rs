use crate::error::ObixFault;
// `record` is a method on `Laned`, not an inherent method on `Fault`: it is
// the one trait that covers both carrier shapes — every `Failure` (so
// `Fail<D, L>`) and `Fault<L>` — and the two need different bodies (a `Fail`
// has a `Rejected` arm to key `error.code` from, a `Fault` does not). errlanes'
// own generic machinery is written against `Laned` for the same reason.
use es_entity::errlanes::Laned;
use serde::{Serialize, de::DeserializeOwned};
use tokio::sync::{broadcast, mpsc, watch};
use tracing::Instrument;

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

use super::feeder::{self, CacheFeeder, CatchUpOutcome, FeederHandle, FeederReport};
use super::window::ForwardWindow;
use crate::{
    config::*,
    handle::{OwnedTaskHandle, spawn_supervised},
    out::{
        event::*,
        gap_fill::GapFillRequest,
        lane::{InsertOrder, LaneHandle, Upstream},
        pg_notify::NotifyMessage,
    },
    sequence::EventSequence,
};

/// What this cache hands a listener — the insert lane's
/// [`LaneHandle`](crate::out::lane::LaneHandle).
pub type CacheHandle<P> = LaneHandle<InsertOrder, P>;

/// The insert lane's internal transport: a [`PersistentDelivery`] positioned
/// at its own sequence.
type InsertTransport<P> = Transport<InsertOrder, P>;

/// Outcome of parsing a `{min_sequence, max_sequence}` notification.
struct NotifiedRange {
    /// Lowest sequence the notification proves committed.
    min_sequence: EventSequence,
    /// Highest sequence the notification proves committed.
    max_sequence: EventSequence,
    /// Sub-range of the notified sequences missing from the cache as
    /// `(after, up_to)` — exclusive lower bound, inclusive upper — or
    /// `None` when every notified sequence is already cached (the warm
    /// in-process path: the post-commit broadcast beat the NOTIFY).
    missing: Option<(EventSequence, EventSequence)>,
}

/// The cursor's position relative to everything that could advance it,
/// recomputed every loop iteration.
struct CursorLag {
    cursor: EventSequence,
    /// `cursor + 1` is at or below the head but uncached: either a committed
    /// backlog or a hole — which one is not known yet.
    behind: bool,
    /// Distance to whatever memory cannot supply, per [`distance_to_unfed`].
    distance: u64,
    /// The lowest row the forward window holds above the cursor.
    memory_next: Option<EventSequence>,
    /// Some row above the cursor is known to be committed and is not in
    /// memory: the window shed it. Such rows must not wait out the gap-fill
    /// grace — one database probe settles it.
    committed_ahead: bool,
}

/// Distance from `cursor` to whatever memory cannot supply: just below the
/// front when there is one, else the head. Raw `head - cursor` would let a
/// large pending batch make a small gap below it look like a page behind.
fn distance_to_unfed(
    cursor: EventSequence,
    head: EventSequence,
    memory_next: Option<EventSequence>,
) -> u64 {
    let bound = memory_next.map_or(head, |front| front.prev().min(head));
    cursor.distance_to(bound)
}

/// The cache loop's stall and catch-up bookkeeping.
#[derive(Default)]
struct StallTracker {
    /// Position last reported to the GapFiller: reported once per stall.
    reported: Option<EventSequence>,
    /// Position a catch-up proved a hole at, so it is not re-probed every
    /// iteration.
    exhausted_at: Option<EventSequence>,
    /// A catch-up request is outstanding — it owns progress until it answers.
    catch_up_active: bool,
}

impl StallTracker {
    /// Lost-signal backstop: re-report a stall that may never have resolved,
    /// and re-probe a position that may since have filled.
    fn rearm(&mut self) {
        self.reported = None;
        self.exhausted_at = None;
    }

    /// Committed rows may have landed past the exhausted position; any
    /// reported stall is left alone.
    fn rearm_exhaustion(&mut self) {
        self.exhausted_at = None;
    }

    fn catch_up_requested(&mut self) {
        self.catch_up_active = true;
    }

    /// Record a finished catch-up; `true` when the GapFiller's episode should
    /// now be cleared. A run that merely re-discovers the position already
    /// reported must leave that episode's grace clock alone.
    fn catch_up_finished(&mut self, outcome: CatchUpOutcome) -> bool {
        self.catch_up_active = false;
        match outcome {
            CatchUpOutcome::AtHead | CatchUpOutcome::ReachedMemory => {
                self.exhausted_at = None;
                self.reported.take().is_some()
            }
            CatchUpOutcome::HoleAfter(pos) => {
                self.exhausted_at = Some(pos);
                let moved_on = self.reported.is_some_and(|at| at != pos);
                if moved_on {
                    self.reported = None;
                }
                moved_on
            }
        }
    }

    fn reported_at(&mut self, cursor: EventSequence) {
        self.reported = Some(cursor);
    }

    fn cleared(&mut self) {
        self.reported = None;
    }
}

/// What the stall-reporting block at the bottom of the cache loop does this
/// iteration.
#[derive(Debug, PartialEq, Eq)]
enum StallAction {
    Nothing,
    ClearStall,
    RequestCatchUp,
    ReportStall,
}

impl StallAction {
    /// The behind-vs-hole rule: *behind* only means `cursor + 1` is uncached,
    /// which is a committed backlog the feeder can drain or a hole the
    /// GapFiller must resolve. Pure, so every branch is unit-testable.
    fn determine(lag: &CursorLag, stall: &StallTracker, threshold: u64) -> Self {
        if !lag.behind {
            return if stall.reported.is_some() {
                Self::ClearStall
            } else {
                Self::Nothing
            };
        }
        // Something else already owns progress toward this position.
        if lag.memory_next == Some(lag.cursor.next()) || stall.catch_up_active {
            return Self::Nothing;
        }
        if stall.exhausted_at != Some(lag.cursor)
            && (lag.distance >= threshold || lag.committed_ahead)
        {
            return Self::RequestCatchUp;
        }
        if stall.reported != Some(lag.cursor) {
            Self::ReportStall
        } else {
            Self::Nothing
        }
    }
}

/// Serializes broadcast publication with listener subscription so
/// [`LaneListener`](super::listener::LaneListener)'s gap-proof invariant holds
/// on the insert lane:
///
/// - `head` advances (`Release`) strictly *after* every contiguous row through
///   `head` has been sent on `sender`, so a live listener never observes an
///   unbroadcast sequence as a gap and never triggers a frontier backfill.
/// - [`subscribe`](Self::subscribe) snapshots `head` under the same lock as
///   [`publish`](Self::publish), so a listener created concurrently with a
///   batch either receives the batch on its receiver or sees `initial_head`
///   already past it.
struct BroadcastGate<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    sender: Mutex<broadcast::Sender<InsertTransport<P>>>,
    head: Arc<AtomicU64>,
}

impl<P> std::fmt::Debug for BroadcastGate<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BroadcastGate")
            .field("head", &self.head.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl<P> BroadcastGate<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    fn new(capacity: usize, initial_head: EventSequence) -> Self {
        let (sender, _) = broadcast::channel(capacity);
        Self {
            sender: Mutex::new(sender),
            head: Arc::new(AtomicU64::from(u64::from(initial_head))),
        }
    }

    fn lock(&self) -> MutexGuard<'_, broadcast::Sender<InsertTransport<P>>> {
        match self.sender.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn subscribe(&self) -> (broadcast::Receiver<InsertTransport<P>>, u64) {
        let guard = self.lock();
        let receiver = guard.subscribe();
        let initial_head = self.head.load(Ordering::Acquire);
        (receiver, initial_head)
    }

    fn publish(&self, events: &mut Vec<InsertTransport<P>>, new_head: EventSequence) {
        if events.is_empty() {
            return;
        }
        let guard = self.lock();
        for event in events.drain(..) {
            let seq = event.sequence();
            if guard.send(event).is_err() {
                record_no_receivers(u64::from(seq));
            }
        }
        self.head.store(u64::from(new_head), Ordering::Release);
    }

    fn head_counter(&self) -> Arc<AtomicU64> {
        self.head.clone()
    }
}

type PageKey = (EventSequence, usize);
type PageOutcome<P> = Result<SharedPage<P>, ()>;

struct SharedPage<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    /// Contiguous deliveries starting at `select_from.next()`.
    deliveries: Arc<Vec<InsertTransport<P>>>,
    /// Raw row count returned by the database query.
    returned: usize,
    /// True if the first sequence missing after this page resolved (or the
    /// wakeup channel lagged) while the database read was in flight. Lets
    /// waiters that joined a shared read after it started re-check without
    /// parking on an already-resolved gap.
    resolved_during_read: bool,
}

impl<P> Clone for SharedPage<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    fn clone(&self) -> Self {
        Self {
            deliveries: self.deliveries.clone(),
            returned: self.returned,
            resolved_during_read: self.resolved_during_read,
        }
    }
}

struct InFlightPage<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    result_rx: watch::Receiver<Option<PageOutcome<P>>>,
    waiters: Arc<AtomicUsize>,
}

/// Coalesces concurrent backfill page reads for the same `(select_from, limit)`
/// into one detached database query so `N` parallel listeners catching up from
/// the same position share one query and one JSONB decode pass.
struct BackfillPageCoalescer<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    in_flight: Arc<Mutex<HashMap<PageKey, InFlightPage<P>>>>,
}

impl<P> Clone for BackfillPageCoalescer<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    fn clone(&self) -> Self {
        Self {
            in_flight: self.in_flight.clone(),
        }
    }
}

struct RemoveInFlightOnDrop<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    in_flight: Arc<Mutex<HashMap<PageKey, InFlightPage<P>>>>,
    key: PageKey,
}

impl<P> Drop for RemoveInFlightOnDrop<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    fn drop(&mut self) {
        let mut map = match self.in_flight.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        map.remove(&self.key);
    }
}

impl<P> BackfillPageCoalescer<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    fn new() -> Self {
        Self {
            in_flight: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<PageKey, InFlightPage<P>>> {
        match self.in_flight.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    async fn load_page<Tables>(
        &self,
        pool: &sqlx::PgPool,
        select_from: EventSequence,
        page_size: usize,
        resolved: &broadcast::Sender<EventSequence>,
    ) -> PageOutcome<P>
    where
        Tables: crate::tables::MailboxTables,
    {
        let pool = pool.clone();
        self.load_with(
            (select_from, page_size),
            resolved,
            move |waiters| async move {
                // One span per database page read — the only place this path's cost
                // is observable. `rows` against `delivered` separates genuine
                // catch-up from a read that advanced almost nothing, and `waiters`
                // reports how many concurrent backfills shared this read.
                let page_span = tracing::info_span!(
                    "obix.persistent_cache.backfill_page",
                    from_sequence = u64::from(select_from),
                    limit = page_size,
                    rows = tracing::field::Empty,
                    delivered = tracing::field::Empty,
                    waiters = tracing::field::Empty,
                );
                let events =
                    match Tables::load_next_contiguous_page::<P>(&pool, select_from, page_size)
                        .instrument(page_span.clone())
                        .await
                    {
                        Ok(events) => events,
                        Err(e) => {
                            page_span.record("waiters", waiters.load(Ordering::Relaxed));
                            record_backfill_failed(e, u64::from(select_from));
                            return Err(());
                        }
                    };
                let returned = events.len();
                page_span.record("rows", returned);

                // The read is cut at the first gap, so every returned row is
                // deliverable. The ordering check enforces that contract against
                // whatever a `MailboxTables` implementation hands back.
                let mut expected = select_from;
                let mut deliveries = Vec::with_capacity(returned);
                for item in events {
                    let delivery = InsertTransport::insert(PersistentDelivery::from(item));
                    if delivery.sequence() != expected.next() {
                        break;
                    }
                    expected = expected.next();
                    deliveries.push(delivery);
                }
                page_span.record("delivered", deliveries.len());
                page_span.record("waiters", waiters.load(Ordering::Relaxed));
                Ok((deliveries, returned))
            },
        )
        .await
    }

    async fn load_with<F, Fut>(
        &self,
        key: PageKey,
        resolved: &broadcast::Sender<EventSequence>,
        fetch: F,
    ) -> PageOutcome<P>
    where
        F: FnOnce(Arc<AtomicUsize>) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<(Vec<InsertTransport<P>>, usize), ()>>
            + Send
            + 'static,
    {
        let mut rx = {
            let mut map = self.lock();
            if let Some(existing) = map.get(&key) {
                existing.waiters.fetch_add(1, Ordering::Relaxed);
                existing.result_rx.clone()
            } else {
                let (tx, rx) = watch::channel(None);
                let waiters = Arc::new(AtomicUsize::new(1));
                map.insert(
                    key,
                    InFlightPage {
                        result_rx: rx.clone(),
                        waiters: waiters.clone(),
                    },
                );
                let in_flight = self.in_flight.clone();
                let resolved = resolved.clone();
                // Detached so cancelling the initiating waiter never aborts a
                // shared page load still awaited by other listeners.
                tokio::spawn(async move {
                    let cleanup = RemoveInFlightOnDrop { in_flight, key };
                    // Subscribe *before* the fetch begins so any resolution
                    // landing while the query runs is visible even to waiters
                    // that joined after the query started.
                    let mut pre_read_wakeup = resolved.subscribe();
                    let outcome = match fetch(waiters).await {
                        Ok((deliveries, returned)) => {
                            let end_sequence = deliveries
                                .last()
                                .map_or(key.0, |delivery| delivery.sequence());
                            let next_needed = end_sequence.next();
                            let mut resolved_during_read = false;
                            loop {
                                match pre_read_wakeup.try_recv() {
                                    Ok(seq) if seq == next_needed => {
                                        resolved_during_read = true;
                                        break;
                                    }
                                    Ok(_) => {}
                                    Err(broadcast::error::TryRecvError::Lagged(_)) => {
                                        resolved_during_read = true;
                                        break;
                                    }
                                    Err(broadcast::error::TryRecvError::Empty)
                                    | Err(broadcast::error::TryRecvError::Closed) => break,
                                }
                            }
                            Ok(SharedPage {
                                deliveries: Arc::new(deliveries),
                                returned,
                                resolved_during_read,
                            })
                        }
                        Err(()) => Err(()),
                    };
                    // Remove before waking waiters so an immediate retry starts
                    // a fresh load rather than observing this completed entry.
                    drop(cleanup);
                    let _ = tx.send(Some(outcome));
                });
                rx
            }
        };

        match rx.wait_for(|outcome| outcome.is_some()).await {
            Ok(guard) => guard.as_ref().expect("wait_for guarantees Some").clone(),
            Err(_) => Err(()),
        }
    }
}

/// Put one row into the cache and collect whatever contiguous run it completes.
///
/// Every row the loop receives, from any source, passes through here. It never
/// skips a row above the cursor on age (see the threshold below), and it never
/// *holds* one more than `forward_bound` above the cursor: such a row is
/// committed, advances the head, and is read back when the cursor arrives.
/// `held_back_high` records the highest such row, so the loop knows committed
/// rows exist that the cache does not hold.
///
/// Newly broadcast events and resolved sequence hints are appended to
/// `broadcast_out` and `resolved_out` rather than emitted inline so the caller
/// can publish the updated cache snapshot *before* broadcasting events or
/// waking parked backfills (see [`publish_batch`]).
#[allow(clippy::too_many_arguments)]
fn insert_into_cache_and_maybe_broadcast<P>(
    cache: imbl::OrdMap<EventSequence, InsertTransport<P>>,
    event: InsertTransport<P>,
    highest_known_sequence: &AtomicU64,
    broadcast_out: &mut Vec<InsertTransport<P>>,
    resolved_out: &mut Vec<EventSequence>,
    mut last_broadcast_sequence: EventSequence,
    cache_size: usize,
    forward_bound: u64,
    held_back_high: &mut EventSequence,
) -> (
    imbl::OrdMap<EventSequence, InsertTransport<P>>,
    EventSequence,
)
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    use std::ops::Bound;

    let sequence = event.sequence();
    // Every row entering the loop resolves its sequence for parked backfills,
    // even if held back above `forward_bound` and not stored in the cache.
    resolved_out.push(sequence);
    let highest_known = highest_known_sequence.load(Ordering::Relaxed);

    // Skip events that are too old to be useful, but never let the
    // threshold move past the broadcast cursor — events still required
    // for the contiguity loop to advance (sequence > last_broadcast_sequence)
    // must always reach the cache. Without this clamp, a burst that
    // advances `highest_known` ahead of `last_broadcast_sequence`
    // silently drops the events between them and permanently breaks
    // broadcast (see lana-bank#5035).
    let threshold = highest_known
        .saturating_sub(cache_size as u64)
        .min(u64::from(last_broadcast_sequence));
    if u64::from(sequence) <= threshold {
        return (cache, last_broadcast_sequence);
    }

    highest_known_sequence.fetch_max(u64::from(sequence), Ordering::AcqRel);

    // Too far above the cursor to hold: the row is committed and will be
    // read from the database when the cursor gets there.
    if u64::from(sequence) > u64::from(last_broadcast_sequence).saturating_add(forward_bound) {
        *held_back_high = (*held_back_high).max(sequence);
        return (cache, last_broadcast_sequence);
    }

    let cache = cache.alter(|existing| existing.or(Some(event)), sequence);

    for (seq, evt) in cache.range((Bound::Excluded(last_broadcast_sequence), Bound::Unbounded)) {
        if *seq != last_broadcast_sequence.next() {
            record_sequence_gap(
                u64::from(last_broadcast_sequence),
                u64::from(*seq),
                highest_known_sequence.load(Ordering::Relaxed),
            );
            break;
        }
        last_broadcast_sequence = *seq;
        broadcast_out.push(evt.clone());
    }

    (cache, last_broadcast_sequence)
}

/// Publish a batch of cache insertions in strict visibility order:
///
/// 1. Expose the updated `imbl::OrdMap` to in-flight backfills via `live_cache_tx`
///    (O(1) structural clone).
/// 2. Broadcast newly contiguous rows and advance `broadcast_head` under
///    [`BroadcastGate`].
/// 3. Emit sequence resolution hints so any parked backfill woken by `resolved`
///    already sees the new rows in `live_cache`.
fn publish_batch<P>(
    persistent_cache: &imbl::OrdMap<EventSequence, InsertTransport<P>>,
    live_cache_tx: &watch::Sender<imbl::OrdMap<EventSequence, InsertTransport<P>>>,
    broadcast: &BroadcastGate<P>,
    resolved: &broadcast::Sender<EventSequence>,
    broadcast_batch: &mut Vec<InsertTransport<P>>,
    resolved_batch: &mut Vec<EventSequence>,
    last_broadcast_sequence: EventSequence,
) where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    live_cache_tx.send_replace(persistent_cache.clone());
    broadcast.publish(broadcast_batch, last_broadcast_sequence);
    if resolved.receiver_count() > 0 {
        for sequence in resolved_batch.drain(..) {
            let _ = resolved.send(sequence);
        }
    } else {
        resolved_batch.clear();
    }
}

/// Drop history — rows at or below the cursor — down to `low_water` once the
/// cache passes `high_water`. Never evicts a row above the cursor: those are
/// committed rows the contiguity loop still needs.
fn trim_history<P>(
    cache: imbl::OrdMap<EventSequence, InsertTransport<P>>,
    cursor: EventSequence,
    high_water: usize,
    low_water: usize,
) -> imbl::OrdMap<EventSequence, InsertTransport<P>>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    if cache.len() <= high_water {
        return cache;
    }
    let to_remove = cache.len() - low_water;
    let Some((&split_key, _)) = cache.iter().nth(to_remove) else {
        return cache;
    };
    // The split key itself is dropped with everything below it, so clamping
    // to the cursor keeps every key above it.
    let split_key = split_key.min(cursor);
    let (_, right) = cache.split(&split_key);
    right
}

/// Capacity of an insert-lane backfill channel: `page_size * read_ahead`
/// events, with `0` read as `1` on both factors.
fn backfill_channel_capacity(page_size: usize, read_ahead: usize) -> usize {
    page_size.max(1).saturating_mul(read_ahead.max(1))
}

#[derive(Debug)]
pub struct PersistentOutboxEventCache<P, Tables>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    highest_known_sequence: Arc<AtomicU64>,
    broadcast: Arc<BroadcastGate<P>>,
    backfill_request_send: mpsc::UnboundedSender<(EventSequence, mpsc::Sender<InsertTransport<P>>)>,
    backfill_buffer_size: usize,
    cache_fill_sender: mpsc::Sender<InsertTransport<P>>,
    feeder: CacheFeeder<P>,
    _cache_loop_handle: OwnedTaskHandle,
    _feeder_handle: OwnedTaskHandle,
    _phantom: std::marker::PhantomData<Tables>,
}

impl<P, Tables> PersistentOutboxEventCache<P, Tables>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
    Tables: crate::tables::MailboxTables,
{
    pub fn handle(&self) -> CacheHandle<P> {
        let (receiver, initial_head) = self.broadcast.subscribe();
        let broadcast_head = self.broadcast.head_counter();
        LaneHandle::new(
            broadcast_head.clone(),
            receiver,
            self.backfill_request_send.clone(),
            self.backfill_buffer_size,
        )
        .with_initial_head(initial_head)
        .with_live_tip(self.highest_known_sequence.clone())
        .with_upstream(Upstream {
            source_head: self.highest_known_sequence.clone(),
            derived_through: broadcast_head,
        })
    }

    /// The insert lane's head counter, shared, for a lane derived from it.
    pub(crate) fn head_counter(&self) -> Arc<AtomicU64> {
        self.highest_known_sequence.clone()
    }

    pub fn cache_fill_sender(&self) -> mpsc::Sender<InsertTransport<P>> {
        self.cache_fill_sender.clone()
    }

    /// The hook's entire cache-facing surface — see [`CacheFeeder::accept`].
    pub(crate) fn feeder(&self) -> CacheFeeder<P> {
        self.feeder.clone()
    }

    pub async fn init(
        pool: &sqlx::PgPool,
        config: &MailboxConfig,
        persistent_notification_rx: mpsc::Receiver<NotifyMessage>,
        gap_fill_tx: mpsc::UnboundedSender<GapFillRequest>,
    ) -> Result<Self, sqlx::Error> {
        let (backfill_send, backfill_recv) = mpsc::unbounded_channel();
        // Bounded and awaited: every producer (database reader, gap filler,
        // notified-range fetch) is paced by the cache loop, and nothing is
        // ever dropped.
        let (cache_fill_send, cache_fill_recv) =
            mpsc::channel::<InsertTransport<P>>(config.backfill_page_size.max(1));
        // Wake-ups for parked backfills: sequence numbers only, never rows, so
        // a lagged receiver loses a hint (the probe backstops it), not data.
        let (resolved_tx, _) = broadcast::channel::<EventSequence>(1024);

        let initial_sequence = Tables::highest_known_persistent_sequence(pool).await?;
        let highest_known_sequence = Arc::new(AtomicU64::from(u64::from(initial_sequence)));
        let broadcast = Arc::new(BroadcastGate::new(
            config.event_buffer_size,
            initial_sequence,
        ));

        let window = ForwardWindow::new(config.forward_window, initial_sequence);

        let (feeder, feeder_handle, feeder_task) = feeder::spawn::<P, Tables>(
            pool.clone(),
            cache_fill_send.clone(),
            window.clone(),
            highest_known_sequence.clone(),
            config,
        );

        let cache_loop_handle = Self::spawn_cache_loop(
            pool,
            config,
            broadcast.clone(),
            highest_known_sequence.clone(),
            window,
            resolved_tx,
            backfill_recv,
            cache_fill_recv,
            cache_fill_send.clone(),
            persistent_notification_rx,
            gap_fill_tx,
            feeder_handle,
        )
        .await?;

        let ret = Self {
            highest_known_sequence,
            broadcast,
            backfill_request_send: backfill_send,
            backfill_buffer_size: backfill_channel_capacity(
                config.backfill_page_size,
                config.backfill_read_ahead,
            ),
            cache_fill_sender: cache_fill_send,
            feeder,
            _cache_loop_handle: cache_loop_handle,
            _feeder_handle: feeder_task,
            _phantom: std::marker::PhantomData,
        };
        Ok(ret)
    }

    /// How long a parked backfill waits before re-reading regardless of
    /// wake-up signals, and how long it backs off after a transient page
    /// read error. The sequence-hint wake-up makes typical resumption
    /// immediate; this interval only bounds the lost-signal worst case.
    const BACKFILL_RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

    /// Park a stalled backfill until its needed sequence plausibly
    /// resolved: woken by that exact sequence being hinted by the cache loop
    /// (every resolution path passes through it — the forward window,
    /// notification fetch, the GapFiller's placeholders and compensations,
    /// database catch-up), or, once the retry interval elapses, by an
    /// authoritative index probe as the lost-signal backstop. The wake-up
    /// is a hint, never trusted as data; the probe is the one that decides,
    /// which keeps a park behind a slow or abandoned sequence costing one
    /// index lookup per interval. A failed probe returns rather than
    /// retries — the caller's re-read has its own backoff.
    ///
    /// Takes a receiver the caller subscribed **before** the page read
    /// that discovered the gap (and thus before any fill request it sent):
    /// a broadcast receiver only sees messages sent after `subscribe()`,
    /// so a late subscription would let the resolving delivery slip into
    /// the gap between request and park — anything resolved before the
    /// subscription is instead visible to the page read itself.
    async fn park_until_resolved(
        pool: &sqlx::PgPool,
        mut wakeup: broadcast::Receiver<EventSequence>,
        needed: EventSequence,
    ) {
        loop {
            let deadline = tokio::time::Instant::now() + Self::BACKFILL_RETRY_INTERVAL;
            loop {
                match tokio::time::timeout_at(deadline, wakeup.recv()).await {
                    Ok(Ok(sequence)) if sequence == needed => return,
                    Ok(Ok(_)) => {}
                    // Dropped wake-ups are still only hints: re-subscribe at
                    // the tail, then let the probe decide. A resolution
                    // inside the lost window is visible to the probe, one
                    // after it to the fresh receiver.
                    Ok(Err(broadcast::error::RecvError::Lagged(_))) => {
                        wakeup = wakeup.resubscribe();
                        break;
                    }
                    Ok(Err(broadcast::error::RecvError::Closed)) => return,
                    Err(_) => break,
                }
            }
            match Tables::sequence_present(pool, needed).await {
                Ok(false) => continue,
                // Landed, or the probe failed — the caller re-reads and decides.
                Ok(true) | Err(_) => return,
            }
        }
    }

    /// Serve one backfill request: deliver `(start_after, highest]` to the
    /// listener **in order, gap-free, in a single request**. The
    /// listener-facing contract is deliberately simple — one request per
    /// range, ever — so every gap condition is handled (or waited out)
    /// here rather than leaking to the listener:
    ///
    /// - Historical gaps (allocated before the cache loop started) are
    ///   reported to the [`GapFiller`](crate::out::gap_fill::GapFiller),
    ///   which merges overlapping requests from concurrent backfills into
    ///   one proof-gated, batch-capped, cluster-deduped fill; its
    ///   placeholders land on the cache-fill stream, wake the park below,
    ///   and the next page read delivers them in order.
    /// - Young frontier gaps (an in-flight or just-failed writer) are
    ///   **parked on**, never reported: the writer commits, the GapFiller
    ///   compensates the rollback, or its grace-gated stall episode fills
    ///   the gap once provably abandoned — all of which land on the
    ///   cache-fill stream and wake the park. Liveness holds because the
    ///   central broadcast cursor sweeps every sequence: any gap this task
    ///   can park on is at or below a stall the cache loop reports.
    /// - Transient read errors back off and retry. Nothing terminates the
    ///   request short of range-complete or the listener going away.
    #[allow(clippy::too_many_arguments)]
    async fn handle_backfill_request(
        pool: sqlx::PgPool,
        start_after: EventSequence,
        sender: mpsc::Sender<InsertTransport<P>>,
        live_cache: watch::Receiver<imbl::OrdMap<EventSequence, InsertTransport<P>>>,
        page_coalescer: BackfillPageCoalescer<P>,
        resolved: broadcast::Sender<EventSequence>,
        highest: EventSequence,
        page_size: usize,
        init_head: u64,
        gap_fill_tx: mpsc::UnboundedSender<GapFillRequest>,
    ) {
        use std::ops::Bound;

        let mut current_sequence = start_after;

        while current_sequence < highest {
            // Serve straight from the latest cache snapshot while it holds the
            // next contiguous run — no DB round trip. Refreshing each iteration
            // lets a parked task consume rows that arrived while it waited.
            let cache_snapshot = live_cache.borrow().clone();
            if cache_snapshot.contains_key(&current_sequence.next()) {
                for (_, event) in
                    cache_snapshot.range((Bound::Excluded(current_sequence), Bound::Unbounded))
                {
                    if event.sequence() != current_sequence.next() {
                        break;
                    }
                    if sender.send(event.clone()).await.is_err() {
                        return;
                    }
                    current_sequence = event.sequence();
                    if current_sequence >= highest {
                        break;
                    }
                }
                continue;
            }

            // Don't spend a query without demand: a listener that has stopped
            // polling parks the reader here rather than materialising a page
            // nobody will take. A gate only, never a size (see
            // `backfill_page_size`); dropping the permit returns the slot.
            match sender.reserve().await {
                Ok(permit) => drop(permit),
                Err(_) => return,
            }

            // Subscribe before the page read (and the Historical request
            // below) so no resolution falls between them, but after the
            // demand gate — `reserve` blocks as long as the consumer takes,
            // and a receiver held across that wait enters the park lagged.
            let wakeup = resolved.subscribe();

            let select_from = current_sequence;
            let page = match page_coalescer
                .load_page::<Tables>(&pool, select_from, page_size, &resolved)
                .await
            {
                Ok(page) => page,
                Err(()) => {
                    tokio::time::sleep(Self::BACKFILL_RETRY_INTERVAL).await;
                    continue;
                }
            };

            let mut delivered = 0;
            for delivery in page.deliveries.iter() {
                if delivery.sequence() != current_sequence.next() {
                    break;
                }
                if sender.send(delivery.clone()).await.is_err() {
                    return;
                }
                current_sequence = current_sequence.next();
                delivered += 1;
                if current_sequence >= highest {
                    break;
                }
            }
            if current_sequence >= highest {
                break;
            }
            if delivered == page.returned && page.returned == page_size {
                // Full contiguous page — more may follow immediately.
                continue;
            }

            let needed = current_sequence.next();
            if page.resolved_during_read || live_cache.borrow().contains_key(&needed) {
                continue;
            }

            // Stalled on a gap at `needed`. Historical gaps (allocated before
            // the cache loop started — e.g. rolled back with no process
            // observing the frontier at the time) are reported to the
            // GapFiller; young frontier gaps are not (the cache loop reports
            // the cursor's stall, and this task never decides fills). Either
            // way, park until the resolution lands on the cache-fill stream,
            // then re-check the live cache (or re-read if held back).
            let next_needed = u64::from(needed);
            if next_needed <= init_head {
                let fill_to = init_head.min(u64::from(select_from) + page_size as u64);
                if next_needed <= fill_to {
                    match Tables::missing_sequences(
                        &pool,
                        current_sequence,
                        EventSequence::from(fill_to),
                    )
                    .await
                    {
                        Ok(missing) if !missing.is_empty() => {
                            let _ = gap_fill_tx.send(GapFillRequest::Historical(missing));
                        }
                        Ok(_) => {}
                        Err(e) => record_backfill_failed(e, next_needed),
                    }
                }
            }
            Self::park_until_resolved(&pool, wakeup, needed).await;
        }
    }

    /// Fetch the notified-but-uncached range with a SELECT-only scan. Never
    /// writes placeholders: sequences absent from the result belong to
    /// transactions that were still in flight when the notification was
    /// sent and remain the grace-period gap fill's responsibility.
    async fn fetch_notified_range(
        pool: sqlx::PgPool,
        after: EventSequence,
        up_to: EventSequence,
        cache_fill_sender: mpsc::Sender<InsertTransport<P>>,
    ) {
        if let Ok(events) = Tables::load_events_in_range::<P>(&pool, after, up_to).await {
            for item in events {
                // Awaited: the cache loop paces this. An error means the loop
                // is gone, so there is nobody to fill.
                if cache_fill_sender
                    .send(InsertTransport::insert(PersistentDelivery::from(item)))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
    }

    /// Authoritative head read (the O(1) sequence `last_value` query).
    /// Logs and returns `None` on failure so callers skip their advance.
    async fn read_confirmed_head(pool: &sqlx::PgPool) -> Option<EventSequence> {
        match Tables::highest_known_persistent_sequence(pool).await {
            Ok(head) => Some(head),
            Err(e) => {
                record_resync_failed(e);
                None
            }
        }
    }

    /// Parse a `{min_sequence, max_sequence}` notification (emitted per
    /// debounce tick by each process's notifier, or in-transaction by
    /// bare-transaction publishes) and decide what must be fetched.
    /// Returns `None` for unparsable payloads.
    fn handle_notification(
        payload: &str,
        cache: &imbl::OrdMap<EventSequence, InsertTransport<P>>,
    ) -> Option<NotifiedRange> {
        #[derive(serde::Deserialize)]
        struct NotificationHeader {
            min_sequence: EventSequence,
            max_sequence: EventSequence,
        }

        let header: NotificationHeader = serde_json::from_str(payload).ok()?;

        let mut missing_sequences = (u64::from(header.min_sequence)
            ..=u64::from(header.max_sequence))
            .map(EventSequence::from)
            .filter(|sequence| !cache.contains_key(sequence));

        let missing = missing_sequences.next().map(|first| {
            let last = missing_sequences.next_back().unwrap_or(first);
            (
                EventSequence::from(u64::from(first).saturating_sub(1)),
                last,
            )
        });

        Some(NotifiedRange {
            min_sequence: header.min_sequence,
            max_sequence: header.max_sequence,
            missing,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn spawn_cache_loop(
        pool: &sqlx::PgPool,
        config: &MailboxConfig,
        broadcast: Arc<BroadcastGate<P>>,
        highest_known_sequence: Arc<AtomicU64>,
        window: ForwardWindow<P>,
        resolved: broadcast::Sender<EventSequence>,
        mut backfill_request: mpsc::UnboundedReceiver<(
            EventSequence,
            mpsc::Sender<InsertTransport<P>>,
        )>,
        mut cache_fill_receiver: mpsc::Receiver<InsertTransport<P>>,
        cache_fill_sender: mpsc::Sender<InsertTransport<P>>,
        mut notification_receiver: mpsc::Receiver<NotifyMessage>,
        gap_fill_tx: mpsc::UnboundedSender<GapFillRequest>,
        mut feeder: FeederHandle,
    ) -> Result<OwnedTaskHandle, sqlx::Error> {
        let pool = pool.clone();

        let cache_size = config.event_cache_size;
        let backfill_page_size = config.backfill_page_size.max(1);
        let page = config.feed_page_size();
        let forward_bound = config.cache_forward_bound();
        let high_water = cache_size * (100 + config.event_cache_trim_percent as usize) / 100;
        let low_water = cache_size * (100 - config.event_cache_trim_percent as usize) / 100;
        let idle_resync_interval = config.idle_resync_interval;

        let initial_sequence = EventSequence::from(highest_known_sequence.load(Ordering::Relaxed));

        let handle = spawn_supervised("obix::persistent_cache_loop", async move {
            let mut persistent_cache: imbl::OrdMap<EventSequence, InsertTransport<P>> =
                imbl::OrdMap::new();
            let (live_cache_tx, _) = watch::channel(persistent_cache.clone());
            let page_coalescer = BackfillPageCoalescer::<P>::new();
            let mut broadcast_batch: Vec<InsertTransport<P>> = Vec::new();
            let mut resolved_batch: Vec<EventSequence> = Vec::new();
            let mut last_broadcast_sequence = initial_sequence;
            let mut stall = StallTracker::default();
            // Bound for backfill's historical classification: every
            // sequence <= the head read at init was allocated before this
            // loop started.
            let init_head = u64::from(initial_sequence);
            let mut last_progress_at = tokio::time::Instant::now();
            // Rows the window shed that no `window_shed` span has reported
            // yet, and when one last did: at most one report per second.
            let mut shed_unreported: u64 = 0;
            // The highest sequence known committed that the cache does not
            // hold: a notified range the loop chose not to fetch, or a row it
            // declined to hold this far above the cursor. Only ever a
            // clamped, confirmed value (a notification payload is
            // unauthenticated).
            let mut notified_high = initial_sequence;
            let mut last_shed_report: Option<tokio::time::Instant> = None;

            loop {
                tokio::select! {
                    biased;

                    result = backfill_request.recv() => {
                        match result {
                            Some((start_after, sender)) => {
                                // Only sequences up to `last_broadcast_sequence`
                                // have been broadcast (or existed before boot);
                                // anything above will arrive on the live
                                // broadcast stream once contiguous.
                                let highest = last_broadcast_sequence;

                                tokio::spawn(Self::handle_backfill_request(
                                    pool.clone(),
                                    start_after,
                                    sender,
                                    live_cache_tx.subscribe(),
                                    page_coalescer.clone(),
                                    resolved.clone(),
                                    highest,
                                    backfill_page_size,
                                    init_head,
                                    gap_fill_tx.clone(),
                                ));
                            }
                            None => {
                                record_backfill_channel_closed();
                                break;
                            }
                        }
                        continue;
                    }

                    // No `continue` on either report: both fall through to
                    // the decision block, which re-runs the rule against a
                    // fresh front instead of waiting for an unrelated wake.
                    report = feeder.next_report() => {
                        match report {
                            FeederReport::CaughtUp(outcome) => {
                                if stall.catch_up_finished(outcome) {
                                    let _ = gap_fill_tx.send(GapFillRequest::StallCleared);
                                }
                            }
                            FeederReport::Gone => {
                                record_feeder_gone();
                                break;
                            }
                        }
                    }

                    // Only wakes the loop: the window is drained below, at the
                    // bottom, because this select is `biased` and a
                    // permanently ready arm would starve the arms after it.
                    _ = window.woken() => {}

                    result = cache_fill_receiver.recv() => {
                        match result {
                            Some(event) => {
                                let watermark_before =
                                    highest_known_sequence.load(Ordering::Relaxed);

                                (persistent_cache, last_broadcast_sequence) =
                                    insert_into_cache_and_maybe_broadcast(
                                        persistent_cache,
                                        event,
                                        &highest_known_sequence,
                                        &mut broadcast_batch,
                                        &mut resolved_batch,
                                        last_broadcast_sequence,
                                        cache_size,
                                        forward_bound,
                                        &mut notified_high,
                                    );

                                while let Ok(event) = cache_fill_receiver.try_recv() {
                                    (persistent_cache, last_broadcast_sequence) =
                                        insert_into_cache_and_maybe_broadcast(
                                            persistent_cache,
                                            event,
                                            &highest_known_sequence,
                                            &mut broadcast_batch,
                                            &mut resolved_batch,
                                            last_broadcast_sequence,
                                            cache_size,
                                            forward_bound,
                                            &mut notified_high,
                                        );
                                }

                                publish_batch(
                                    &persistent_cache,
                                    &live_cache_tx,
                                    &broadcast,
                                    &resolved,
                                    &mut broadcast_batch,
                                    &mut resolved_batch,
                                    last_broadcast_sequence,
                                );

                                if highest_known_sequence.load(Ordering::Relaxed)
                                    > watermark_before
                                {
                                    last_progress_at = tokio::time::Instant::now();
                                }
                            }
                            None => {
                                record_cache_fill_closed();
                                break;
                            }
                        }
                    }

                    result = notification_receiver.recv() => {
                        match result {
                            Some(message) => {
                                let mut resync_needed = false;
                                let mut fetch_range: Option<(EventSequence, EventSequence)> = None;
                                let mut claimed_head: Option<EventSequence> = None;
                                let mut notified_endpoints: Vec<EventSequence> = Vec::new();
                                let mut messages = vec![message];
                                while let Ok(message) = notification_receiver.try_recv() {
                                    messages.push(message);
                                }
                                for message in messages {
                                    match message {
                                        NotifyMessage::Notification(notification) => {
                                            if let Some(notified) = Self::handle_notification(
                                                notification.payload(),
                                                &persistent_cache,
                                            ) {
                                                // Claims a sequence at or past
                                                // the hole landed: retry a
                                                // stale exhaustion.
                                                if notified.min_sequence
                                                    <= last_broadcast_sequence.next()
                                                {
                                                    stall.rearm_exhaustion();
                                                }
                                                // NOT applied to
                                                // highest_known_sequence yet —
                                                // see the clamp below.
                                                claimed_head = Some(match claimed_head {
                                                    Some(max) => max.max(notified.max_sequence),
                                                    None => notified.max_sequence,
                                                });
                                                if let Some((after, up_to)) = notified.missing {
                                                    notified_endpoints.push(notified.min_sequence);
                                                    if notified.max_sequence
                                                        != notified.min_sequence
                                                    {
                                                        notified_endpoints
                                                            .push(notified.max_sequence);
                                                    }
                                                    fetch_range = Some(match fetch_range {
                                                        Some((lo, hi)) => {
                                                            (lo.min(after), hi.max(up_to))
                                                        }
                                                        None => (after, up_to),
                                                    });
                                                }
                                            }
                                        }
                                        NotifyMessage::Resync => {
                                            resync_needed = true;
                                            stall.rearm_exhaustion();
                                        }
                                    }
                                }

                                // A NOTIFY payload is unauthenticated: any role able to
                                // connect to this database can signal any channel. A
                                // forged {min, max} claiming a huge max_sequence must
                                // neither advance highest_known_sequence to a phantom
                                // value (which would pin the gap-fill loop below,
                                // grinding a fill query every second forever) NOR drive
                                // an unbounded range scan — the same forged
                                // {min:1, max:i64::MAX} would otherwise spawn a
                                // fetch_notified_range(0, i64::MAX) streaming the
                                // entire table tail through cache_fill on every forgery.
                                //
                                // Both the head advance and the fetch up_to are clamped
                                // to the sequence's authoritative last_value, which is
                                // >= any legitimately notified sequence (so free for
                                // real notifications, protective for forged ones).
                                //
                                // last_value advances at nextval (pre-commit), so a
                                // forged claim inside (committed_head, last_value]
                                // still passes the clamp and can trigger a grace-period
                                // gap-fill episode against in-flight sequences — but
                                // that work is bounded by last_value, read-only until
                                // the sequences are provably abandoned (the xmin-
                                // horizon proof), and batch-capped once they are, so
                                // it never rewrites committed rows and never blocks on
                                // a live writer: in-flight writers resolve the gap by
                                // committing, aborted ones become provably lost the
                                // moment they end. On a transient head-read failure
                                // the fetch is skipped (rather than fired unclamped);
                                // a subsequent notification or resync retries.
                                let current_head =
                                    highest_known_sequence.load(Ordering::Relaxed);
                                let claim_advances = claimed_head
                                    .is_some_and(|claimed| u64::from(claimed) > current_head);
                                if (claim_advances || resync_needed || fetch_range.is_some())
                                    && let Some(head) = Self::read_confirmed_head(&pool).await
                                {
                                    last_progress_at = tokio::time::Instant::now();
                                    let confirmed_head = claimed_head
                                        .map(|claimed| {
                                            EventSequence::from(
                                                u64::from(claimed)
                                                    .min(u64::from(head)),
                                            )
                                        })
                                        .unwrap_or(head);
                                    highest_known_sequence.fetch_max(
                                        u64::from(confirmed_head),
                                        Ordering::AcqRel,
                                    );
                                    if let Some((after, up_to)) = fetch_range {
                                        let clamped_up_to = EventSequence::from(
                                            u64::from(up_to)
                                                .min(u64::from(confirmed_head)),
                                        );
                                        if u64::from(after)
                                            < u64::from(clamped_up_to)
                                        {
                                            let width = u64::from(clamped_up_to)
                                                - u64::from(after);
                                            // Next to the cursor: nobody else
                                            // will get there first.
                                            let near = u64::from(after)
                                                <= u64::from(last_broadcast_sequence)
                                                    + backfill_page_size as u64;
                                            if width <= page as u64 && near {
                                                tokio::spawn(Self::fetch_notified_range(
                                                    pool.clone(),
                                                    after,
                                                    clamped_up_to,
                                                    cache_fill_sender.clone(),
                                                ));
                                            } else {
                                                // Wider than a feed page, or
                                                // far above the cursor: not
                                                // fetched. The paced reader
                                                // (or the cursor's arrival)
                                                // reads it. Re-armed only as
                                                // this reaches back.
                                                if u64::from(after)
                                                    <= u64::from(last_broadcast_sequence)
                                                {
                                                    stall.rearm_exhaustion();
                                                }
                                                // Committed, and not in memory:
                                                // any notified endpoint above
                                                // the cursor that neither the
                                                // cache nor the forward window
                                                // holds belongs to a remote
                                                // commit (or a shed local row,
                                                // already tracked there).
                                                // Checked against the window
                                                // directly rather than
                                                // `claim_advances`, because a
                                                // local commit or head resync
                                                // can already have moved
                                                // `highest_known_sequence` past
                                                // a remote notification.
                                                if let Some(unheld) = window.highest_unheld(
                                                    notified_endpoints
                                                        .iter()
                                                        .map(|&seq| {
                                                            EventSequence::from(
                                                                u64::from(seq)
                                                                    .min(u64::from(confirmed_head)),
                                                            )
                                                        })
                                                        .filter(|&seq| {
                                                            seq > last_broadcast_sequence
                                                                && !persistent_cache
                                                                    .contains_key(&seq)
                                                        }),
                                                ) {
                                                    notified_high = notified_high.max(unheld);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            None => {
                                record_notification_channel_closed();
                                break;
                            }
                        }
                    }

                    _ = tokio::time::sleep_until(last_progress_at + idle_resync_interval) => {
                        if let Some(head) = Self::read_confirmed_head(&pool).await {
                            highest_known_sequence.fetch_max(
                                u64::from(head),
                                Ordering::AcqRel,
                            );
                        }
                        stall.rearm();
                        last_progress_at = tokio::time::Instant::now();
                    }
                }

                // All fill policy (grace, abandonment proof, batching,
                // cluster dedup) stays in the GapFiller; this loop only
                // observes its own cursor and who owns progress toward it.
                // Local commits: the contiguous run from `cursor + 1`, straight
                // into the cache. No page acknowledgement, no timeout. Drained
                // here rather than in a select arm (see `window.woken()`).
                let run = window.take_run(last_broadcast_sequence, page);
                if let (Some(first), Some(last)) = (run.first(), run.last()) {
                    let _span = tracing::info_span!(
                        "obix.persistent_cache.memory_feed",
                        first = u64::from(first.sequence()),
                        last = u64::from(last.sequence()),
                        rows = run.len() as u64,
                    )
                    .entered();
                    for row in run {
                        (persistent_cache, last_broadcast_sequence) =
                            insert_into_cache_and_maybe_broadcast(
                                persistent_cache,
                                row,
                                &highest_known_sequence,
                                &mut broadcast_batch,
                                &mut resolved_batch,
                                last_broadcast_sequence,
                                cache_size,
                                forward_bound,
                                &mut notified_high,
                            );
                    }
                    publish_batch(
                        &persistent_cache,
                        &live_cache_tx,
                        &broadcast,
                        &resolved,
                        &mut broadcast_batch,
                        &mut resolved_batch,
                        last_broadcast_sequence,
                    );
                    last_progress_at = tokio::time::Instant::now();
                }

                // All fill policy (grace, abandonment proof, batching,
                // cluster dedup) stays in the GapFiller; this loop only
                // observes its own cursor and who owns progress toward it.
                let cursor = last_broadcast_sequence;
                feeder.cursor_reached(cursor);
                window.publish_cursor(cursor);
                let head = EventSequence::from(highest_known_sequence.load(Ordering::Relaxed));
                let memory_next = window.front_after(cursor);
                if memory_next == Some(cursor.next()) {
                    // A capped run left more behind it.
                    window.wake();
                }

                shed_unreported += window.take_shed();
                if shed_unreported > 0
                    && last_shed_report
                        .is_none_or(|at| at.elapsed() >= std::time::Duration::from_secs(1))
                {
                    record_window_shed(shed_unreported, u64::from(cursor), u64::from(head));
                    shed_unreported = 0;
                    last_shed_report = Some(tokio::time::Instant::now());
                }

                let lag = CursorLag {
                    cursor,
                    behind: cursor.next() <= head && !persistent_cache.contains_key(&cursor.next()),
                    distance: distance_to_unfed(cursor, head, memory_next),
                    memory_next,
                    committed_ahead: window.shed_ahead_of(cursor) || notified_high > cursor,
                };

                match StallAction::determine(&lag, &stall, page as u64) {
                    StallAction::Nothing => {}
                    StallAction::ClearStall => {
                        stall.cleared();
                        let _ = gap_fill_tx.send(GapFillRequest::StallCleared);
                    }
                    StallAction::RequestCatchUp => {
                        // Deliberately not `cleared()`: starting a catch-up
                        // is not progress, and an episode already working
                        // this position must keep its grace clock.
                        feeder.request_catch_up();
                        stall.catch_up_requested();
                    }
                    StallAction::ReportStall => {
                        let _ = gap_fill_tx.send(GapFillRequest::Stalled(cursor));
                        stall.reported_at(cursor);
                    }
                }

                let len_before_trim = persistent_cache.len();
                persistent_cache = trim_history(
                    persistent_cache,
                    last_broadcast_sequence,
                    high_water,
                    low_water,
                );
                if persistent_cache.len() != len_before_trim {
                    live_cache_tx.send_replace(persistent_cache.clone());
                }
            }
        });
        Ok(OwnedTaskHandle::new(handle))
    }
}

#[tracing::instrument(name = "obix.persistent_cache.sequence_gap", level = "warn")]
fn record_sequence_gap(last_broadcast_sequence: u64, next_in_cache: u64, highest_known: u64) {}

/// Committed local rows the forward window did not hold: they are read back
/// from the database. Sequence numbers and counts only.
#[tracing::instrument(name = "obix.persistent_cache.window_shed", level = "warn")]
fn record_window_shed(rows: u64, last_broadcast_sequence: u64, highest_known: u64) {}

#[tracing::instrument(name = "obix.persistent_cache.no_receivers", level = "warn")]
fn record_no_receivers(sequence: u64) {}

#[tracing::instrument(
    name = "obix.persistent_cache.backfill_failed",
    level = "warn",
    skip_all,
    fields(
        error = tracing::field::Empty,
        error.lane = tracing::field::Empty,
        error.code = tracing::field::Empty,
        error.level = tracing::field::Empty,
        exception.message = tracing::field::Empty,
        exception.type = tracing::field::Empty,
        current_sequence = current_sequence,
    ),
)]
fn record_backfill_failed(fault: impl Into<ObixFault>, current_sequence: u64) {
    fault.into().record(&tracing::Span::current());
}

#[tracing::instrument(
    name = "obix.persistent_cache.backfill_channel_closed",
    level = "error",
    fields(otel.status_code = "ERROR"),
)]
fn record_backfill_channel_closed() {}

#[tracing::instrument(
    name = "obix.persistent_cache.cache_fill_closed",
    level = "error",
    fields(otel.status_code = "ERROR"),
)]
fn record_cache_fill_closed() {}

#[tracing::instrument(
    name = "obix.persistent_cache.notification_channel_closed",
    level = "error",
    fields(otel.status_code = "ERROR"),
)]
fn record_notification_channel_closed() {}

#[tracing::instrument(
    name = "obix.persistent_cache.feeder_gone",
    level = "error",
    fields(otel.status_code = "ERROR"),
)]
fn record_feeder_gone() {}

#[tracing::instrument(
    name = "obix.persistent_cache.resync_failed",
    level = "error",
    skip_all,
    fields(
        otel.status_code = "ERROR",
        error = tracing::field::Empty,
        error.lane = tracing::field::Empty,
        error.code = tracing::field::Empty,
        error.level = tracing::field::Empty,
        exception.message = tracing::field::Empty,
        exception.type = tracing::field::Empty,
    ),
)]
fn record_resync_failed(fault: impl Into<ObixFault>) {
    fault.into().record(&tracing::Span::current());
}

#[cfg(test)]
mod tests {
    use super::*;

    const THRESHOLD: u64 = 1000;

    #[test]
    fn backfill_channel_capacity_is_page_times_read_ahead_with_zero_as_one() {
        assert_eq!(backfill_channel_capacity(1000, 1), 1000);
        assert_eq!(backfill_channel_capacity(1000, 3), 3000);
        assert_eq!(backfill_channel_capacity(0, 3), 3);
        assert_eq!(backfill_channel_capacity(1000, 0), 1000);
        assert_eq!(backfill_channel_capacity(0, 0), 1);
        assert_eq!(backfill_channel_capacity(usize::MAX, 2), usize::MAX);
    }

    fn seq(n: u64) -> EventSequence {
        EventSequence::from(n)
    }

    /// Behind at `cursor`, `distance` from whatever memory cannot supply.
    fn behind(cursor: u64, distance: u64) -> CursorLag {
        CursorLag {
            cursor: seq(cursor),
            behind: true,
            distance,
            memory_next: None,
            committed_ahead: false,
        }
    }

    fn determine(lag: &CursorLag, stall: &StallTracker) -> StallAction {
        StallAction::determine(lag, stall, THRESHOLD)
    }

    /// Not behind, no stall previously reported: nothing to do.
    #[test]
    fn not_behind_and_clean_does_nothing() {
        let lag = CursorLag {
            behind: false,
            ..behind(10, 0)
        };
        assert_eq!(
            determine(&lag, &StallTracker::default()),
            StallAction::Nothing
        );
    }

    /// Not behind, but a stall was reported (the cursor just caught up to
    /// it): clear it.
    #[test]
    fn not_behind_with_reported_stall_clears_it() {
        let lag = CursorLag {
            behind: false,
            ..behind(10, 0)
        };
        let stall = StallTracker {
            reported: Some(seq(10)),
            ..Default::default()
        };
        assert_eq!(determine(&lag, &stall), StallAction::ClearStall);
    }

    /// A catch-up is already running: it owns progress, never report a
    /// stall out from under it.
    #[test]
    fn behind_with_catch_up_active_does_nothing() {
        let stall = StallTracker {
            catch_up_active: true,
            ..Default::default()
        };
        assert_eq!(
            determine(&behind(10, THRESHOLD * 5), &stall),
            StallAction::Nothing
        );
    }

    /// Distance at the threshold requests a catch-up rather than reporting a
    /// stall — the boundary is inclusive.
    #[test]
    fn distance_at_threshold_requests_catch_up() {
        assert_eq!(
            determine(&behind(10, THRESHOLD), &StallTracker::default()),
            StallAction::RequestCatchUp
        );
    }

    /// One below the threshold reports a stall instead — the boundary the
    /// test above pins is exact, not "roughly there".
    #[test]
    fn distance_below_threshold_reports_stall() {
        assert_eq!(
            determine(&behind(10, THRESHOLD - 1), &StallTracker::default()),
            StallAction::ReportStall
        );
    }

    /// Already reported at this exact cursor: don't resend every iteration.
    #[test]
    fn distance_below_threshold_already_reported_does_nothing() {
        let stall = StallTracker {
            reported: Some(seq(10)),
            ..Default::default()
        };
        assert_eq!(
            determine(&behind(10, THRESHOLD - 1), &stall),
            StallAction::Nothing
        );
    }

    /// A catch-up already proved this exact position a hole: past-threshold
    /// distance does not re-probe it every iteration, it falls back to the
    /// (unchanged) stall path.
    #[test]
    fn exhausted_at_cursor_falls_back_to_stall_report() {
        let stall = StallTracker {
            exhausted_at: Some(seq(10)),
            ..Default::default()
        };
        assert_eq!(
            determine(&behind(10, THRESHOLD * 5), &stall),
            StallAction::ReportStall
        );
    }

    /// The cursor moved past the position a prior catch-up exhausted: the
    /// stale exhaustion no longer applies, so a far-enough distance requests
    /// a fresh catch-up.
    #[test]
    fn exhausted_at_stale_position_requests_catch_up() {
        let stall = StallTracker {
            exhausted_at: Some(seq(3)),
            ..Default::default()
        };
        assert_eq!(
            determine(&behind(10, THRESHOLD * 5), &stall),
            StallAction::RequestCatchUp
        );
    }

    /// The feeder is already feeding this position: do nothing, even with a
    /// distance far past the threshold. Exercised directly, so a caller that
    /// forgot `distance_to_unfed` cannot pass by accident.
    #[test]
    fn memory_next_at_cursor_plus_one_does_nothing_even_when_far_behind() {
        let lag = CursorLag {
            memory_next: Some(seq(11)),
            ..behind(10, THRESHOLD * 5)
        };
        assert_eq!(
            determine(&lag, &StallTracker::default()),
            StallAction::Nothing
        );
    }

    /// A pending batch further ahead than `cursor + 1` short-circuits
    /// nothing: the ordinary threshold comparison still governs.
    #[test]
    fn memory_next_further_ahead_falls_through_to_the_rule() {
        let at_threshold = CursorLag {
            memory_next: Some(seq(15)),
            ..behind(10, THRESHOLD)
        };
        assert_eq!(
            determine(&at_threshold, &StallTracker::default()),
            StallAction::RequestCatchUp
        );
        let below = CursorLag {
            memory_next: Some(seq(15)),
            ..behind(10, THRESHOLD - 1)
        };
        assert_eq!(
            determine(&below, &StallTracker::default()),
            StallAction::ReportStall
        );
    }

    /// Rows known committed above the cursor but absent from memory skip the
    /// distance threshold: one database probe settles them.
    #[test]
    fn committed_ahead_below_the_threshold_requests_catch_up() {
        let lag = CursorLag {
            committed_ahead: true,
            ..behind(10, 1)
        };
        assert_eq!(
            determine(&lag, &StallTracker::default()),
            StallAction::RequestCatchUp
        );
    }

    /// The probe found a hole at this very position: fall through to the
    /// grace-gated stall report instead of probing again.
    #[test]
    fn committed_ahead_with_the_position_exhausted_reports_a_stall() {
        let lag = CursorLag {
            committed_ahead: true,
            ..behind(10, 1)
        };
        let stall = StallTracker {
            exhausted_at: Some(seq(10)),
            ..Default::default()
        };
        assert_eq!(determine(&lag, &stall), StallAction::ReportStall);
    }

    /// Memory feeds `cursor + 1` right now: nothing else owns progress.
    #[test]
    fn committed_ahead_while_memory_feeds_the_cursor_does_nothing() {
        let lag = CursorLag {
            committed_ahead: true,
            memory_next: Some(seq(11)),
            ..behind(10, 1)
        };
        assert_eq!(
            determine(&lag, &StallTracker::default()),
            StallAction::Nothing
        );
    }

    /// An `AtHead` outcome clears a reported stall; a hole at the same
    /// position leaves that episode's grace clock alone.
    #[test]
    fn catch_up_outcomes_only_clear_an_episode_on_progress() {
        let mut stall = StallTracker {
            reported: Some(seq(10)),
            catch_up_active: true,
            ..Default::default()
        };
        assert!(stall.catch_up_finished(CatchUpOutcome::AtHead));
        assert!(!stall.catch_up_active);

        let mut stall = StallTracker {
            reported: Some(seq(10)),
            ..Default::default()
        };
        assert!(!stall.catch_up_finished(CatchUpOutcome::HoleAfter(seq(10))));
        assert_eq!(stall.reported, Some(seq(10)));
        assert_eq!(stall.exhausted_at, Some(seq(10)));
    }

    /// A hole at a *different* position than the one reported is progress:
    /// clear the old episode.
    #[test]
    fn a_hole_at_a_new_position_clears_the_old_episode() {
        let mut stall = StallTracker {
            reported: Some(seq(3)),
            ..Default::default()
        };
        assert!(stall.catch_up_finished(CatchUpOutcome::HoleAfter(seq(10))));
        assert_eq!(stall.reported, None);
    }

    /// No pending in-memory batch: distance is the raw cursor-to-head gap.
    #[test]
    fn distance_with_no_memory_uses_the_head() {
        assert_eq!(distance_to_unfed(seq(10), seq(20), None), 10);
    }

    /// A pending batch bounds the distance to just below it, however far
    /// ahead the (memory-inflated) head is — what stops a large local batch
    /// from making an unrelated small gap look like a whole page behind.
    #[test]
    fn distance_with_memory_bounds_to_just_below_it() {
        assert_eq!(distance_to_unfed(seq(10), seq(200_010), Some(seq(20))), 9);
    }

    /// A pending sequence beyond the head (`accept` advances the head first,
    /// so this should not arise) never exceeds the raw cursor-to-head gap.
    #[test]
    fn distance_clamps_memory_beyond_head() {
        assert_eq!(distance_to_unfed(seq(10), seq(20), Some(seq(1000))), 10);
    }

    fn delivery(n: u64) -> InsertTransport<()> {
        use crate::{out::event::OutboxEventId, sequence::CommitGroupId};
        InsertTransport::insert(PersistentDelivery::from(Ok(PersistentOutboxEvent {
            id: OutboxEventId::new(),
            sequence: seq(n),
            payload: None,
            tracing_context: None,
            event_context: None,
            recorded_at: chrono::Utc::now(),
            commit_group: CommitGroupId::from(0i64),
        })))
    }

    fn cache_of(
        keys: impl IntoIterator<Item = u64>,
    ) -> imbl::OrdMap<EventSequence, InsertTransport<()>> {
        keys.into_iter().map(|n| (seq(n), delivery(n))).collect()
    }

    /// A row more than `forward_bound` above the cursor is committed but not
    /// held: the head still advances, the hint still fires, and the loop is
    /// told a committed row exists that the cache does not hold.
    #[test]
    fn a_row_far_above_the_cursor_is_not_held_but_still_counts() {
        let head = AtomicU64::new(10);
        let broadcast = BroadcastGate::new(16, seq(10));
        let (mut event_rx, _) = broadcast.subscribe();
        let (resolved, mut hints) = broadcast::channel(16);
        let (live_cache_tx, live_cache_rx) = watch::channel(imbl::OrdMap::new());
        let mut held_back_high = seq(10);
        let mut broadcast_batch = Vec::new();
        let mut resolved_batch = Vec::new();

        let (cache, cursor) = insert_into_cache_and_maybe_broadcast(
            imbl::OrdMap::new(),
            delivery(500),
            &head,
            &mut broadcast_batch,
            &mut resolved_batch,
            seq(10),
            1_000,
            100,
            &mut held_back_high,
        );
        publish_batch(
            &cache,
            &live_cache_tx,
            &broadcast,
            &resolved,
            &mut broadcast_batch,
            &mut resolved_batch,
            cursor,
        );

        assert!(cache.is_empty());
        assert!(live_cache_rx.borrow().is_empty());
        assert_eq!(cursor, seq(10));
        assert_eq!(head.load(Ordering::Relaxed), 500);
        assert_eq!(broadcast.head_counter().load(Ordering::Acquire), 10);
        assert_eq!(held_back_high, seq(500));
        assert_eq!(hints.try_recv().expect("hint emitted"), seq(500));
        assert!(event_rx.try_recv().is_err(), "nothing broadcast");
    }

    /// At exactly `cursor + forward_bound` the row is held, and the row next
    /// to the cursor advances it.
    #[test]
    fn rows_within_the_forward_bound_are_held_and_broadcast_in_order() {
        let head = AtomicU64::new(10);
        let broadcast = BroadcastGate::new(16, seq(10));
        let (mut event_rx, _) = broadcast.subscribe();
        let (resolved, mut hints) = broadcast::channel(16);
        let (live_cache_tx, live_cache_rx) = watch::channel(imbl::OrdMap::new());
        let mut held_back_high = seq(10);
        let mut broadcast_batch = Vec::new();
        let mut resolved_batch = Vec::new();

        let (cache, cursor) = insert_into_cache_and_maybe_broadcast(
            imbl::OrdMap::new(),
            delivery(110),
            &head,
            &mut broadcast_batch,
            &mut resolved_batch,
            seq(10),
            1_000,
            100,
            &mut held_back_high,
        );
        publish_batch(
            &cache,
            &live_cache_tx,
            &broadcast,
            &resolved,
            &mut broadcast_batch,
            &mut resolved_batch,
            cursor,
        );
        assert_eq!(cache.len(), 1);
        assert!(live_cache_rx.borrow().contains_key(&seq(110)));
        assert_eq!(cursor, seq(10));
        assert_eq!(broadcast.head_counter().load(Ordering::Acquire), 10);
        assert_eq!(held_back_high, seq(10));
        assert_eq!(hints.try_recv().expect("hint emitted"), seq(110));

        let (cache, cursor) = insert_into_cache_and_maybe_broadcast(
            cache,
            delivery(11),
            &head,
            &mut broadcast_batch,
            &mut resolved_batch,
            cursor,
            1_000,
            100,
            &mut held_back_high,
        );
        publish_batch(
            &cache,
            &live_cache_tx,
            &broadcast,
            &resolved,
            &mut broadcast_batch,
            &mut resolved_batch,
            cursor,
        );
        assert_eq!(cache.len(), 2);
        assert!(live_cache_rx.borrow().contains_key(&seq(11)));
        assert_eq!(cursor, seq(11));
        assert_eq!(broadcast.head_counter().load(Ordering::Acquire), 11);
        assert_eq!(event_rx.try_recv().expect("broadcast").sequence(), seq(11));
        assert_eq!(hints.try_recv().expect("hint emitted"), seq(11));
    }

    /// `publish_batch` exposes new rows in `live_cache` before emitting
    /// `resolved` hints so a woken backfill task reads straight from memory.
    #[tokio::test]
    async fn publish_batch_updates_live_cache_before_emitting_resolved_hints() {
        let head = AtomicU64::new(10);
        let broadcast = BroadcastGate::new(16, seq(10));
        let (resolved, mut hints) = broadcast::channel(16);
        let (live_cache_tx, live_cache_rx) = watch::channel(imbl::OrdMap::new());
        let mut held_back_high = seq(10);
        let mut broadcast_batch = Vec::new();
        let mut resolved_batch = Vec::new();

        let waiter = tokio::spawn(async move {
            let hinted = hints.recv().await.expect("hint");
            assert_eq!(hinted, seq(11));
            assert!(
                live_cache_rx.borrow().contains_key(&seq(11)),
                "live_cache must already contain seq 11 when resolved hint arrives"
            );
        });
        tokio::task::yield_now().await;

        let (cache, cursor) = insert_into_cache_and_maybe_broadcast(
            imbl::OrdMap::new(),
            delivery(11),
            &head,
            &mut broadcast_batch,
            &mut resolved_batch,
            seq(10),
            1_000,
            100,
            &mut held_back_high,
        );
        publish_batch(
            &cache,
            &live_cache_tx,
            &broadcast,
            &resolved,
            &mut broadcast_batch,
            &mut resolved_batch,
            cursor,
        );

        waiter.await.expect("waiter completed");
    }

    /// Advancing `highest_known_sequence` ahead of `broadcast_head` (e.g. a
    /// local commit still in `ForwardWindow` or an out-of-order commit gap)
    /// must not trigger a backfill on a caught-up insert-lane listener, while
    /// `backlog()` still counts the pending sequences.
    #[tokio::test]
    async fn unbroadcast_highest_known_does_not_trigger_backfill_and_counts_in_backlog() {
        use futures::StreamExt;

        let highest_known = Arc::new(AtomicU64::new(10));
        let broadcast = Arc::new(BroadcastGate::<()>::new(16, seq(10)));
        let (backfill_tx, mut backfill_rx) = mpsc::unbounded_channel();

        let (receiver, initial_head) = broadcast.subscribe();
        let broadcast_head = broadcast.head_counter();
        let handle = LaneHandle::new(broadcast_head.clone(), receiver, backfill_tx, 16)
            .with_initial_head(initial_head)
            .with_live_tip(highest_known.clone())
            .with_upstream(Upstream {
                source_head: highest_known.clone(),
                derived_through: broadcast_head,
            });
        let mut listener =
            super::super::listener::PersistentOutboxListener::new(handle, Some(seq(10)), 16);

        // Simulate local commit at 12 (with 11 still uncommitted): highest_known
        // advances to 12 while broadcast_head stays at 10.
        highest_known.store(12, Ordering::Release);
        assert_eq!(listener.backlog(), 2);

        let poll =
            tokio::time::timeout(std::time::Duration::from_millis(25), listener.next()).await;
        assert!(
            poll.is_err(),
            "listener should wait for broadcast, not yield"
        );
        assert!(
            backfill_rx.try_recv().is_err(),
            "unbroadcast sequences must not trigger a backfill request"
        );

        // Once 11 and 12 are broadcast, the listener delivers both directly
        // with zero backfills.
        let mut batch = vec![delivery(11), delivery(12)];
        broadcast.publish(&mut batch, seq(12));

        let first = listener.next().await.expect("11").expect("ok");
        let second = listener.next().await.expect("12").expect("ok");
        assert_eq!(first.sequence, seq(11));
        assert_eq!(second.sequence, seq(12));
        assert_eq!(listener.backlog(), 0);
        assert!(backfill_rx.try_recv().is_err());
    }

    /// A tip listener (`start_after = None`) starts at `highest_known_sequence`
    /// even when `broadcast_head` lags behind it, skips pre-existing unbroadcast
    /// rows without requesting a backfill, and delivers the next row after it.
    #[tokio::test]
    async fn tip_listener_starts_at_live_tip_without_backfill() {
        use futures::StreamExt;

        let highest_known = Arc::new(AtomicU64::new(15));
        let broadcast = Arc::new(BroadcastGate::<()>::new(32, seq(10)));
        let (backfill_tx, mut backfill_rx) = mpsc::unbounded_channel();

        let (receiver, initial_head) = broadcast.subscribe();
        let broadcast_head = broadcast.head_counter();
        let handle = LaneHandle::new(broadcast_head.clone(), receiver, backfill_tx, 16)
            .with_initial_head(initial_head)
            .with_live_tip(highest_known.clone())
            .with_upstream(Upstream {
                source_head: highest_known.clone(),
                derived_through: broadcast_head,
            });
        let mut listener = super::super::listener::PersistentOutboxListener::new(handle, None, 16);

        let mut pre_existing: Vec<_> = (11..=15).map(delivery).collect();
        broadcast.publish(&mut pre_existing, seq(15));
        highest_known.store(16, Ordering::Release);
        let mut next_event = vec![delivery(16)];
        broadcast.publish(&mut next_event, seq(16));

        let first = listener.next().await.expect("16").expect("ok");
        assert_eq!(first.sequence, seq(16));
        assert!(backfill_rx.try_recv().is_err());
    }

    /// Concurrent backfill readers for the same `(from_sequence, limit)` share
    /// one underlying fetch and receive the same page.
    #[tokio::test]
    async fn coalescer_deduplicates_concurrent_loads_for_same_key() {
        let coalescer = BackfillPageCoalescer::<()>::new();
        let (resolved, _) = broadcast::channel(16);
        let calls = Arc::new(AtomicUsize::new(0));
        let observed_waiters = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(tokio::sync::Notify::new());

        let mut handles = Vec::new();
        for _ in 0..5 {
            let c = coalescer.clone();
            let r = resolved.clone();
            let calls = calls.clone();
            let observed_waiters = observed_waiters.clone();
            let gate = gate.clone();
            handles.push(tokio::spawn(async move {
                c.load_with((seq(100), 50), &r, move |waiters| async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    gate.notified().await;
                    observed_waiters.store(waiters.load(Ordering::Relaxed), Ordering::SeqCst);
                    Ok((vec![delivery(101), delivery(102)], 2))
                })
                .await
            }));
        }

        // Let all 5 waiters register before releasing the single fetch.
        while coalescer
            .lock()
            .get(&(seq(100), 50))
            .is_none_or(|entry| entry.waiters.load(Ordering::Relaxed) < 5)
        {
            tokio::task::yield_now().await;
        }
        gate.notify_one();

        for handle in handles {
            let page = handle.await.expect("join").expect("page");
            assert_eq!(page.returned, 2);
            assert_eq!(page.deliveries.len(), 2);
            assert_eq!(page.deliveries[0].sequence(), seq(101));
            assert_eq!(page.deliveries[1].sequence(), seq(102));
            assert!(!page.resolved_during_read);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(observed_waiters.load(Ordering::SeqCst), 5);
        assert!(
            coalescer.lock().is_empty(),
            "in-flight map must be cleaned up"
        );
    }

    /// Dropping the initiating waiter must not cancel an in-flight shared load
    /// awaited by another listener.
    #[tokio::test]
    async fn coalescer_survives_leader_cancellation() {
        let coalescer = BackfillPageCoalescer::<()>::new();
        let (resolved, _) = broadcast::channel(16);
        let gate = Arc::new(tokio::sync::Notify::new());

        let leader = {
            let c = coalescer.clone();
            let r = resolved.clone();
            let gate = gate.clone();
            tokio::spawn(async move {
                c.load_with((seq(10), 100), &r, move |_| async move {
                    gate.notified().await;
                    Ok((vec![delivery(11)], 1))
                })
                .await
            })
        };

        while coalescer.lock().get(&(seq(10), 100)).is_none() {
            tokio::task::yield_now().await;
        }

        let follower = {
            let c = coalescer.clone();
            let r = resolved.clone();
            tokio::spawn(async move {
                c.load_with((seq(10), 100), &r, |_| async move {
                    panic!("follower must share leader's fetch")
                })
                .await
            })
        };

        while coalescer
            .lock()
            .get(&(seq(10), 100))
            .is_none_or(|entry| entry.waiters.load(Ordering::Relaxed) < 2)
        {
            tokio::task::yield_now().await;
        }

        leader.abort();
        let _ = leader.await;
        gate.notify_one();

        let page = follower.await.expect("join").expect("page");
        assert_eq!(page.deliveries.len(), 1);
        assert_eq!(page.deliveries[0].sequence(), seq(11));
        assert!(coalescer.lock().is_empty());
    }

    /// A resolution hint arriving while a shared fetch is in flight sets
    /// `resolved_during_read` even for a waiter that joined after the hint was
    /// emitted, preventing a lost wakeup.
    #[tokio::test]
    async fn coalescer_propagates_resolved_during_read_to_late_joiners() {
        let coalescer = BackfillPageCoalescer::<()>::new();
        let (resolved, _) = broadcast::channel(16);
        let started = Arc::new(tokio::sync::Notify::new());
        let finish = Arc::new(tokio::sync::Notify::new());

        let leader = {
            let c = coalescer.clone();
            let r = resolved.clone();
            let started = started.clone();
            let finish = finish.clone();
            tokio::spawn(async move {
                c.load_with((seq(20), 100), &r, move |_| async move {
                    started.notify_one();
                    finish.notified().await;
                    // Returns partial page 21..=22; gap is at 23.
                    Ok((vec![delivery(21), delivery(22)], 2))
                })
                .await
            })
        };

        started.notified().await;
        // 23 resolves while the DB read is in flight, *before* the follower joins.
        let _ = resolved.send(seq(23));

        let follower = {
            let c = coalescer.clone();
            let r = resolved.clone();
            tokio::spawn(async move {
                c.load_with((seq(20), 100), &r, |_| async move {
                    panic!("follower must share leader's fetch")
                })
                .await
            })
        };

        while coalescer
            .lock()
            .get(&(seq(20), 100))
            .is_none_or(|entry| entry.waiters.load(Ordering::Relaxed) < 2)
        {
            tokio::task::yield_now().await;
        }
        finish.notify_one();

        let leader_page = leader.await.expect("leader").expect("page");
        let follower_page = follower.await.expect("follower").expect("page");
        assert!(leader_page.resolved_during_read);
        assert!(follower_page.resolved_during_read);
    }

    /// Failed or panicked fetches clean up the in-flight map so the next
    /// attempt executes a fresh load.
    #[tokio::test]
    async fn coalescer_cleans_up_after_error_and_allows_retry() {
        let coalescer = BackfillPageCoalescer::<()>::new();
        let (resolved, _) = broadcast::channel(16);

        let first = coalescer
            .load_with((seq(50), 10), &resolved, |_| async { Err(()) })
            .await;
        assert!(first.is_err());
        assert!(coalescer.lock().is_empty());

        let second = coalescer
            .load_with((seq(50), 10), &resolved, |_| async {
                Ok((vec![delivery(51)], 1))
            })
            .await
            .expect("retry succeeds");
        assert_eq!(second.deliveries.len(), 1);
        assert_eq!(second.deliveries[0].sequence(), seq(51));
    }

    /// A trim never evicts a key above the cursor, even when the forward rows
    /// alone exceed `low_water`.
    #[test]
    fn a_trim_keeps_every_key_above_the_cursor() {
        // History 1..=50, cursor 50, forward rows 60..=159 (100 of them).
        let cache = cache_of((1..=50).chain(60..=159));
        let trimmed = trim_history(cache, seq(50), 120, 20);
        for n in 60..=159 {
            assert!(trimmed.contains_key(&seq(n)), "forward row {n} was evicted");
        }
        assert!(trimmed.len() <= 101, "history was not trimmed");
    }

    /// Below the high-water mark a trim does nothing.
    #[test]
    fn a_trim_below_high_water_is_a_no_op() {
        let trimmed = trim_history(cache_of(1..=10), seq(5), 100, 20);
        assert_eq!(trimmed.len(), 10);
    }

    /// With the cursor below every key, only the forward rows exist and none
    /// may go.
    #[test]
    fn a_trim_with_only_forward_rows_evicts_nothing() {
        let trimmed = trim_history(cache_of(101..=300), seq(100), 120, 20);
        assert_eq!(trimmed.len(), 200);
    }
}
