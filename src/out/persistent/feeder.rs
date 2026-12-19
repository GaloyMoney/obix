//! One long-lived task per cache, feeding committed rows into the cache-fill
//! broadcast from memory (a local commit's own batch) or, only when asked,
//! from the database. `cache.rs` decides *whether*; this decides *how far*.

use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::sync::{
    Arc,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};

use crate::error::ObixFault;
use es_entity::errlanes::Laned;
use serde::{Serialize, de::DeserializeOwned};
use tokio::sync::{broadcast, mpsc, watch};
use tracing::Instrument;

use crate::{
    config::MailboxConfig,
    handle::{OwnedTaskHandle, spawn_supervised},
    out::{
        event::{PersistentDelivery, PersistentOutboxEvent, Transport},
        lane::InsertOrder,
    },
    sequence::EventSequence,
    tables::MailboxTables,
};

/// What the cache-fill broadcast carries; `cache::InsertTransport` is the same
/// alias, private to that module.
type InsertTransport<P> = Transport<InsertOrder, P>;

/// The cache loop asking for a database read. Carries no policy — the loop
/// already decided.
pub(crate) enum FeedRequest {
    CatchUp,
}

/// How one answered [`FeedRequest`] ended.
pub(crate) enum CatchUpOutcome {
    /// Reached the head with nothing pending ahead: nothing left to do.
    AtHead,
    /// Stopped at `pos` because `pos + 1` is missing from the table — a hole,
    /// not a backlog. Handed to the grace-gated stall path.
    HoleAfter(EventSequence),
    /// Reached the first pending in-memory sequence with no hole: memory
    /// takes over. Genuine progress, same as `AtHead`.
    ReachedMemory,
}

/// What the feeder reports back to the cache loop.
pub(crate) enum FeederReport {
    CaughtUp(CatchUpOutcome),
    /// The front moved: re-run the decision rule now rather than waiting for
    /// an unrelated wake-up.
    FrontMoved,
    /// The feeder task is gone.
    Gone,
}

/// How far a database read may go, and what reaching it means.
enum ReadBound {
    /// Just below the front — memory feeds from there on.
    Memory(EventSequence),
    /// Nothing pending in memory, so the head bounds the read.
    Head(EventSequence),
}

impl ReadBound {
    fn until(&self) -> EventSequence {
        match self {
            Self::Memory(until) | Self::Head(until) => *until,
        }
    }

    fn reached(&self) -> CatchUpOutcome {
        match self {
            Self::Memory(_) => CatchUpOutcome::ReachedMemory,
            Self::Head(_) => CatchUpOutcome::AtHead,
        }
    }
}

/// How long the feeder waits for the cache loop to consume a delivered page
/// before re-deriving from wherever the cursor actually reached.
const CONSUME_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

/// How long a failed page read backs off. Mirrors
/// `PersistentOutboxEventCache::BACKFILL_RETRY_INTERVAL`.
const RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// What `PersistEvents::post_commit` needs from the cache: this one call.
pub(crate) struct CacheFeeder<P>
where
    P: Serialize + DeserializeOwned + Send,
{
    batches: mpsc::Sender<Vec<InsertTransport<P>>>,
    highest_known: Arc<AtomicU64>,
    front: watch::Sender<Option<EventSequence>>,
    queued_events: Arc<AtomicUsize>,
    max_pending_events: usize,
}

impl<P> std::fmt::Debug for CacheFeeder<P>
where
    P: Serialize + DeserializeOwned + Send,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CacheFeeder").finish_non_exhaustive()
    }
}

impl<P> Clone for CacheFeeder<P>
where
    P: Serialize + DeserializeOwned + Send,
{
    fn clone(&self) -> Self {
        Self {
            batches: self.batches.clone(),
            highest_known: self.highest_known.clone(),
            front: self.front.clone(),
            queued_events: self.queued_events.clone(),
            max_pending_events: self.max_pending_events,
        }
    }
}

impl<P> CacheFeeder<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    fn try_reserve_budget(&self, count: usize, priority: bool) -> bool {
        let mut cur = self.queued_events.load(Ordering::Acquire);
        loop {
            let allowed =
                cur == 0 || priority || cur.saturating_add(count) <= self.max_pending_events;
            if !allowed {
                return false;
            }
            match self.queued_events.compare_exchange_weak(
                cur,
                cur.saturating_add(count),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(observed) => cur = observed,
            }
        }
    }

    /// Hand a committed batch to the cache, still owned. INVARIANT: head and
    /// front both advance here before it is queued — else the loop sees the
    /// head jump with a stale front and re-reads rows already queued.
    ///
    /// When the feeder's in-memory pending budget is exhausted, higher-sequence
    /// batches are shed immediately rather than piling up in RAM: `highest_known`
    /// still advances (without narrowing `front`), and database catch-up reads
    /// the committed rows once the cursor catches up. A batch strictly below the
    /// current `front` (closing a gap ahead of buffered batches) is still
    /// prioritized; the feeder evicts its highest-sequence tail on reconcile.
    pub(crate) fn accept(&self, mut batch: Vec<PersistentOutboxEvent<P>>) {
        if batch.is_empty() {
            return;
        }
        // Ascending by construction (`persist_events` returns each chunk
        // ordered, and sequences allocate in order), so this is a defensive
        // fallback — free on the happy path, required before trusting `last`.
        if !batch.is_sorted_by_key(|e| e.sequence) {
            batch.sort_by_key(|e| e.sequence);
        }
        let first = batch.first().expect("checked non-empty above").sequence;
        let last = batch.last().expect("checked non-empty above").sequence;
        let count = batch.len();

        let priority = (*self.front.borrow()).is_some_and(|existing| first < existing);
        let reserved = self.try_reserve_budget(count, priority);
        if reserved && let Ok(permit) = self.batches.try_reserve() {
            self.highest_known
                .fetch_max(u64::from(last), Ordering::AcqRel);
            // Only ever narrowed, never widened: the feeder task overwrites this
            // with the authoritative value (retained batches included) on its next
            // iteration, so a running minimum can only name a real pending row.
            self.front.send_modify(|current| {
                *current = Some(match *current {
                    Some(existing) => existing.min(first),
                    None => first,
                });
            });
            // `PersistentDelivery` clones cheaply (Arc) for every re-send a paced
            // feed needs, with no `P: Clone` bound.
            let deliveries: Vec<InsertTransport<P>> = batch
                .into_iter()
                .map(|event| InsertTransport::insert(PersistentDelivery::from(Ok(event))))
                .collect();
            permit.send(deliveries);
        } else {
            if reserved {
                self.queued_events.fetch_sub(count, Ordering::AcqRel);
            }
            self.highest_known
                .fetch_max(u64::from(last), Ordering::AcqRel);
            record_memory_feed_dropped(u64::from(first), u64::from(last), count as u64);
        }
    }
}

/// What the cache loop needs from the feeder: one value in place of four
/// channel ends.
pub(crate) struct FeederHandle {
    cursor: watch::Sender<EventSequence>,
    requests: mpsc::UnboundedSender<FeedRequest>,
    outcomes: mpsc::UnboundedReceiver<CatchUpOutcome>,
    front: watch::Receiver<Option<EventSequence>>,
}

impl FeederHandle {
    /// Publish the broadcast cursor so the feeder can pace itself off it.
    pub(crate) fn cursor_reached(&self, cursor: EventSequence) {
        self.cursor.send_replace(cursor);
    }

    pub(crate) fn request_catch_up(&self) {
        let _ = self.requests.send(FeedRequest::CatchUp);
    }

    /// The smallest pending in-memory sequence above `cursor`, clamped up to
    /// `cursor + 1`: the feeder publishes its front *before* sending that
    /// page, so a trailing value means "feeding here", not "drained".
    pub(crate) fn memory_next(&self, cursor: EventSequence) -> Option<EventSequence> {
        (*self.front.borrow()).map(|front| front.max(cursor.next()))
    }

    /// Cancel-safe — both halves are, so this composes inside the cache
    /// loop's `select!`. Either channel closing means the task is gone.
    pub(crate) async fn next_report(&mut self) -> FeederReport {
        tokio::select! {
            biased;

            outcome = self.outcomes.recv() => match outcome {
                Some(outcome) => FeederReport::CaughtUp(outcome),
                None => FeederReport::Gone,
            },
            changed = self.front.changed() => match changed {
                Ok(()) => FeederReport::FrontMoved,
                Err(_) => FeederReport::Gone,
            },
        }
    }
}

/// A committed batch the feeder holds, unfed or partially fed. Kept out of
/// the cache's `OrdMap` deliberately: its trim evicts the lowest entries even
/// above the cursor, which would drop a large batch's unfed tail.
struct PendingBatch<P>
where
    P: Serialize + DeserializeOwned + Send,
{
    batch: Vec<InsertTransport<P>>,
    /// Index of the lowest sequence in `batch` strictly above the last
    /// confirmed cursor. Only advanced by `PendingQueue::advance_cursor`, so
    /// an evicted cache tail is re-derived from the real cursor and re-fed.
    pos: usize,
    /// Opened on the first feed and reused for every later page — one
    /// `memory_feed` span per batch, never per page.
    span: Option<tracing::Span>,
    pages_sent: u64,
}

impl<P> PendingBatch<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    fn new(batch: Vec<InsertTransport<P>>, pos: usize) -> Self {
        Self {
            batch,
            pos,
            span: None,
            pages_sent: 0,
        }
    }

    fn first_sequence(&self) -> EventSequence {
        self.batch
            .first()
            .map(|e| e.sequence())
            .unwrap_or(EventSequence::BEGIN)
    }

    fn last_sequence(&self) -> EventSequence {
        self.batch
            .last()
            .map(|e| e.sequence())
            .unwrap_or(EventSequence::BEGIN)
    }

    /// Send the maximal contiguous run starting at `self.pos` up to `max_rows`
    /// and return `(sent_count, last_sequence)`. Stopping at an internal gap
    /// prevents `await_consumed` from stalling for `CONSUME_TIMEOUT` when
    /// another concurrent batch holds the interleaved sequence.
    fn feed_contiguous_run(
        &mut self,
        cache_fill: &broadcast::Sender<InsertTransport<P>>,
        max_rows: usize,
    ) -> (usize, EventSequence) {
        let span = self.span.get_or_insert_with(|| {
            tracing::info_span!(
                "obix.persistent_cache.memory_feed",
                first = self.batch.first().map(|e| u64::from(e.sequence())),
                last = self.batch.last().map(|e| u64::from(e.sequence())),
                rows = self.batch.len() as u64,
                pages = tracing::field::Empty,
            )
        });
        let limit = (self.pos + max_rows).min(self.batch.len());
        let mut end = self.pos + 1;
        while end < limit && self.batch[end].sequence() == self.batch[end - 1].sequence().next() {
            end += 1;
        }
        let _enter = span.enter();
        for delivery in &self.batch[self.pos..end] {
            let _ = cache_fill.send(delivery.clone());
        }
        self.pages_sent += 1;
        span.record("pages", self.pages_sent);
        (end - self.pos, self.batch[end - 1].sequence())
    }
}

/// Ordered, memory-bounded index of pending committed batches keyed by each
/// batch's lowest unconsumed sequence (`batch[pos].sequence()`).
///
/// Keying by next-unconsumed sequence gives O(1) `front()`, O(K log B) cursor
/// advancement (touching only batches whose front is at or below `cursor`), and
/// O(1) eviction of the highest-sequence tail when the pending event budget is
/// exceeded.
struct PendingQueue<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    batches: BTreeMap<EventSequence, PendingBatch<P>>,
    events: usize,
    max_events: usize,
}

impl<P> PendingQueue<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    fn new(max_events: usize) -> Self {
        Self {
            batches: BTreeMap::new(),
            events: 0,
            max_events: max_events.max(1),
        }
    }

    /// Insert a newly received batch relative to `cursor`, evicting the
    /// highest-sequence batches if the memory budget is exceeded. Returns the
    /// total number of events dropped (already consumed, displaced, or evicted)
    /// so the caller can release them from `queued_events`.
    fn push(&mut self, batch: Vec<InsertTransport<P>>, cursor: EventSequence) -> usize {
        let len = batch.len();
        let pos = batch.partition_point(|e| e.sequence() <= cursor);
        let Some(next_evt) = batch.get(pos) else {
            return len;
        };
        let key = next_evt.sequence();
        let mut freed = 0usize;
        if let Some(displaced) = self.batches.insert(key, PendingBatch::new(batch, pos)) {
            let displaced_len = displaced.batch.len();
            self.events -= displaced_len;
            freed += displaced_len;
        }
        self.events += len;
        freed + self.evict_excess()
    }

    /// Advance or drop every batch whose front is at or below `cursor`.
    /// Returns the number of events freed from dropped batches.
    fn advance_cursor(&mut self, cursor: EventSequence) -> usize {
        let mut freed = 0usize;
        while let Some(entry) = self.batches.first_entry() {
            if *entry.key() > cursor {
                break;
            }
            let mut pb = entry.remove();
            pb.pos = pb.batch.partition_point(|e| e.sequence() <= cursor);
            if let Some(next_evt) = pb.batch.get(pb.pos) {
                let next_key = next_evt.sequence();
                if let Some(displaced) = self.batches.insert(next_key, pb) {
                    let displaced_len = displaced.batch.len();
                    self.events -= displaced_len;
                    freed += displaced_len;
                }
            } else {
                let len = pb.batch.len();
                self.events -= len;
                freed += len;
            }
        }
        freed
    }

    /// Evict the highest-sequence batches (furthest ahead of `cursor`) until
    /// `events <= max_events`, always retaining at least one batch so a single
    /// large local commit drains from memory.
    fn evict_excess(&mut self) -> usize {
        let mut freed = 0usize;
        while self.events > self.max_events && self.batches.len() > 1 {
            if let Some((_, evicted)) = self.batches.pop_last() {
                let len = evicted.batch.len();
                let first = u64::from(evicted.first_sequence());
                let last = u64::from(evicted.last_sequence());
                self.events -= len;
                freed += len;
                record_memory_feed_evicted(first, last, len as u64);
            }
        }
        freed
    }

    /// The smallest pending sequence strictly above `cursor`, in O(1).
    fn front(&self) -> Option<EventSequence> {
        self.batches.first_key_value().map(|(&seq, _)| seq)
    }

    /// Feed up to `page_size` contiguous events starting at `cursor.next()`,
    /// packing adjacent small batches into a single page while leaving every
    /// batch intact until `cursor` confirms consumption.
    fn feed_page(
        &mut self,
        cursor: EventSequence,
        cache_fill: &broadcast::Sender<InsertTransport<P>>,
        page_size: usize,
    ) -> Option<EventSequence> {
        let mut expected = cursor.next();
        let mut fed = 0usize;
        let mut last_sent = None;
        for (&key, pb) in self.batches.range_mut(expected..) {
            if fed >= page_size || key != expected {
                break;
            }
            let (sent, last) = pb.feed_contiguous_run(cache_fill, page_size - fed);
            fed += sent;
            last_sent = Some(last);
            expected = last.next();
        }
        last_sent
    }
}

/// Why one iteration of the feeder loop woke up.
enum Wake<P>
where
    P: Serialize + DeserializeOwned + Send,
{
    Batch(Vec<InsertTransport<P>>),
    CatchUp,
    CursorMoved,
    Closed,
}

/// Create the feeder, spawn its task, and return both sides: the hook's
/// [`CacheFeeder`] and the cache loop's [`FeederHandle`].
pub(crate) fn spawn<P, Tables>(
    pool: sqlx::PgPool,
    cache_fill: broadcast::Sender<InsertTransport<P>>,
    highest_known: Arc<AtomicU64>,
    config: &MailboxConfig,
) -> (CacheFeeder<P>, FeederHandle, OwnedTaskHandle)
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
    Tables: MailboxTables,
{
    let head = EventSequence::from(highest_known.load(Ordering::Relaxed));
    let max_pending_events = config.feeder_max_pending_events.max(1);
    let batch_channel_capacity = (max_pending_events / 4).clamp(64, 4_096);
    let (cursor_tx, cursor_rx) = watch::channel(head);
    let (request_tx, request_rx) = mpsc::unbounded_channel();
    let (outcome_tx, outcome_rx) = mpsc::unbounded_channel();
    let (batch_tx, batch_rx) = mpsc::channel(batch_channel_capacity);
    let (front_tx, front_rx) = watch::channel(None);
    let queued_events = Arc::new(AtomicUsize::new(0));

    // A fed page goes into the cache-fill broadcast, so a page wider than that
    // channel would lag the very channel it is refilling.
    let page_size = config.cache_fill_page_size();

    let feeder = Feeder::<P, Tables> {
        pool,
        cache_fill,
        cursor: cursor_rx,
        highest_known: highest_known.clone(),
        page_size,
        batches: batch_rx,
        requests: request_rx,
        outcomes: outcome_tx,
        front: front_tx.clone(),
        queued_events: queued_events.clone(),
        pending: PendingQueue::new(max_pending_events),
        _tables: PhantomData,
    };
    let task = spawn_supervised("obix::persistent_cache_feeder", feeder.run());

    (
        CacheFeeder {
            batches: batch_tx,
            highest_known,
            front: front_tx,
            queued_events,
            max_pending_events,
        },
        FeederHandle {
            cursor: cursor_tx,
            requests: request_tx,
            outcomes: outcome_rx,
            front: front_rx,
        },
        OwnedTaskHandle::new(task),
    )
}

/// The feeder task: the other end of every channel in [`FeederHandle`] and
/// [`CacheFeeder`], plus the batches it is still holding.
struct Feeder<P, Tables>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    pool: sqlx::PgPool,
    cache_fill: broadcast::Sender<InsertTransport<P>>,
    cursor: watch::Receiver<EventSequence>,
    highest_known: Arc<AtomicU64>,
    page_size: usize,
    batches: mpsc::Receiver<Vec<InsertTransport<P>>>,
    requests: mpsc::UnboundedReceiver<FeedRequest>,
    outcomes: mpsc::UnboundedSender<CatchUpOutcome>,
    front: watch::Sender<Option<EventSequence>>,
    queued_events: Arc<AtomicUsize>,
    pending: PendingQueue<P>,
    _tables: PhantomData<Tables>,
}

impl<P, Tables> Feeder<P, Tables>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
    Tables: MailboxTables,
{
    fn release_budget(&self, freed: usize) {
        if freed > 0 {
            self.queued_events.fetch_sub(freed, Ordering::AcqRel);
        }
    }

    /// Take everything that arrived, drop what the cursor has passed, evict any
    /// excess high-sequence tail, and return the cursor reconciled against.
    fn reconcile(&mut self) -> EventSequence {
        let cursor = *self.cursor.borrow();
        let mut freed = self.pending.advance_cursor(cursor);
        while let Ok(batch) = self.batches.try_recv() {
            freed += self.pending.push(batch, cursor);
        }
        self.release_budget(freed);
        cursor
    }

    fn read_bound(&self) -> ReadBound {
        match self.pending.front() {
            Some(front) => ReadBound::Memory(front.prev()),
            None => ReadBound::Head(EventSequence::from(
                self.highest_known.load(Ordering::Relaxed),
            )),
        }
    }

    /// Publish the front for the cache loop's decision rule. Silent when
    /// unchanged: the loop republishes the cursor every iteration, and waking
    /// it back with an identical front costs ~40% more CPU across `catch_up`.
    fn publish_front(&self, front: Option<EventSequence>) {
        self.front.send_if_modified(|current| {
            let moved = *current != front;
            *current = front;
            moved
        });
    }

    /// One page in flight: wait for the cache loop to consume it before the
    /// next. A timeout only means the loop is behind — re-derive and retry.
    async fn await_consumed(&mut self, through: EventSequence) {
        let _ =
            tokio::time::timeout(CONSUME_TIMEOUT, self.cursor.wait_for(|c| *c >= through)).await;
    }

    /// Reconcile, publish the front, feed a memory page if one is next in
    /// line, else park. The loop's `catch_up_active` gate keeps at most one
    /// request outstanding, so only one read is ever in flight.
    async fn run(mut self) {
        loop {
            let cursor = self.reconcile();
            let memory_next = self.pending.front();
            self.publish_front(memory_next);

            if memory_next == Some(cursor.next())
                && let Some(last) = self
                    .pending
                    .feed_page(cursor, &self.cache_fill, self.page_size)
            {
                self.await_consumed(last).await;
                continue;
            }

            let wake = tokio::select! {
                biased;

                batch = self.batches.recv() => match batch {
                    Some(batch) => Wake::Batch(batch),
                    None => Wake::Closed,
                },
                request = self.requests.recv() => match request {
                    Some(FeedRequest::CatchUp) => Wake::CatchUp,
                    None => Wake::Closed,
                },
                _ = self.cursor.changed() => Wake::CursorMoved,
            };

            match wake {
                Wake::Batch(batch) => {
                    let cursor = *self.cursor.borrow();
                    let freed = self.pending.push(batch, cursor);
                    self.release_budget(freed);
                }
                Wake::CatchUp => {
                    let outcome = self.db_catch_up().await;
                    let _ = self.outcomes.send(outcome);
                }
                Wake::CursorMoved => {}
                Wake::Closed => return,
            }
        }
    }

    /// Drain a backlog of *committed* rows at DB speed, bounded at the front
    /// rather than the head. Bound and cursor are re-derived every iteration,
    /// so a batch arriving mid-read lowers the bound at once. Never writes.
    async fn db_catch_up(&mut self) -> CatchUpOutcome {
        let cursor = self.reconcile();
        let bound = self.read_bound();
        if cursor >= bound.until() {
            return bound.reached();
        }

        // Opened only now, after the no-op early return above, so "zero
        // catch-up spans" is assertable for a purely memory-fed backlog.
        let span = tracing::info_span!(
            "obix.persistent_cache.catch_up",
            from = u64::from(cursor),
            to = tracing::field::Empty,
            pages = tracing::field::Empty,
            rows = tracing::field::Empty,
            outcome = tracing::field::Empty,
        );
        let mut pages: u64 = 0;
        let mut rows: u64 = 0;
        let outcome = async {
            loop {
                let cursor = self.reconcile();
                let bound = self.read_bound();
                if cursor >= bound.until() {
                    break bound.reached();
                }

                let read_size = self
                    .page_size
                    .min(cursor.distance_to(bound.until()) as usize)
                    .max(1);
                let events =
                    match Tables::load_next_contiguous_page::<P>(&self.pool, cursor, read_size)
                        .await
                    {
                        Ok(events) => events,
                        Err(e) => {
                            record_catch_up_failed(e, u64::from(cursor));
                            tokio::time::sleep(RETRY_INTERVAL).await;
                            continue;
                        }
                    };
                pages += 1;

                let deliveries: Vec<InsertTransport<P>> = events
                    .into_iter()
                    .map(|event| InsertTransport::insert(PersistentDelivery::from(event)))
                    .collect();
                let Some(first) = deliveries.first() else {
                    break CatchUpOutcome::HoleAfter(cursor);
                };
                if first.sequence() != cursor.next() {
                    break CatchUpOutcome::HoleAfter(cursor);
                }
                rows += deliveries.len() as u64;
                let last = deliveries
                    .last()
                    .expect("checked non-empty above")
                    .sequence();
                for delivery in &deliveries {
                    let _ = self.cache_fill.send(delivery.clone());
                }
                self.await_consumed(last).await;
            }
        }
        .instrument(span.clone())
        .await;

        span.record("to", u64::from(*self.cursor.borrow()));
        span.record("pages", pages);
        span.record("rows", rows);
        span.record(
            "outcome",
            match &outcome {
                CatchUpOutcome::AtHead => "at_head",
                CatchUpOutcome::HoleAfter(_) => "hole",
                CatchUpOutcome::ReachedMemory => "reached_memory",
            },
        );
        outcome
    }
}

#[tracing::instrument(
    name = "obix.persistent_cache.catch_up_failed",
    level = "warn",
    skip_all,
    fields(
        error = tracing::field::Empty,
        error.lane = tracing::field::Empty,
        error.code = tracing::field::Empty,
        error.level = tracing::field::Empty,
        exception.message = tracing::field::Empty,
        exception.type = tracing::field::Empty,
        from = from,
    ),
)]
fn record_catch_up_failed(fault: impl Into<ObixFault>, from: u64) {
    fault.into().record(&tracing::Span::current());
}

#[tracing::instrument(name = "obix.persistent_cache.memory_feed_dropped", level = "warn")]
fn record_memory_feed_dropped(first: u64, last: u64, rows: u64) {}

#[tracing::instrument(name = "obix.persistent_cache.memory_feed_evicted", level = "warn")]
fn record_memory_feed_evicted(first: u64, last: u64, rows: u64) {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{out::event::OutboxEventId, sequence::CommitGroupId};

    fn event(seq: u64) -> PersistentOutboxEvent<()> {
        PersistentOutboxEvent {
            id: OutboxEventId::new(),
            sequence: EventSequence::from(seq),
            payload: None,
            tracing_context: None,
            event_context: None,
            recorded_at: chrono::Utc::now(),
            commit_group: CommitGroupId::from(0i64),
        }
    }

    fn delivery(seq: u64) -> InsertTransport<()> {
        InsertTransport::insert(PersistentDelivery::from(Ok(event(seq))))
    }

    fn deliveries(seqs: &[u64]) -> Vec<InsertTransport<()>> {
        seqs.iter().copied().map(delivery).collect()
    }

    fn seq(n: u64) -> EventSequence {
        EventSequence::from(n)
    }

    /// Picks the smallest sequence above the cursor across batches whose
    /// ranges interleave rather than sit in arrival order.
    #[test]
    fn picks_the_smallest_sequence_above_the_cursor_across_batches() {
        let mut q = PendingQueue::new(100);
        assert_eq!(q.push(deliveries(&[10, 11, 12]), seq(2)), 0);
        assert_eq!(q.push(deliveries(&[1, 2, 3]), seq(2)), 0);
        assert_eq!(q.push(deliveries(&[6, 7, 8]), seq(2)), 0);
        assert_eq!(q.front(), Some(seq(3)));
    }

    /// A batch entirely at or below the cursor is dropped and its budget freed.
    #[test]
    fn ignores_batches_entirely_at_or_below_the_cursor() {
        let mut q = PendingQueue::new(100);
        assert_eq!(q.push(deliveries(&[1, 2, 3]), seq(0)), 0);
        assert_eq!(q.push(deliveries(&[10, 11, 12]), seq(0)), 0);
        assert_eq!(q.advance_cursor(seq(3)), 3);
        assert_eq!(q.front(), Some(seq(10)));
        assert_eq!(q.advance_cursor(seq(12)), 3);
        assert_eq!(q.front(), None);
        assert_eq!(q.events, 0);
    }

    /// Nothing pending at all.
    #[test]
    fn empty_pending_has_nothing_ahead() {
        let q: PendingQueue<()> = PendingQueue::new(100);
        assert_eq!(q.front(), None);
    }

    /// Exceeding the pending event budget evicts the highest-sequence tail and
    /// retains the lowest-sequence batches closest to the cursor.
    #[test]
    fn evicts_highest_sequence_batches_when_budget_is_exceeded() {
        let mut q = PendingQueue::new(5);
        assert_eq!(q.push(deliveries(&[10, 11, 12]), seq(0)), 0);
        assert_eq!(q.push(deliveries(&[20, 21, 22]), seq(0)), 3);
        assert_eq!(q.front(), Some(seq(10)));
        assert_eq!(q.events, 3);

        // A lower-sequence batch displaces the higher batch rather than being
        // evicted itself.
        assert_eq!(q.push(deliveries(&[1, 2, 3]), seq(0)), 3);
        assert_eq!(q.front(), Some(seq(1)));
        assert_eq!(q.events, 3);
    }

    /// A single lone commit larger than the budget is retained so one large
    /// local batch still feeds from memory.
    #[test]
    fn retains_single_large_batch_above_budget() {
        let mut q = PendingQueue::new(2);
        assert_eq!(q.push(deliveries(&[1, 2, 3, 4, 5]), seq(0)), 0);
        assert_eq!(q.front(), Some(seq(1)));
        assert_eq!(q.events, 5);
    }

    /// Contiguous small batches pack into a single page, while an internal gap
    /// stops the run so interleaved batches feed without waiting for a timeout.
    #[test]
    fn packs_contiguous_batches_and_stops_at_internal_gaps() {
        let (tx, mut rx) = broadcast::channel(32);
        let mut q = PendingQueue::new(100);
        q.push(deliveries(&[1, 3]), seq(0));
        q.push(deliveries(&[2, 4]), seq(0));

        // First page feeds 1 (from batch A) and 2 (from batch B) contiguously
        // without jumping over 2 to send 3.
        assert_eq!(q.feed_page(seq(0), &tx, 10), Some(seq(2)));
        let first = rx.try_recv().expect("seq 1").sequence();
        let second = rx.try_recv().expect("seq 2").sequence();
        assert_eq!((first, second), (seq(1), seq(2)));
        assert!(rx.try_recv().is_err());

        // Once the cursor confirms 2, both batches re-key to 3 and 4 and feed
        // together in the next page.
        assert_eq!(q.advance_cursor(seq(2)), 0);
        assert_eq!(q.front(), Some(seq(3)));
        assert_eq!(q.feed_page(seq(2), &tx, 10), Some(seq(4)));
        let third = rx.try_recv().expect("seq 3").sequence();
        let fourth = rx.try_recv().expect("seq 4").sequence();
        assert_eq!((third, fourth), (seq(3), seq(4)));
        assert_eq!(q.advance_cursor(seq(4)), 4);
        assert_eq!(q.front(), None);
        assert_eq!(q.events, 0);
    }

    /// When the feeder budget is full, `CacheFeeder::accept` sheds higher
    /// batches (advancing `highest_known` without narrowing `front`) while
    /// still prioritizing a lower-sequence batch that closes a gap.
    #[test]
    fn accept_sheds_excess_high_batches_but_prioritizes_lower_gap_fillers() {
        let (batch_tx, mut batch_rx) = mpsc::channel(16);
        let highest_known = Arc::new(AtomicU64::new(0));
        let (front_tx, front_rx) = watch::channel(None);
        let queued_events = Arc::new(AtomicUsize::new(0));
        let feeder = CacheFeeder {
            batches: batch_tx,
            highest_known: highest_known.clone(),
            front: front_tx,
            queued_events: queued_events.clone(),
            max_pending_events: 4,
        };

        // Batch 1 fills the budget (4 events, seqs 10..=13).
        feeder.accept((10..=13).map(event).collect());
        assert_eq!(highest_known.load(Ordering::Relaxed), 13);
        assert_eq!(*front_rx.borrow(), Some(seq(10)));
        assert_eq!(queued_events.load(Ordering::Relaxed), 4);
        assert!(batch_rx.try_recv().is_ok());

        // Batch 2 (higher seqs 20..=23) is shed without narrowing `front`,
        // while `highest_known` still advances to 23.
        feeder.accept((20..=23).map(event).collect());
        assert_eq!(highest_known.load(Ordering::Relaxed), 23);
        assert_eq!(*front_rx.borrow(), Some(seq(10)));
        assert_eq!(queued_events.load(Ordering::Relaxed), 4);
        assert!(batch_rx.try_recv().is_err());

        // Batch 3 (lower seqs 1..=2 < front 10) is prioritized and narrows `front`.
        feeder.accept((1..=2).map(event).collect());
        assert_eq!(highest_known.load(Ordering::Relaxed), 23);
        assert_eq!(*front_rx.borrow(), Some(seq(1)));
        assert_eq!(queued_events.load(Ordering::Relaxed), 6);
        assert!(batch_rx.try_recv().is_ok());
    }

    /// A handle plus the feeder-side senders, so a test can kill either half.
    fn handle() -> (
        FeederHandle,
        mpsc::UnboundedSender<CatchUpOutcome>,
        watch::Sender<Option<EventSequence>>,
    ) {
        let (cursor, _cursor_rx) = watch::channel(EventSequence::BEGIN);
        let (requests, _requests_rx) = mpsc::unbounded_channel();
        let (outcome_tx, outcomes) = mpsc::unbounded_channel();
        let (front_tx, front) = watch::channel(None);
        (
            FeederHandle {
                cursor,
                requests,
                outcomes,
                front,
            },
            outcome_tx,
            front_tx,
        )
    }

    /// A dead feeder must be *reported*, repeatedly, even while the other half
    /// still lives. An arm that instead resolved to "nothing happened" would
    /// spin the cache loop's `biased` select forever without ever breaking.
    #[tokio::test]
    async fn a_dead_outcome_channel_keeps_reporting_gone_while_the_front_lives() {
        let (mut handle, outcome_tx, front_tx) = handle();
        drop(outcome_tx);

        for _ in 0..3 {
            let report =
                tokio::time::timeout(std::time::Duration::from_secs(5), handle.next_report())
                    .await
                    .expect("must not block once the feeder is gone");
            assert!(matches!(report, FeederReport::Gone));
        }
        drop(front_tx);
    }

    /// The same, with the halves swapped: a closed front is equally fatal.
    #[tokio::test]
    async fn a_dead_front_channel_reports_gone_while_outcomes_live() {
        let (mut handle, outcome_tx, front_tx) = handle();
        drop(front_tx);

        let report = tokio::time::timeout(std::time::Duration::from_secs(5), handle.next_report())
            .await
            .expect("must not block once the feeder is gone");
        assert!(matches!(report, FeederReport::Gone));
        drop(outcome_tx);
    }

    /// A queued outcome is not lost to a closed front: `biased` polls outcomes
    /// first, so real progress is drained before `Gone` is reported.
    #[tokio::test]
    async fn a_queued_outcome_is_delivered_before_a_closed_front_reports_gone() {
        let (mut handle, outcome_tx, front_tx) = handle();
        outcome_tx
            .send(CatchUpOutcome::AtHead)
            .expect("handle holds the receiver");
        drop(front_tx);

        assert!(matches!(
            handle.next_report().await,
            FeederReport::CaughtUp(CatchUpOutcome::AtHead)
        ));
        drop(outcome_tx);
        assert!(matches!(handle.next_report().await, FeederReport::Gone));
    }
}
