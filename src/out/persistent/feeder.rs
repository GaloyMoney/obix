//! One long-lived task per cache: the database reader. A local commit's own
//! rows never pass through here — they sit in the [`ForwardWindow`] and the
//! cache loop drains them itself — so this task only runs when the cache loop
//! asks for a database read. `cache.rs` decides *whether*; this decides *how
//! far*.

use std::marker::PhantomData;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use crate::error::ObixFault;
use es_entity::errlanes::Laned;
use serde::{Serialize, de::DeserializeOwned};
use tokio::sync::{mpsc, watch};
use tracing::Instrument;

use super::window::ForwardWindow;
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

/// What the cache-fill channel carries; `cache::InsertTransport` is the same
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
    /// Reached the first in-memory sequence with no hole: memory takes over.
    /// Genuine progress, same as `AtHead`.
    ReachedMemory,
}

/// What the feeder reports back to the cache loop.
pub(crate) enum FeederReport {
    CaughtUp(CatchUpOutcome),
    /// The feeder task is gone.
    Gone,
}

/// How far a database read may go, and what reaching it means.
enum ReadBound {
    /// Just below the window's front — memory feeds from there on.
    Memory(EventSequence),
    /// Nothing in the window, so the head bounds the read.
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
    window: ForwardWindow<P>,
    highest_known: Arc<AtomicU64>,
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
            window: self.window.clone(),
            highest_known: self.highest_known.clone(),
        }
    }
}

impl<P> CacheFeeder<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    /// Hand a committed batch to the cache, still owned. Synchronous: no
    /// channel, no await.
    ///
    /// INVARIANT: the rows are visible in the window *before* the head moves,
    /// and the head moves *before* the loop is woken. If the head moved first,
    /// the loop could see "behind with nothing in memory" and spend a database
    /// read or a stall report on rows that are about to arrive.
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
        let last = batch.last().expect("checked non-empty above").sequence;
        // `PersistentDelivery` clones cheaply (Arc) for every re-send, with no
        // `P: Clone` bound.
        let deliveries: Vec<InsertTransport<P>> = batch
            .into_iter()
            .map(|event| InsertTransport::insert(PersistentDelivery::from(Ok(event))))
            .collect();
        self.window.admit(deliveries);
        self.highest_known
            .fetch_max(u64::from(last), Ordering::AcqRel);
        self.window.wake();
    }
}

/// What the cache loop needs from the feeder: one value in place of three
/// channel ends.
pub(crate) struct FeederHandle {
    cursor: watch::Sender<EventSequence>,
    requests: mpsc::UnboundedSender<FeedRequest>,
    outcomes: mpsc::UnboundedReceiver<CatchUpOutcome>,
}

impl FeederHandle {
    /// Publish the broadcast cursor so the feeder can pace itself off it.
    pub(crate) fn cursor_reached(&self, cursor: EventSequence) {
        self.cursor.send_replace(cursor);
    }

    pub(crate) fn request_catch_up(&self) {
        let _ = self.requests.send(FeedRequest::CatchUp);
    }

    /// Cancel-safe, so this composes inside the cache loop's `select!`. The
    /// outcomes channel closing means the task is gone.
    pub(crate) async fn next_report(&mut self) -> FeederReport {
        match self.outcomes.recv().await {
            Some(outcome) => FeederReport::CaughtUp(outcome),
            None => FeederReport::Gone,
        }
    }
}

/// Create the feeder, spawn its task, and return both sides: the hook's
/// [`CacheFeeder`] and the cache loop's [`FeederHandle`].
pub(crate) fn spawn<P, Tables>(
    pool: sqlx::PgPool,
    cache_fill: mpsc::Sender<InsertTransport<P>>,
    window: ForwardWindow<P>,
    highest_known: Arc<AtomicU64>,
    config: &MailboxConfig,
) -> (CacheFeeder<P>, FeederHandle, OwnedTaskHandle)
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
    Tables: MailboxTables,
{
    let head = EventSequence::from(highest_known.load(Ordering::Relaxed));
    let (cursor_tx, cursor_rx) = watch::channel(head);
    let (request_tx, request_rx) = mpsc::unbounded_channel();
    let (outcome_tx, outcome_rx) = mpsc::unbounded_channel();

    let feeder = Feeder::<P, Tables> {
        pool,
        cache_fill,
        window: window.clone(),
        cursor: cursor_rx,
        highest_known: highest_known.clone(),
        page_size: config.feed_page_size(),
        requests: request_rx,
        outcomes: outcome_tx,
        _tables: PhantomData,
    };
    let task = spawn_supervised("obix::persistent_cache_feeder", feeder.run());

    (
        CacheFeeder {
            window,
            highest_known,
        },
        FeederHandle {
            cursor: cursor_tx,
            requests: request_tx,
            outcomes: outcome_rx,
        },
        OwnedTaskHandle::new(task),
    )
}

/// The feeder task: the other end of every channel in [`FeederHandle`].
struct Feeder<P, Tables>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    pool: sqlx::PgPool,
    cache_fill: mpsc::Sender<InsertTransport<P>>,
    window: ForwardWindow<P>,
    cursor: watch::Receiver<EventSequence>,
    highest_known: Arc<AtomicU64>,
    page_size: usize,
    requests: mpsc::UnboundedReceiver<FeedRequest>,
    outcomes: mpsc::UnboundedSender<CatchUpOutcome>,
    _tables: PhantomData<Tables>,
}

impl<P, Tables> Feeder<P, Tables>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
    Tables: MailboxTables,
{
    fn read_bound(&self, cursor: EventSequence) -> ReadBound {
        match self.window.front_after(cursor) {
            Some(front) => ReadBound::Memory(front.prev()),
            None => ReadBound::Head(EventSequence::from(
                self.highest_known.load(Ordering::Relaxed),
            )),
        }
    }

    /// One page in flight: wait for the cache loop to consume it before the
    /// next. A timeout only means the loop is behind — re-derive and retry.
    async fn await_consumed(&mut self, through: EventSequence) {
        let _ =
            tokio::time::timeout(CONSUME_TIMEOUT, self.cursor.wait_for(|c| *c >= through)).await;
    }

    /// Answer catch-up requests, one at a time. The loop's `catch_up_active`
    /// gate keeps at most one request outstanding, so only one read is ever
    /// in flight.
    async fn run(mut self) {
        while let Some(FeedRequest::CatchUp) = self.requests.recv().await {
            let Some(outcome) = self.db_catch_up().await else {
                return;
            };
            let _ = self.outcomes.send(outcome);
        }
    }

    /// Drain a backlog of *committed* rows at DB speed, bounded at the
    /// window's front rather than the head. Bound and cursor are re-derived
    /// every iteration, so rows arriving mid-read lower the bound at once.
    /// Never writes.
    ///
    /// `None` when the cache loop is gone (its intake closed).
    async fn db_catch_up(&mut self) -> Option<CatchUpOutcome> {
        let cursor = *self.cursor.borrow();
        let bound = self.read_bound(cursor);
        if cursor >= bound.until() {
            return Some(bound.reached());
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
            'read: loop {
                let cursor = *self.cursor.borrow();
                let bound = self.read_bound(cursor);
                if cursor >= bound.until() {
                    break Some(bound.reached());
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
                    break Some(CatchUpOutcome::HoleAfter(cursor));
                };
                if first.sequence() != cursor.next() {
                    break Some(CatchUpOutcome::HoleAfter(cursor));
                }
                rows += deliveries.len() as u64;
                let last = deliveries
                    .last()
                    .expect("checked non-empty above")
                    .sequence();
                for delivery in &deliveries {
                    // Awaited, so the cache loop paces this read. An error
                    // means the loop is gone: end the read, the supervisor
                    // handles the rest.
                    if self.cache_fill.send(delivery.clone()).await.is_err() {
                        break 'read None;
                    }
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
                Some(CatchUpOutcome::AtHead) => "at_head",
                Some(CatchUpOutcome::HoleAfter(_)) => "hole",
                Some(CatchUpOutcome::ReachedMemory) => "reached_memory",
                None => "cache_loop_gone",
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A handle plus the feeder-side outcome sender, so a test can kill it.
    fn handle() -> (FeederHandle, mpsc::UnboundedSender<CatchUpOutcome>) {
        let (cursor, _cursor_rx) = watch::channel(EventSequence::BEGIN);
        let (requests, _requests_rx) = mpsc::unbounded_channel();
        let (outcome_tx, outcomes) = mpsc::unbounded_channel();
        (
            FeederHandle {
                cursor,
                requests,
                outcomes,
            },
            outcome_tx,
        )
    }

    /// A dead feeder must be *reported*, repeatedly. An arm that instead
    /// resolved to "nothing happened" would spin the cache loop's `biased`
    /// select forever without ever breaking.
    #[tokio::test]
    async fn a_dead_outcome_channel_keeps_reporting_gone() {
        let (mut handle, outcome_tx) = handle();
        drop(outcome_tx);

        for _ in 0..3 {
            let report =
                tokio::time::timeout(std::time::Duration::from_secs(5), handle.next_report())
                    .await
                    .expect("must not block once the feeder is gone");
            assert!(matches!(report, FeederReport::Gone));
        }
    }

    /// A queued outcome is delivered before `Gone` is reported.
    #[tokio::test]
    async fn a_queued_outcome_is_delivered_before_gone() {
        let (mut handle, outcome_tx) = handle();
        outcome_tx
            .send(CatchUpOutcome::AtHead)
            .expect("handle holds the receiver");
        drop(outcome_tx);

        assert!(matches!(
            handle.next_report().await,
            FeederReport::CaughtUp(CatchUpOutcome::AtHead)
        ));
        assert!(matches!(handle.next_report().await, FeederReport::Gone));
    }
}
