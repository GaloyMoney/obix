use futures::{Stream, StreamExt as _};
use serde::{Serialize, de::DeserializeOwned};
use std::{collections::BTreeMap, future::Future as _, pin::Pin, task::Poll};
use tokio_stream::wrappers::{BroadcastStream, ReceiverStream, errors::BroadcastStreamRecvError};

use crate::out::event::{EventDelivery, Transport, UndecodableDelivery};
use crate::out::lane::{CommitOrder, InsertOrder, Lane, LaneHandle};
use crate::out::subscription::singleton::Ordering;

/// Delivers one lane in order, from a cursor, with a bounded in-memory view.
/// One state machine for both lanes: a delivery arrives already positioned, so
/// only the streams differ — the commit lane is dense, the insert lane
/// gap-filled, so only the latter parks in the contiguity loop.
pub struct LaneListener<L, P>
where
    L: Lane,
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    last_returned: L::Position,
    latest_known: L::Position,
    event_receiver: BroadcastStream<Transport<L, P>>,
    buffer_size: usize,
    local_cache: BTreeMap<L::Position, Transport<L, P>>,
    handle: LaneHandle<L, P>,
    /// At most one request outstanding, serving its whole range: the backfill
    /// task parks on an unservable gap rather than terminating, so the listener
    /// never re-requests a range.
    backfill_receiver: Option<ReceiverStream<Transport<L, P>>>,
}

/// The insert-ordered lane: a contiguous, gap-filled
/// [`EventSequence`](crate::EventSequence).
pub type PersistentOutboxListener<P> = LaneListener<InsertOrder, P>;

/// The commit-ordered lane: a dense [`CommitSequence`](crate::CommitSequence),
/// with a source transaction's events contiguous and never split.
pub type CommitOrderedListener<P> = LaneListener<CommitOrder, P>;

impl<L, P> LaneListener<L, P>
where
    L: Lane,
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    pub(crate) fn new(
        mut handle: LaneHandle<L, P>,
        start_after: impl Into<Option<L::Position>>,
        buffer: usize,
    ) -> Self {
        let latest_known = handle.initial_head();
        let start_after = start_after.into().unwrap_or_else(|| handle.live_tip());
        Self {
            last_returned: start_after,
            latest_known,
            event_receiver: handle.event_stream(),
            local_cache: BTreeMap::new(),
            // At least one: the drain loop is guarded on remaining capacity,
            // so a zero-capacity cache would never poll the broadcast at all
            // — never registering a waker, never waking.
            buffer_size: buffer.max(1),
            handle,
            backfill_receiver: None,
        }
    }

    /// Approximately how many events are still to come after the last
    /// delivered one: the lane's known head ahead of it, plus, on a derived
    /// lane, what its source holds that the derivation has not reached yet.
    /// An upper bound on the insert lane (the head counts allocated but
    /// uncommitted sequences, and rolled-back sequences leave holes); on the
    /// commit lane the second term carries the same over-count while the fold
    /// catches up after a boot.
    pub(crate) fn backlog(&self) -> u64 {
        // Upstream first, then the head, both live: the fold advances its
        // position only after the head, so a fold step landing between the
        // two reads is counted twice rather than not at all.
        let upstream = self.handle.upstream_pending();
        let head = self.latest_known.max(self.handle.head());
        L::position_to_u64(head)
            .saturating_sub(L::position_to_u64(self.last_returned))
            .saturating_add(upstream)
    }

    /// Take a delivery into the local view. Evicting the *highest* is what makes
    /// the backstop safe: never the event blocking the cursor.
    fn maybe_add_to_cache(&mut self, delivery: Transport<L, P>) {
        let position = delivery.position();
        self.latest_known = self.latest_known.max(position);
        if position > self.last_returned
            && self.local_cache.insert(position, delivery).is_none()
            && self.local_cache.len() > self.buffer_size
        {
            self.local_cache.pop_last();
        }
    }

    fn request_backfill(&mut self) {
        if self.backfill_receiver.is_none() {
            self.backfill_receiver = Some(self.handle.request_backfill(self.last_returned));
        }
    }
}

impl<P> PersistentOutboxListener<P>
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    /// The same stream as the internal transport, for the sequencer: it reads
    /// each delivery's group and must not pay `into_item`'s `Err`-arm clone.
    pub(crate) fn transport_stream(
        handle: LaneHandle<InsertOrder, P>,
        start_after: impl Into<Option<<InsertOrder as Lane>::Position>>,
        buffer: usize,
    ) -> TransportStream<InsertOrder, P> {
        TransportStream(Self::new(handle, start_after, buffer))
    }
}

/// [`LaneListener`] yielding the internal transport; see
/// [`transport_stream`](PersistentOutboxListener::transport_stream).
pub(crate) struct TransportStream<L, P>(LaneListener<L, P>)
where
    L: Lane,
    P: Serialize + DeserializeOwned + Send + Sync + 'static;

impl<L, P> Stream for TransportStream<L, P>
where
    L: Lane,
    P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
{
    type Item = Transport<L, P>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.0).poll_transport(cx)
    }
}

impl<L, P> LaneListener<L, P>
where
    L: Lane,
    P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
{
    fn poll_transport(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Transport<L, P>>> {
        // One unit of the task's cooperative budget per delivery, taken here
        // and nowhere below. Out of budget means "yield": it returns before
        // any of the gap logic runs, so it can never be mistaken for a gap.
        let coop = std::task::ready!(tokio::task::coop::poll_proceed(cx));
        // INVARIANT: sample the head BEFORE the receiver is drained. Every
        // position at or below this value was sent before the sample, so one
        // still missing after a drain that found the receiver empty will never
        // arrive on the broadcast. Sampled after the drain, a delivery sent in
        // between would look like a gap.
        let head = self.handle.head();
        let polled = self.as_mut().poll_positioned(cx, head);
        if polled.is_ready() {
            coop.made_progress();
        }
        polled
    }

    fn poll_positioned(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        head: L::Position,
    ) -> Poll<Option<Transport<L, P>>> {
        let this = self.as_mut().get_mut();

        // Backfill first: it carries the lowest outstanding positions, so a
        // cache full of newer broadcast events must never starve it.
        let mut backfill_events = Vec::new();
        let mut backfill_done = false;
        let needed = L::next(this.last_returned);
        let mut can_deliver = this.local_cache.contains_key(&needed);
        while let Some(backfill_receiver) = this.backfill_receiver.as_mut() {
            // Stop pulling at capacity — but only once this poll is certain
            // to yield an event. Draining the channel dry every poll lets the
            // reader run arbitrarily far ahead of the consumer, and
            // everything past `buffer_size` is then evicted by
            // `maybe_add_to_cache` and re-read later. Leaving it in the
            // channel instead blocks the reader in `send`, which is the
            // backpressure the demand gate cannot supply on its own.
            //
            // The `can_deliver` half is what keeps that safe: breaking early
            // skips the poll that would register a waker, so it is only
            // sound when the delivery loop below returns `Ready` and the
            // consumer therefore polls again. Otherwise keep draining to
            // `Pending` — which registers the waker — so the backfill can
            // never be starved by a cache full of newer broadcast events.
            if can_deliver && this.local_cache.len() + backfill_events.len() >= this.buffer_size {
                break;
            }
            match Pin::new(backfill_receiver).poll_next(cx) {
                Poll::Ready(Some(event)) => {
                    can_deliver |= event.position() == needed;
                    backfill_events.push(event);
                }
                Poll::Ready(None) => {
                    backfill_done = true;
                    break;
                }
                Poll::Pending => break,
            }
        }

        if backfill_done {
            this.backfill_receiver = None;
        }
        for event in backfill_events {
            this.maybe_add_to_cache(event);
        }

        // Then take from the broadcast only while there is room, so an
        // overflow surfaces as a visible `Lagged` rather than a silent drop.
        //
        // Breaking out on a full cache without registering a waker is safe: a
        // full cache holds positions above the cursor, so either the next one
        // is contiguous and this poll returns an event (the consumer polls
        // again), or it is not and the backfill request below registers a
        // waker for the range that unblocks it.
        //
        // The receiver is polled outside the task's cooperative budget, so
        // `Pending` here always means "nothing queued for this listener" and
        // never "out of budget". `DRAIN_PER_POLL` bounds the work instead.
        let mut taken = 0;
        let drain = loop {
            if this.local_cache.len() >= this.buffer_size {
                break Drain::Full;
            }
            if taken == DRAIN_PER_POLL {
                break Drain::Capped;
            }
            let next = tokio::task::coop::unconstrained(this.event_receiver.next());
            match std::pin::pin!(next).poll(cx) {
                Poll::Ready(None) | Poll::Pending => break Drain::Empty,
                Poll::Ready(Some(Ok(event))) => {
                    taken += 1;
                    this.maybe_add_to_cache(event);
                }
                Poll::Ready(Some(Err(BroadcastStreamRecvError::Lagged(n)))) => {
                    record_lagged::<L>(
                        n,
                        L::position_to_u64(this.last_returned),
                        L::position_to_u64(this.latest_known),
                    );
                }
            }
        };

        // INVARIANT: the head is evidence of a gap only against an empty
        // receiver (see the sample in `poll_transport`). It must still be
        // applied BEFORE the pop loop, or a listener that missed a whole group
        // parks until the next broadcast.
        if drain == Drain::Empty {
            this.latest_known = this.latest_known.max(head);
        }

        while let Some((position, event)) = this.local_cache.pop_first() {
            if position <= this.last_returned {
                continue;
            }
            if position == L::next(this.last_returned) {
                this.last_returned = position;
                return Poll::Ready(Some(event));
            }
            this.local_cache.insert(position, event);
            break;
        }

        if this.last_returned < this.latest_known && this.backfill_receiver.is_none() {
            this.request_backfill();
            // need to register the cx with the backfill_receiver to get woken up
            return self.poll_positioned(cx, head);
        }

        // Stopped at the cap with nothing to deliver: more may be queued and
        // no waker is registered for it. `Full` must NOT do this: a full view
        // waiting on its backfill is woken by the backfill, and waking itself
        // would spin.
        if drain == Drain::Capped {
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }
}

/// Most broadcast deliveries one poll takes into the local view. Bounds the
/// work of a single poll now that the receiver is polled outside the task's
/// cooperative budget; equal to that budget, so a poll takes what it did
/// before.
const DRAIN_PER_POLL: usize = 128;

/// Why a poll stopped taking from the broadcast.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Drain {
    /// The receiver had nothing more queued, or is closed.
    Empty,
    /// [`DRAIN_PER_POLL`] deliveries were taken; more may be queued.
    Capped,
    /// The local view is at `buffer_size`.
    Full,
}

impl<L, P> Stream for LaneListener<L, P>
where
    L: Lane,
    P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
{
    /// An undecodable event is yielded as the `Err` arm at the position it
    /// occupies, so moving past it is the consumer's explicit decision.
    type Item = Result<EventDelivery<P, L>, UndecodableDelivery<L>>;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        self.poll_transport(cx)
            .map(|delivery| delivery.map(Transport::into_item))
    }
}

/// One span name per lane: `#[instrument]`'s `name` takes a literal, so the lane
/// picks the recorder rather than supplying the string.
fn record_lagged<L: Lane>(dropped: u64, last_returned: u64, latest_known: u64) {
    match L::ORDERING {
        Ordering::Insert => record_persistent_lagged(dropped, last_returned, latest_known),
        Ordering::Commit => record_commit_lagged(dropped, last_returned, latest_known),
    }
}

#[tracing::instrument(name = "obix.persistent_listener.lagged", level = "warn")]
fn record_persistent_lagged(dropped: u64, last_returned_sequence: u64, latest_known: u64) {}

#[tracing::instrument(name = "obix.commit_listener.lagged", level = "warn")]
fn record_commit_lagged(dropped: u64, last_returned: u64, latest_known: u64) {}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };
    use tokio::sync::{broadcast, mpsc};

    use super::*;
    use crate::out::lane::Upstream;
    use crate::sequence::{CommitSequence, EventSequence};

    fn handle<L: Lane>(head: &Arc<AtomicU64>) -> LaneHandle<L, serde_json::Value> {
        let (sender, receiver) = broadcast::channel(1);
        drop(sender);
        let (backfill, _) = mpsc::unbounded_channel();
        LaneHandle::new(head.clone(), receiver, backfill, 1)
    }

    #[tokio::test]
    async fn backlog_is_the_head_ahead_of_the_cursor() {
        let head = Arc::new(AtomicU64::new(175));
        let listener = PersistentOutboxListener::new(handle(&head), EventSequence::from(25), 1);
        assert_eq!(listener.backlog(), 150);
        // Read live, not only at the last poll.
        head.store(200, Ordering::Relaxed);
        assert_eq!(listener.backlog(), 175);
    }

    #[tokio::test]
    async fn a_derived_lane_counts_what_its_fold_has_not_reached() {
        // A fresh boot with no commit checkpoint: the commit head is at zero
        // while 175 insert rows wait for the fold.
        let commit_head = Arc::new(AtomicU64::new(0));
        let insert_head = Arc::new(AtomicU64::new(175));
        let fold_position = Arc::new(AtomicU64::new(0));
        let upstream = Upstream {
            source_head: insert_head.clone(),
            derived_through: fold_position.clone(),
        };
        let listener = CommitOrderedListener::new(
            handle(&commit_head).with_upstream(upstream),
            CommitSequence::BEGIN,
            1,
        );
        assert_eq!(listener.backlog(), 175);
        // The fold positions 100 rows: the backlog moves between the terms.
        commit_head.store(100, Ordering::Relaxed);
        fold_position.store(100, Ordering::Relaxed);
        assert_eq!(listener.backlog(), 175);
    }
}

#[cfg(test)]
mod gap_evidence {
    //! A listener asks for a backfill only on proof that a position it needs
    //! will never reach its broadcast receiver. These tests drive the listener
    //! with no database: a broadcast sender and a head counter stand in for the
    //! sequencer, and the test answers backfill requests itself.

    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    };
    use std::task::{Context, Wake, Waker};
    use std::time::Duration;

    use futures::StreamExt;
    use tokio::sync::{broadcast, mpsc};

    use super::*;
    use crate::out::event::{Delivery, OutboxEventId, PersistentDelivery, PersistentOutboxEvent};
    use crate::sequence::{CommitGroupId, CommitSequence, EventSequence};

    type Row = Transport<CommitOrder, serde_json::Value>;
    type Requests = mpsc::UnboundedReceiver<(CommitSequence, mpsc::Sender<Row>)>;

    /// Larger than any burst here, as in production: nothing ever lags.
    const BROADCAST: usize = 50_000;

    fn row(position: u64) -> Row {
        Delivery::new(
            CommitSequence::from(position),
            true,
            PersistentDelivery::from(Ok(PersistentOutboxEvent {
                id: OutboxEventId::new(),
                sequence: EventSequence::from(position),
                payload: Some(serde_json::json!({ "n": position })),
                tracing_context: None,
                event_context: None,
                recorded_at: chrono::Utc::now(),
                commit_group: CommitGroupId::from(position as i64),
            })),
        )
    }

    /// Stands in for the sequencer: a head counter and the live fan-out.
    struct Source {
        head: Arc<AtomicU64>,
        sender: broadcast::Sender<Row>,
        backfill: mpsc::UnboundedSender<(CommitSequence, mpsc::Sender<Row>)>,
        sent: AtomicU64,
    }

    impl Source {
        fn new() -> (Self, Requests) {
            let (sender, _) = broadcast::channel(BROADCAST);
            let (backfill, requests) = mpsc::unbounded_channel();
            let source = Self {
                head: Arc::new(AtomicU64::new(0)),
                sender,
                backfill,
                sent: AtomicU64::new(0),
            };
            (source, requests)
        }

        fn listener(
            &self,
            start_after: Option<u64>,
            buffer: usize,
        ) -> CommitOrderedListener<serde_json::Value> {
            let handle = LaneHandle::new(
                self.head.clone(),
                self.sender.subscribe(),
                self.backfill.clone(),
                100,
            );
            CommitOrderedListener::new(handle, start_after.map(CommitSequence::from), buffer)
        }

        /// Send the next `rows` positions without publishing the head.
        fn send(&self, rows: u64) {
            for _ in 0..rows {
                let position = self.sent.fetch_add(1, Ordering::Relaxed) + 1;
                let _ = self.sender.send(row(position));
            }
        }

        /// Publish the head at everything sent so far.
        fn publish_head(&self) {
            self.head
                .store(self.sent.load(Ordering::Relaxed), Ordering::Release);
        }

        /// One group the way `Sequencer::place` emits it: every row, then the
        /// head.
        fn emit_group(&self, rows: u64) {
            self.send(rows);
            self.publish_head();
        }
    }

    /// Answer every request with `(after, head]` and record its `after`.
    fn serve(head: Arc<AtomicU64>, mut requests: Requests) -> Arc<Mutex<Vec<u64>>> {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let recorded = seen.clone();
        tokio::spawn(async move {
            while let Some((after, sender)) = requests.recv().await {
                let after = u64::from(after);
                recorded.lock().expect("not poisoned").push(after);
                let until = head.load(Ordering::Acquire);
                tokio::spawn(async move {
                    for position in after + 1..=until {
                        if sender.send(row(position)).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        seen
    }

    /// Positions `first..=last`, in order, or a panic naming where it stalled.
    async fn expect_in_order(
        listener: &mut CommitOrderedListener<serde_json::Value>,
        first: u64,
        last: u64,
    ) {
        for expected in first..=last {
            let next = tokio::time::timeout(Duration::from_secs(5), listener.next()).await;
            let Ok(Some(Ok(delivery))) = next else {
                panic!("stalled waiting for position {expected}");
            };
            assert_eq!(u64::from(delivery.position()), expected);
        }
    }

    /// Sixteen listeners subscribed at the tip, then `groups` emitted with no
    /// pause. Nobody missed anything, so nobody may ask for a backfill.
    async fn burst_requests(groups: Vec<u64>) -> Vec<u64> {
        let (source, requests) = Source::new();
        let seen = serve(source.head.clone(), requests);
        let total: u64 = groups.iter().sum();

        let mut tasks = Vec::new();
        for _ in 0..16 {
            let listener = source.listener(None, BROADCAST);
            tasks.push(tokio::spawn(async move {
                // The shape of a consumer that filters: nothing between two
                // deliveries yields to the runtime.
                let mut wanted = Box::pin(listener.filter_map(move |delivery| async move {
                    let delivery = delivery.ok()?;
                    (u64::from(delivery.position()) == total).then_some(())
                }));
                wanted.next().await
            }));
        }
        for rows in groups {
            source.emit_group(rows);
        }
        for task in tasks {
            let done = tokio::time::timeout(Duration::from_secs(10), task).await;
            assert!(matches!(done, Ok(Ok(Some(())))), "a listener stalled");
        }
        seen.lock().expect("not poisoned").clone()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_caught_up_listener_requests_no_backfill_for_one_large_group() {
        assert_eq!(burst_requests(vec![1142]).await, Vec::<u64>::new());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_caught_up_listener_requests_no_backfill_for_many_small_groups() {
        assert_eq!(burst_requests(vec![1; 400]).await, Vec::<u64>::new());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_caught_up_listener_requests_no_backfill_for_mixed_groups() {
        let groups = vec![6, 1142, 121, 122, 179, 422, 714];
        assert_eq!(burst_requests(groups).await, Vec::<u64>::new());
    }

    /// The listener is itself cooperative: with 1,000 deliveries queued it
    /// hands out at most one budget's worth per task poll, then yields, and
    /// running out of budget is never mistaken for a gap.
    #[tokio::test]
    async fn a_burst_larger_than_the_coop_budget_yields_and_requests_nothing() {
        let (source, requests) = Source::new();
        let seen = serve(source.head.clone(), requests);
        let mut listener = source.listener(None, BROADCAST);
        source.emit_group(1_000);

        let in_first_poll = tokio::spawn(async move {
            // No `.await` that yields: this loop is one poll of this task.
            let mut delivered = 0u64;
            while let Poll::Ready(Some(_)) = futures::poll!(listener.next()) {
                delivered += 1;
            }
            let in_first_poll = delivered;
            expect_in_order(&mut listener, delivered + 1, 1_000).await;
            in_first_poll
        })
        .await
        .expect("task finished");

        assert!(
            (1..=128).contains(&in_first_poll),
            "delivered {in_first_poll} without yielding"
        );
        assert_eq!(*seen.lock().expect("not poisoned"), Vec::<u64>::new());
    }

    #[tokio::test]
    async fn a_late_joiner_on_a_quiet_stream_is_backfilled_once() {
        let (source, requests) = Source::new();
        source.emit_group(300);
        let seen = serve(source.head.clone(), requests);
        let mut listener = source.listener(Some(0), BROADCAST);
        expect_in_order(&mut listener, 1, 300).await;
        assert_eq!(*seen.lock().expect("not poisoned"), vec![0]);
    }

    #[tokio::test]
    async fn a_late_joiner_is_backfilled_once_then_follows_the_broadcast() {
        let (source, requests) = Source::new();
        source.emit_group(300);
        let seen = serve(source.head.clone(), requests);
        let mut listener = source.listener(Some(0), BROADCAST);
        source.emit_group(500);
        expect_in_order(&mut listener, 1, 800).await;
        assert_eq!(*seen.lock().expect("not poisoned"), vec![0]);
    }

    /// Joined after three rows of a group were sent and before its head was
    /// published: the rest of the group arrives above a hole.
    #[tokio::test]
    async fn a_join_inside_a_group_is_backfilled_once() {
        let (source, requests) = Source::new();
        let seen = serve(source.head.clone(), requests);
        source.send(3);
        let mut listener = source.listener(None, BROADCAST);
        source.send(4);
        source.publish_head();
        expect_in_order(&mut listener, 1, 7).await;
        assert_eq!(*seen.lock().expect("not poisoned"), vec![0]);
    }

    /// The whole group was sent before the join and nothing follows: only the
    /// head says the rows exist.
    #[tokio::test]
    async fn a_group_missed_whole_is_backfilled_from_the_head_alone() {
        let (source, requests) = Source::new();
        let seen = serve(source.head.clone(), requests);
        source.send(3);
        let mut listener = source.listener(None, BROADCAST);
        source.publish_head();
        expect_in_order(&mut listener, 1, 3).await;
        assert_eq!(*seen.lock().expect("not poisoned"), vec![0]);
    }

    #[tokio::test]
    async fn a_join_at_the_tip_requests_nothing() {
        let (source, requests) = Source::new();
        source.emit_group(300);
        let seen = serve(source.head.clone(), requests);
        let mut listener = source.listener(None, BROADCAST);
        source.emit_group(400);
        expect_in_order(&mut listener, 301, 700).await;
        assert_eq!(*seen.lock().expect("not poisoned"), Vec::<u64>::new());
    }

    struct Wakes(AtomicUsize);

    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// One poll with a waker that counts. Returns whether it was `Pending`.
    fn poll_once(
        listener: &mut CommitOrderedListener<serde_json::Value>,
        wakes: &Arc<Wakes>,
    ) -> bool {
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        listener.poll_next_unpin(&mut cx).is_pending()
    }

    /// A full local view waiting on its backfill is woken by the backfill,
    /// not by itself: a self-wake here would spin the task.
    #[tokio::test]
    async fn a_full_cache_waiting_on_its_backfill_does_not_wake_itself() {
        let (source, mut requests) = Source::new();
        source.emit_group(40);
        let mut listener = source.listener(Some(0), 4);
        source.emit_group(10);

        let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
        assert!(poll_once(&mut listener, &wakes));
        let (after, _unanswered) = requests.try_recv().expect("one request");
        assert_eq!(u64::from(after), 0);
        assert!(requests.try_recv().is_err(), "exactly one request");
        assert!(poll_once(&mut listener, &wakes));
        assert_eq!(wakes.0.load(Ordering::Relaxed), 0);
    }

    /// Stopping at the per-poll cap leaves deliveries queued with no waker
    /// registered for them, so the listener must wake itself to come back.
    #[tokio::test]
    async fn a_capped_drain_with_nothing_to_deliver_wakes_itself() {
        let (source, mut requests) = Source::new();
        source.emit_group(200);
        let mut listener = source.listener(Some(0), BROADCAST);
        source.emit_group(400);

        let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
        assert!(poll_once(&mut listener, &wakes));
        let (after, _unanswered) = requests.try_recv().expect("one request");
        assert_eq!(u64::from(after), 0);
        assert!(wakes.0.load(Ordering::Relaxed) >= 1);
    }
}
