use crate::error::ObixFault;
use async_trait::async_trait;
use es_entity::ResultExt;
use futures::{FutureExt, StreamExt};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::sync::Arc;

use job::{
    CurrentJob, Job, JobType, ResidentJobCompletion, ResidentJobInitializer, ResidentJobRunner,
    RetrySettings,
};

use crate::out::ctx::*;
use crate::out::error::ResumeAheadOfCheckpoint;
use crate::out::lane::{InsertOrder, Lane};
use crate::out::subscription::StreamPosition;
use crate::out::{Outbox, event::*};
use crate::sequence::{CommitSequence, EventSequence};
use crate::tables::MailboxTables;

/// Handles the events of one outbox listener job.
///
/// Exactly one instance exists per type, created at registration and
/// **always on**. That presence is a contract, not an implementation detail:
/// it is why a singleton subscriber has no way to pause — no
/// `pause_until`, no staged chain. For a single-instance
/// flow that does need to pause or stage, see
/// [`KeyedSubscriber`](crate::out::KeyedSubscriber) with one static key.
///
/// [`handle_persistent`](Self::handle_persistent) receives an [`EventCtx`]
/// and must resolve it into a [`Handled`] token, deciding the transactional
/// fate of every event:
///
/// - [`skip`](EventCtx::skip) — not my event; costs no transaction at all.
///   The checkpoint advances lazily.
/// - [`collect_with`](EventCtx::collect_with) / the
///   [`collect`](EventCtx::collect) sugar — contribute an item to the
///   pending batch's [`Batch`](Self::Batch) accumulator; a pure memory
///   write. The runner applies the whole accumulator via
///   [`flush`](Self::flush) exactly once per batch landing, inside the
///   transaction that commits the checkpoint — N per-event statements
///   become one batched flush. By default the batch lands when the ready
///   persistent backlog is drained, when `max_batch_size` is reached, when a
///   later event consumes, or on shutdown. An opt-in
///   [`batch window`](OutboxEventJobConfig::with_batch_window) coalesces across
///   temporary stream pauses and delays nonempty landings before opening their
///   transaction, except a batch that already reached `max_batch_size` or one
///   landed by a later event's `consume` entry — those land without waiting.
///   An opt-in
///   [`full batches during catch-up`](OutboxEventJobConfig::with_full_batches_during_catch_up)
///   holds a batch the lane's backlog can still fill until it is full.
///   Requires the work to tolerate whole-batch replay after a mid-batch
///   failure.
/// - [`consume`](EventCtx::consume) then [`commit`](IsolatedOp::commit) — my
///   event is its own atomic unit: the pending batch (items + checkpoint)
///   lands before my work starts, and my op commits at return. Use for
///   causally significant or risky work.
///
/// This subscriber consumes the persistent stream only. For the ephemeral
/// stream, see [`EphemeralSubscriber`](crate::out::EphemeralSubscriber).
///
/// `L` is the delivery lane, which decides what a position is — for the event,
/// the flush and the checkpoint. It defaults to
/// [`InsertOrder`](crate::out::InsertOrder); `impl SingletonSubscriber<P,
/// CommitOrder> for X` is the same code reading `CommitSequence`s. A
/// subscription cannot later move to the other lane — registration refuses it.
pub trait SingletonSubscriber<P, L = InsertOrder>: Send + Sync + 'static
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
    L: Lane,
{
    /// Accumulator for events resolved via
    /// [`collect_with`](EventCtx::collect_with) — `Vec<T>` for append-style
    /// batching, `HashMap<K, V>` for keyed coalescing folds, or any other
    /// `Default` container. Handlers that never collect use `()`.
    type Batch: Default + Send + 'static;

    /// The event, plus its [`position`](crate::out::Delivery::position) on `L`.
    /// It derefs to the event, and a handler retaining it past the call clones
    /// only an `Arc` via [`inner`](crate::out::Delivery::inner).
    fn handle_persistent<'inv>(
        &self,
        ctx: EventCtx<'inv, Self::Batch>,
        event: &EventDelivery<P, L>,
    ) -> impl std::future::Future<
        Output = Result<Handled<'inv>, Box<dyn std::error::Error + Send + Sync>>,
    > + Send {
        let _ = event;
        async move { Ok(ctx.skip()) }
    }

    /// Handle a persistent event whose stored payload could not be decoded
    /// into `P` — delivered as the persistent stream's `Err` arm and never
    /// as an ordinary event, so it cannot reach
    /// [`handle_persistent`](Self::handle_persistent). It arrives at the
    /// position an ordinary event would have had, and derefs to the
    /// [`UndecodableEventError`] carrying the raw payload and serde error.
    ///
    /// The runner lands the pending batch *before* invoking this — nothing
    /// is pending while it runs and no batch transaction spans the await,
    /// and work completed up to the event is durable regardless of the
    /// outcome.
    ///
    /// The default fails with the error as-is: a payload the consumer
    /// cannot decode is a runtime bug (schema drift, a producer ahead of
    /// this consumer, foreign rows in the table) that must surface loudly,
    /// not silently pass by. On `Err` the job fails with its checkpoint
    /// parked at the sequence *before* the event — every retry re-reads the
    /// event from the database, so deploying a consumer that understands
    /// the payload resumes the pipeline automatically, in order, with
    /// nothing skipped.
    ///
    /// Override and return `Ok(())` only when this handler genuinely wants
    /// to move past payloads it cannot decode — an explicit, auditable
    /// decision (consider recording `error.failure` somewhere durable
    /// first). The checkpoint then advances over the event exactly as for a
    /// [`skip`](EventCtx::skip). Any work done here must tolerate replay
    /// (the event is redelivered if the acknowledgement's checkpoint was
    /// not yet persisted at a crash).
    fn handle_undecodable(
        &self,
        error: &UndecodableDelivery<L>,
    ) -> impl std::future::Future<Output = Result<(), Box<dyn std::error::Error + Send + Sync>>> + Send
    {
        let error = error.inner().clone();
        async move { Err(error.into()) }
    }

    /// Where this run resumes, chosen by the handler.
    ///
    /// Called at the start of every run, before the stream is opened, with the
    /// stored checkpoint on lane `L`. A subscriber that has never
    /// checkpointed receives `L`'s beginning.
    ///
    /// Returns the position to resume after. Returning `stored` changes
    /// nothing.
    ///
    /// Returning an earlier position rewinds the subscriber: the runner
    /// commits that position as the checkpoint before delivering anything, and
    /// every event after it is delivered again. The handler's work must
    /// tolerate that redelivery. `L`'s beginning rewinds to the start of the
    /// stream.
    ///
    /// Returning a later position is refused: the run fails with
    /// [`ResumeAheadOfCheckpoint`](crate::out::ResumeAheadOfCheckpoint) and
    /// the checkpoint is unchanged.
    ///
    /// Returning `Err` fails the run and leaves the checkpoint unchanged; the
    /// job retries under its retry settings.
    ///
    /// It runs on every run start, including the reschedule after a shutdown
    /// request or a closed stream, so it must be cheap and must not assume it
    /// runs once per process.
    ///
    /// It is also called by
    /// [`Subscription::await_caught_up`](crate::Subscription::await_caught_up)
    /// and [`Subscription::await_position`](crate::Subscription::await_position),
    /// on any process holding the subscription, whenever the stored checkpoint
    /// has reached the barrier's target. Such a call may happen outside a run
    /// and concurrently with one, and an `Err` from it fails the barrier with
    /// [`ResumeProbeFailed`](crate::out::ResumeProbeFailed). The barrier treats
    /// an earlier answer as "not caught up".
    ///
    /// So the answer must depend only on the stored position passed in and on
    /// durable state the handler can read, and the call must not have effects
    /// that a barrier call would repeat harmfully. It may run many times, from
    /// runs and from barriers.
    fn resume_from(
        &self,
        stored: L::Position,
    ) -> impl std::future::Future<
        Output = Result<L::Position, Box<dyn std::error::Error + Send + Sync>>,
    > + Send {
        async move { Ok(stored) }
    }

    /// Apply everything collected since the last flush. Called at most once
    /// per batch landing, inside the batch transaction, before the
    /// checkpoint commits — items and pointer land atomically.
    ///
    /// `op` is the batch op behind a restricted [`FlushOp`] view: execute
    /// statements or register commit hooks on it for work that must share
    /// the checkpoint's fate; ignore it when flushing to a foreign database
    /// (then make the writes idempotent — the checkpoint only advances after
    /// `Ok`, and a failure replays and re-collects the whole batch). Its
    /// [`position`](FlushOp::position) is where the batch lands on `L`.
    fn flush(
        &self,
        op: &mut FlushOp<'_, L>,
        items: Self::Batch,
    ) -> impl std::future::Future<Output = Result<(), Box<dyn std::error::Error + Send + Sync>>> + Send
    {
        let _ = (op, items);
        async { Ok(()) }
    }
}

/// Object-safe bridge handing the handler's typed [`flush`] to the runner's
/// flush path (and to [`EventCtx::consume`]'s entry fence) with the
/// handler type erased.
///
/// [`flush`]: SingletonSubscriber::flush
struct SubscriberFlusher<H, P, L> {
    handler: Arc<H>,
    _payload: std::marker::PhantomData<fn() -> (P, L)>,
}

impl<H, P, L> ItemFlush<H::Batch, ()> for SubscriberFlusher<H, P, L>
where
    H: SingletonSubscriber<P, L>,
    P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
    L: Lane,
{
    fn flush_items<'a>(
        &'a self,
        op: &'a mut es_entity::DbOp<'static>,
        items: H::Batch,
        state: &'a OutboxEventJobState,
    ) -> BoxFuture<'a, Result<(), HandlerError>> {
        Box::pin(async move {
            let mut op =
                FlushOp::<L>::new(op, L::checkpoint(state.sequence, state.commit_sequence));
            self.handler.flush(&mut op, items).await
        })
    }

    fn position_of(&self, state: &OutboxEventJobState) -> StreamPosition {
        L::checkpoint(state.sequence, state.commit_sequence).into()
    }
}

/// The subscription's cursor on `L`, in the dynamic form the ctx plumbing uses.
fn checkpoint_of<L: Lane>(state: &OutboxEventJobState) -> StreamPosition {
    L::checkpoint(state.sequence, state.commit_sequence).into()
}

/// What [`decide_lane`] decided, before any I/O happens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LaneChoice {
    /// Stay on the insert lane from the stored insert cursor.
    Insert(EventSequence),
    /// Continue on the commit lane from the stored commit cursor.
    Commit(CommitSequence),
}

/// Decide the lane from stored state and configuration.
///
/// Pure, so the rules — in particular the two refusals — are testable without
/// a job, a pool or a running runner.
pub(crate) fn decide_lane(
    stored_commit: Option<CommitSequence>,
    stored_insert: EventSequence,
    configured: Ordering,
) -> Result<LaneChoice, crate::out::error::LaneMismatch> {
    match (stored_commit, configured) {
        (None, Ordering::Insert) => Ok(LaneChoice::Insert(stored_insert)),
        (Some(commit_sequence), Ordering::Commit) => Ok(LaneChoice::Commit(commit_sequence)),
        (None, Ordering::Commit) => {
            if stored_insert == EventSequence::BEGIN {
                Ok(LaneChoice::Commit(CommitSequence::BEGIN))
            } else {
                Err(crate::out::error::LaneMismatch {
                    stored: Ordering::Insert,
                    configured: Ordering::Commit,
                })
            }
        }
        (Some(_), Ordering::Insert) => Err(crate::out::error::LaneMismatch {
            stored: Ordering::Commit,
            configured: Ordering::Insert,
        }),
    }
}

const DEFAULT_MAX_BATCH_SIZE: usize = 100;
const DEFAULT_CHECKPOINT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);

/// Which order a subscriber receives persistent events in — the dynamic form of
/// the lane a subscriber declares by implementing
/// [`SingletonSubscriber`] for a [`Lane`](crate::out::Lane).
///
/// Name-clashes with [`std::cmp::Ordering`]; import or path-qualify
/// explicitly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Ordering {
    /// Insert order: a contiguous [`EventSequence`](crate::EventSequence),
    /// gap-filled. The default, and unchanged by the commit lane's existence.
    #[default]
    Insert,
    /// Commit order: a dense [`CommitSequence`](crate::CommitSequence). A
    /// source transaction's events are contiguous and a batch flush never
    /// splits one.
    Commit,
}

impl std::fmt::Display for Ordering {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Insert => f.write_str("insert"),
            Self::Commit => f.write_str("commit"),
        }
    }
}

#[derive(Clone)]
pub struct OutboxEventJobConfig {
    pub job_type: JobType,
    /// Backoff for the subscriber when its handler errors. Defaults to
    /// [`DEFAULT_RESIDENT_RETRY_SETTINGS`](crate::DEFAULT_RESIDENT_RETRY_SETTINGS)
    /// (1s..8s..30s with 20% jitter and a 60s healthy-run attempt reset) rather
    /// than [`RetrySettings::default`], so occasional transient failures on an
    /// always-on listener do not escalate into multi-hour stalls.
    pub retry_settings: RetrySettings,
    pub max_batch_size: usize,
    pub checkpoint_interval: std::time::Duration,
    /// Fixed first-collect window; see [`Self::with_batch_window`].
    pub batch_window: std::time::Duration,
    /// Hold batches until full while catching up; see
    /// [`Self::with_full_batches_during_catch_up`].
    pub full_batches_during_catch_up: bool,
}

impl OutboxEventJobConfig {
    /// Construct a singleton subscriber config with resident-appropriate
    /// defaults — in particular
    /// [`DEFAULT_RESIDENT_RETRY_SETTINGS`](crate::DEFAULT_RESIDENT_RETRY_SETTINGS).
    pub fn new(job_type: JobType) -> Self {
        Self {
            job_type,
            retry_settings: crate::DEFAULT_RESIDENT_RETRY_SETTINGS,
            max_batch_size: DEFAULT_MAX_BATCH_SIZE,
            checkpoint_interval: DEFAULT_CHECKPOINT_INTERVAL,
            batch_window: std::time::Duration::ZERO,
            full_batches_during_catch_up: false,
        }
    }

    /// Override [`retry_settings`](Self::retry_settings) for this subscriber.
    pub fn with_retry_settings(mut self, settings: RetrySettings) -> Self {
        self.retry_settings = settings;
        self
    }

    /// Backstop on how many collected events may share one batch before the
    /// runner force-flushes. Bounds the replay window and the flushed
    /// accumulator size of handlers that always
    /// [`collect`](crate::out::EventCtx::collect_with); handlers remain the
    /// primary size control by entering
    /// [`consume`](crate::out::EventCtx::consume), whose fence lands the
    /// pending batch.
    pub fn with_max_batch_size(mut self, max_batch_size: usize) -> Self {
        self.max_batch_size = max_batch_size.max(1);
        self
    }

    /// Coalesce collected items for a fixed window starting at the first
    /// collect. Later arrivals never extend the deadline. Temporary stream
    /// pauses do not flush early; at the deadline the runner flushes at the
    /// next source commit-group boundary, even with continuously ready input.
    ///
    /// A full batch stops fetching at a group boundary and lands there
    /// without waiting: it cannot grow, so the window would only delay it.
    /// A [`consume`](crate::out::EventCtx::consume) entry also lands the
    /// pending batch without waiting: the runner reads nothing while the
    /// fence lands, so the window would only stall the consuming event.
    /// Every other nonempty landing trigger (including undecodable events
    /// and shutdown) honors the deadline. The next window starts only
    /// after the prior batch lands. Skip-only checkpoint cadence and isolated
    /// consume ops are unchanged. Zero (the default) preserves immediate
    /// backlog-drained flushing. Collected work must tolerate whole-batch
    /// replay on failure. The window caps the landing rate of the live
    /// stream; to land full batches while replaying a backlog instead, see
    /// [`Self::with_full_batches_during_catch_up`].
    pub fn with_batch_window(mut self, window: std::time::Duration) -> Self {
        self.batch_window = window;
        self
    }

    /// Land only full batches while the subscriber is catching up.
    ///
    /// By default a subscriber is real-time: a pending batch lands as soon as
    /// nothing more is ready to read, or at its
    /// [`batch window`](Self::with_batch_window) if one is set. During a
    /// replay that lands a batch at every pause in reads, so a batch larger
    /// than one backfill page lands at about one page, whatever
    /// `max_batch_size` says.
    ///
    /// With this switch on, while the lane has enough known events to fill
    /// the open batch, the batch lands only when it is full: neither the
    /// window deadline nor a pause in reads lands it. Catching up means
    /// `backlog >= max_batch_size - seen`, where `backlog` is how many events
    /// the lane knows of past the last delivered one, and `seen` is how many
    /// events were delivered since the open batch armed, skips included.
    /// Once the lane can no longer fill the batch, the real-time rules apply
    /// again: the window deadline if one is armed (an already passed one
    /// lands at once), otherwise landing as soon as nothing is ready. It is
    /// independent of the window and never applies to a batch the lane
    /// cannot fill.
    ///
    /// The hold also ends once `seen` reaches `max_batch_size`, so a
    /// subscriber that skips most events holds a small batch (and its
    /// checkpoint) for at most `max_batch_size` deliveries.
    ///
    /// There is no timeout: if reads stop while backlog exists, the runner
    /// waits for them, as it already does inside a source commit group. The
    /// read path owns its own liveness (gap filling, backfill wake-ups,
    /// retries), and a timer here would mask a read-path fault. Shutdown
    /// still interrupts the wait.
    ///
    /// The backlog is approximate. On the insert lane the head counts
    /// sequences allocated to transactions that have not committed, so a
    /// nearly full batch at the tip can be held until that writer commits or
    /// the gap filler's grace period fills the hole. The commit lane counts
    /// the insert rows its fold has not reached yet, so it knows the whole
    /// backlog from the start of a fresh boot, and inherits the same tip
    /// behaviour.
    pub fn with_full_batches_during_catch_up(mut self) -> Self {
        self.full_batches_during_catch_up = true;
        self
    }

    /// Maximum staleness of the persisted checkpoint over skip-only
    /// stretches (where no transaction happens at all and the pointer only
    /// advances in memory). Never delays event handling — it only bounds how
    /// many harmless no-op replays a crash can cause.
    pub fn with_checkpoint_interval(mut self, interval: std::time::Duration) -> Self {
        self.checkpoint_interval = interval;
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub(in crate::out) struct OutboxEventJobData {}

pub(in crate::out) struct OutboxEventJobInitializer<H, P, Tables, L>
where
    H: SingletonSubscriber<P, L>,
    P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
    Tables: MailboxTables,
    L: Lane,
{
    outbox: Outbox<P, Tables>,
    handler: Arc<H>,
    job_type: JobType,
    retry_settings: RetrySettings,
    max_batch_size: usize,
    checkpoint_interval: std::time::Duration,
    batch_window: std::time::Duration,
    full_batches_during_catch_up: bool,
    _lane: std::marker::PhantomData<fn() -> L>,
}

impl<H, P, Tables, L> OutboxEventJobInitializer<H, P, Tables, L>
where
    H: SingletonSubscriber<P, L>,
    P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
    Tables: MailboxTables,
    L: Lane,
{
    pub fn new(outbox: Outbox<P, Tables>, handler: Arc<H>, config: &OutboxEventJobConfig) -> Self {
        Self {
            outbox,
            handler,
            job_type: config.job_type.clone(),
            retry_settings: config.retry_settings.clone(),
            max_batch_size: config.max_batch_size,
            checkpoint_interval: config.checkpoint_interval,
            batch_window: config.batch_window,
            full_batches_during_catch_up: config.full_batches_during_catch_up,
            _lane: std::marker::PhantomData,
        }
    }
}

impl<H, P, Tables, L> ResidentJobInitializer for OutboxEventJobInitializer<H, P, Tables, L>
where
    H: SingletonSubscriber<P, L>,
    P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
    Tables: MailboxTables,
    L: Lane,
{
    type Config = OutboxEventJobData;

    fn job_type(&self) -> JobType {
        self.job_type.clone()
    }

    fn retry_on_error_settings(&self) -> RetrySettings {
        self.retry_settings.clone()
    }

    fn init(
        &self,
        _job: &Job,
    ) -> Result<Box<dyn ResidentJobRunner>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Box::new(OutboxEventJobRunner::<H, P, Tables, L> {
            outbox: self.outbox.clone(),
            handler: self.handler.clone(),
            max_batch_size: self.max_batch_size,
            checkpoint_interval: self.checkpoint_interval,
            batch_window: self.batch_window,
            full_batches_during_catch_up: self.full_batches_during_catch_up,
            _lane: std::marker::PhantomData,
        }))
    }
}

struct OutboxEventJobRunner<H, P, Tables, L>
where
    H: SingletonSubscriber<P, L>,
    P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
    Tables: MailboxTables,
    L: Lane,
{
    outbox: Outbox<P, Tables>,
    handler: Arc<H>,
    max_batch_size: usize,
    checkpoint_interval: std::time::Duration,
    batch_window: std::time::Duration,
    full_batches_during_catch_up: bool,
    _lane: std::marker::PhantomData<fn() -> L>,
}

#[async_trait]
impl<H, P, Tables, L> ResidentJobRunner for OutboxEventJobRunner<H, P, Tables, L>
where
    H: SingletonSubscriber<P, L>,
    P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
    Tables: MailboxTables,
    L: Lane,
{
    async fn run(
        &self,
        current_job: CurrentJob,
    ) -> Result<ResidentJobCompletion, Box<dyn std::error::Error + Send + Sync>> {
        self.run_persistent(current_job).await
    }
}

impl<H, P, Tables, L> OutboxEventJobRunner<H, P, Tables, L>
where
    H: SingletonSubscriber<P, L>,
    P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
    Tables: MailboxTables,
    L: Lane,
{
    /// Open `L`'s stream at the stored cursor, refusing a subscription
    /// established on the other lane.
    fn select_lane(
        &self,
        state: &OutboxEventJobState,
    ) -> Result<crate::out::LaneListener<L, P>, ObixFault> {
        let start_after = L::resume_from(state.sequence, state.commit_sequence)?;
        // `L::require` ran at registration, so the lane being off by the time
        // this job runs has no caller left to correct it.
        Ok(self.outbox.listen::<L>(start_after).narrow_rejected()?)
    }

    async fn run_persistent(
        &self,
        mut current_job: CurrentJob,
    ) -> Result<ResidentJobCompletion, Box<dyn std::error::Error + Send + Sync>> {
        let mut state = decode_execution_state(&current_job)?.unwrap_or_default();

        // Validates the lane exactly as `select_lane` does.
        let stored = L::resume_from(state.sequence, state.commit_sequence)?;

        let resume = self.handler.resume_from(stored).await?;

        if resume > stored {
            return Err(ObixFault::from(ResumeAheadOfCheckpoint {
                stored: stored.into(),
                requested: resume.into(),
            })
            .into());
        }

        if resume < stored {
            // Committed before the stream opens, so a crash after the first
            // flush cannot resume from the old cursor.
            let (sequence, commit_sequence) =
                L::rewound(state.sequence, state.commit_sequence, resume);
            state = OutboxEventJobState {
                sequence,
                commit_sequence,
                paused: None,
            };
            persist_checkpoint(&mut current_job, &state, None).await?;
            tracing::info!(
                from = %stored,
                to = %resume,
                "outbox subscriber rewound by its handler"
            );
        }

        let persistent = self.select_lane(&state)?;
        let flusher = SubscriberFlusher::<H, P, L> {
            handler: self.handler.clone(),
            _payload: std::marker::PhantomData,
        };
        run_persistent_loop(
            self,
            current_job,
            state,
            persistent,
            &flusher,
            Singleton,
            LoopCadence {
                max_batch_size: self.max_batch_size,
                checkpoint_interval: self.checkpoint_interval,
                batch_window: self.batch_window,
                full_batches_during_catch_up: self.full_batches_during_catch_up,
            },
        )
        .await
    }
}

impl<H, P, Tables, L> PersistentDispatch<P, L, Singleton> for OutboxEventJobRunner<H, P, Tables, L>
where
    H: SingletonSubscriber<P, L>,
    P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
    Tables: MailboxTables,
    L: Lane,
{
    type Batch = H::Batch;

    async fn dispatch<'inv>(
        &self,
        parts: CtxParts<'inv, Singleton>,
        batch: &'inv mut H::Batch,
        flusher: &'inv dyn ItemFlush<H::Batch, ()>,
        event: &EventDelivery<P, L>,
    ) -> Result<Outcome, HandlerError> {
        let ctx = EventCtx {
            parts,
            batch,
            flusher,
        };
        // The Handled token is branded with the invocation lifetime (it
        // cannot leave this call) and every path that mints one consumes
        // the ctx — so the outcome is authentic by construction.
        Ok(self.handler.handle_persistent(ctx, event).await?.outcome)
    }

    async fn undecodable(&self, error: &UndecodableDelivery<L>) -> Result<(), HandlerError> {
        self.handler.handle_undecodable(error).await
    }
}

/// What the shared persistent loop calls into: the one place a runner decides
/// how an event reaches its handler, and with which ctx.
pub(crate) trait PersistentDispatch<P, L, Ld>: Send + Sync
where
    P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
    L: Lane,
    Ld: Landing<Verdict = (), Landed = ()>,
{
    type Batch: Default + Send + 'static;

    /// Hand one event to the handler and return how it resolved.
    fn dispatch<'inv>(
        &self,
        parts: CtxParts<'inv, Ld>,
        batch: &'inv mut Self::Batch,
        flusher: &'inv dyn ItemFlush<Self::Batch, ()>,
        event: &EventDelivery<P, L>,
    ) -> impl std::future::Future<Output = Result<Outcome, HandlerError>> + Send;

    /// Decide the fate of an undecodable event; `Ok` acknowledges it.
    fn undecodable(
        &self,
        error: &UndecodableDelivery<L>,
    ) -> impl std::future::Future<Output = Result<(), HandlerError>> + Send;
}

/// When the shared loop lands on its own initiative: a full batch, an opt-in
/// batch window deadline, or a skip-only stretch unpersisted for the interval.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LoopCadence {
    pub(crate) max_batch_size: usize,
    pub(crate) checkpoint_interval: std::time::Duration,
    pub(crate) batch_window: std::time::Duration,
    /// Hold a batch the lane can still fill; see
    /// [`OutboxEventJobConfig::with_full_batches_during_catch_up`].
    pub(crate) full_batches_during_catch_up: bool,
}

/// Whether the lane has enough known events to fill the open batch: the
/// catch-up hold of
/// [`OutboxEventJobConfig::with_full_batches_during_catch_up`]. False once
/// `seen` reaches the ceiling, which bounds how long a mostly-skipping
/// subscriber holds a small batch.
fn lane_can_fill(max_batch_size: usize, seen: usize, backlog: u64) -> bool {
    seen < max_batch_size && backlog >= (max_batch_size - seen) as u64
}

/// The loop behind every always-on persistent runner: batching, landing
/// triggers, checkpoint cadence and shutdown, parameterised by the landing and
/// by how an event reaches its handler.
pub(crate) async fn run_persistent_loop<D, P, L, Ld>(
    dispatch: &D,
    mut current_job: CurrentJob,
    mut state: OutboxEventJobState,
    mut persistent: crate::out::LaneListener<L, P>,
    flusher: &dyn ItemFlush<D::Batch, ()>,
    landing: Ld,
    cadence: LoopCadence,
) -> Result<ResidentJobCompletion, Box<dyn std::error::Error + Send + Sync>>
where
    D: PersistentDispatch<P, L, Ld>,
    P: Serialize + DeserializeOwned + Send + Sync + 'static + Unpin,
    L: Lane,
    Ld: Landing<Verdict = (), Landed = ()>,
{
    let LoopCadence {
        max_batch_size,
        checkpoint_interval,
        batch_window,
        full_batches_during_catch_up,
    } = cadence;
    let mirror = landing.mirror();
    {
        let mut op_slot: Option<es_entity::DbOp<'static>> = None;
        let mut tracker =
            BatchTracker::new(checkpoint_of::<L>(&state), batch_window, max_batch_size);
        let mut in_group = false;
        // Events delivered since the open batch armed, skips included.
        let mut seen: usize = 0;
        let mut batch = D::Batch::default();

        loop {
            // Every landing empties the accumulator, so an empty one means
            // no batch is open and the count restarts.
            if tracker.collected == 0 {
                seen = 0;
            }
            let holding = full_batches_during_catch_up
                && lane_can_fill(max_batch_size, seen, persistent.backlog());
            let item = if let Some(deadline) = tracker.deadline() {
                // Check before polling ready input: neither an endless stream
                // nor skipped events may starve a due/full collected batch.
                // Never cut a source commit group for these triggers.
                let reason = if !in_group && tracker.collected >= max_batch_size {
                    Some("batch_full")
                } else if !in_group && !holding && tokio::time::Instant::now() >= deadline {
                    Some("batch_window")
                } else {
                    None
                };
                if let Some(reason) = reason {
                    let mut parts = CtxParts {
                        op_slot: &mut op_slot,
                        current_job: &mut current_job,
                        state: &mut state,
                        tracker: &mut tracker,
                        landing,
                    };
                    flush_batch(&mut parts, &mut batch, flusher, reason).await?;
                    continue;
                }
                tokio::select! {
                    biased;
                    _ = current_job.shutdown_requested(), if !in_group => {
                        let mut parts = CtxParts {
                            op_slot: &mut op_slot,
                            current_job: &mut current_job,
                            state: &mut state,
                            tracker: &mut tracker,
                            landing,
                        };
                        flush_batch(&mut parts, &mut batch, flusher, "shutdown").await?;
                        return Ok(ResidentJobCompletion::RescheduleNow);
                    }
                    _ = tokio::time::sleep_until(deadline), if !in_group && !holding => {
                        // The top-of-loop check lands without fetching again.
                        continue;
                    }
                    next = persistent.next() => match next {
                        Some(item) => item,
                        None => {
                            let mut parts = CtxParts {
                                op_slot: &mut op_slot,
                                current_job: &mut current_job,
                                state: &mut state,
                                tracker: &mut tracker,
                                landing,
                            };
                            flush_batch(&mut parts, &mut batch, flusher, "stream_closed").await?;
                            return Ok(ResidentJobCompletion::RescheduleNow);
                        }
                    }
                }
            } else if tracker.collected > 0 {
                // A batch is pending (collected items awaiting a flush):
                // only take persistent events that are already buffered —
                // the batch is never held open waiting on the network. A
                // pending stream is itself the flush trigger.
                match persistent.next().now_or_never() {
                    Some(Some(item)) => item,
                    Some(None) => {
                        let mut parts = CtxParts {
                            op_slot: &mut op_slot,
                            current_job: &mut current_job,
                            state: &mut state,
                            tracker: &mut tracker,
                            landing,
                        };
                        flush_batch(&mut parts, &mut batch, flusher, "stream_closed").await?;
                        return Ok(ResidentJobCompletion::RescheduleNow);
                    }
                    None if in_group => match persistent.next().await {
                        Some(item) => item,
                        None => {
                            let mut parts = CtxParts {
                                op_slot: &mut op_slot,
                                current_job: &mut current_job,
                                state: &mut state,
                                tracker: &mut tracker,
                                landing,
                            };
                            flush_batch(&mut parts, &mut batch, flusher, "stream_closed").await?;
                            return Ok(ResidentJobCompletion::RescheduleNow);
                        }
                    },
                    // Catching up: the lane can still fill this batch, so a
                    // pause in reads is not a landing trigger. No timeout —
                    // the read path owns its liveness — but shutdown still
                    // interrupts the wait.
                    None if holding => {
                        tokio::select! {
                            biased;
                            _ = current_job.shutdown_requested() => {
                                let mut parts = CtxParts {
                                    op_slot: &mut op_slot,
                                    current_job: &mut current_job,
                                    state: &mut state,
                                    tracker: &mut tracker,
                                    landing,
                                };
                                flush_batch(&mut parts, &mut batch, flusher, "shutdown").await?;
                                return Ok(ResidentJobCompletion::RescheduleNow);
                            }
                            next = persistent.next() => match next {
                                Some(item) => item,
                                None => {
                                    let mut parts = CtxParts {
                                        op_slot: &mut op_slot,
                                        current_job: &mut current_job,
                                        state: &mut state,
                                        tracker: &mut tracker,
                                        landing,
                                    };
                                    flush_batch(&mut parts, &mut batch, flusher, "stream_closed")
                                        .await?;
                                    return Ok(ResidentJobCompletion::RescheduleNow);
                                }
                            }
                        }
                    }
                    None => {
                        let mut parts = CtxParts {
                            op_slot: &mut op_slot,
                            current_job: &mut current_job,
                            state: &mut state,
                            tracker: &mut tracker,
                            landing,
                        };
                        flush_batch(&mut parts, &mut batch, flusher, "backlog_drained").await?;
                        continue;
                    }
                }
            } else {
                tokio::select! {
                    biased;
                    _ = current_job.shutdown_requested() => {
                        if tracker.persisted < checkpoint_of::<L>(&state) {
                            persist_checkpoint(&mut current_job, &state, mirror)
                                .await?;
                        }
                        return Ok(ResidentJobCompletion::RescheduleNow);
                    }
                    _ = tokio::time::sleep_until(tracker.last_persist + checkpoint_interval),
                        if tracker.persisted < checkpoint_of::<L>(&state) => {
                        persist_checkpoint(&mut current_job, &state, mirror)
                            .await?;
                        tracker.persisted = checkpoint_of::<L>(&state);
                        tracker.last_persist = tokio::time::Instant::now();
                        continue;
                    }
                    next = persistent.next() => match next {
                        Some(item) => item,
                        None => {
                            if tracker.persisted < checkpoint_of::<L>(&state) {
                                persist_checkpoint(&mut current_job, &state, mirror).await?;
                            }
                            return Ok(ResidentJobCompletion::RescheduleNow);
                        }
                    }
                }
            };

            // An undecodable payload arrives as the stream's `Err` arm and
            // never reaches handle_persistent: handle_undecodable decides its
            // fate. The pending batch lands FIRST — completed work and its
            // checkpoint (at the sequence *before* this event) are durable
            // regardless of the outcome, and no batch transaction spans the
            // foreign handle_undecodable await (the same fence as
            // consume's entry). Then `Ok` acknowledges the event
            // (the checkpoint advances over it like a skip); any `Err` — the
            // default — fails the job with the checkpoint parked before the
            // event, so every retry re-reads it and nothing is ever skipped.
            let event = match item {
                Ok(event) => event,
                Err(undecodable) => {
                    let mut parts = CtxParts {
                        op_slot: &mut op_slot,
                        current_job: &mut current_job,
                        state: &mut state,
                        tracker: &mut tracker,
                        landing,
                    };
                    flush_batch(&mut parts, &mut batch, flusher, "undecodable_event").await?;
                    match dispatch.undecodable(&undecodable).await {
                        Ok(()) => {
                            // INVARIANT: both cursors advance. Leaving
                            // `commit_sequence` behind redelivers the event
                            // after every restart.
                            state.sequence = undecodable.sequence;
                            L::record(&mut state.commit_sequence, undecodable.position());
                            continue;
                        }
                        Err(error) => {
                            if tracker.persisted < checkpoint_of::<L>(&state) {
                                persist_checkpoint(&mut current_job, &state, mirror).await?;
                            }
                            return Err(error);
                        }
                    }
                }
            };

            let parts = CtxParts {
                op_slot: &mut op_slot,
                current_job: &mut current_job,
                state: &mut state,
                tracker: &mut tracker,
                landing,
            };
            let outcome = dispatch
                .dispatch(parts, &mut batch, flusher, &event)
                .await?;
            state.sequence = event.sequence;
            L::record(&mut state.commit_sequence, event.position());
            in_group = !event.is_boundary();
            if tracker.collected > 0 {
                seen = seen.saturating_add(1);
            }
            match outcome {
                Outcome::Skip => {}
                Outcome::Commit => {
                    let mut parts = CtxParts {
                        op_slot: &mut op_slot,
                        current_job: &mut current_job,
                        state: &mut state,
                        tracker: &mut tracker,
                        landing,
                    };
                    flush_batch(&mut parts, &mut batch, flusher, "commit").await?;
                }
                Outcome::Collect => {
                    if tracker.collected >= max_batch_size && !in_group {
                        let mut parts = CtxParts {
                            op_slot: &mut op_slot,
                            current_job: &mut current_job,
                            state: &mut state,
                            tracker: &mut tracker,
                            landing,
                        };
                        flush_batch(&mut parts, &mut batch, flusher, "batch_full").await?;
                    }
                }
                Outcome::Pause(_) | Outcome::CommitAndPause(_) => {
                    // Type-gated unreachable: only KeyedEventCtx, StagedOp
                    // and Suspended can mint these, and a singleton
                    // subscriber's EventCtx reaches none of them.
                    unreachable!(
                        "Outcome::Pause/CommitAndPause cannot be minted from a singleton \
                         subscriber's EventCtx"
                    )
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::out::lane::CommitOrder;

    #[test]
    fn insert_lane_stays_on_the_insert_cursor() {
        let choice = decide_lane(None, EventSequence::from(7u64), Ordering::Insert);
        assert_eq!(choice, Ok(LaneChoice::Insert(EventSequence::from(7u64))));
    }

    #[test]
    fn commit_lane_continues_from_the_commit_cursor() {
        let choice = decide_lane(
            Some(CommitSequence::from(4u64)),
            EventSequence::from(9u64),
            Ordering::Commit,
        );
        assert_eq!(choice, Ok(LaneChoice::Commit(CommitSequence::from(4u64))));
    }

    /// A subscription that has never checkpointed is on no lane yet, so it
    /// starts on the configured one from the beginning of that lane.
    #[test]
    fn a_fresh_subscription_starts_at_the_beginning_of_the_commit_lane() {
        let choice = decide_lane(None, EventSequence::BEGIN, Ordering::Commit);
        assert_eq!(choice, Ok(LaneChoice::Commit(CommitSequence::BEGIN)));
    }

    /// The two cursors count different things, so an established
    /// subscription cannot be moved by flipping one enum value.
    #[test]
    fn switching_an_established_subscription_to_commit_is_refused() {
        let error =
            decide_lane(None, EventSequence::from(12u64), Ordering::Commit).expect_err("refuses");
        assert_eq!(
            error,
            crate::out::error::LaneMismatch {
                stored: Ordering::Insert,
                configured: Ordering::Commit,
            }
        );
        assert!(error.to_string().contains("register a new job type"));
    }

    #[test]
    fn switching_back_to_the_insert_lane_is_refused() {
        let error = decide_lane(
            Some(CommitSequence::from(3u64)),
            EventSequence::from(9u64),
            Ordering::Insert,
        )
        .expect_err("refuses");
        assert_eq!(
            error,
            crate::out::error::LaneMismatch {
                stored: Ordering::Commit,
                configured: Ordering::Insert,
            }
        );
        assert!(error.to_string().contains("register a new job type"));
    }

    #[test]
    fn rewinding_either_lane_to_its_beginning_is_a_never_run_state() {
        let (sequence, commit) =
            InsertOrder::rewound(EventSequence::from(9u64), None, EventSequence::BEGIN);
        assert_eq!((sequence, commit), (EventSequence::BEGIN, None));
        assert!(decide_lane(commit, sequence, Ordering::Insert).is_ok());

        let (sequence, commit) = CommitOrder::rewound(
            EventSequence::from(9u64),
            Some(CommitSequence::from(4u64)),
            CommitSequence::BEGIN,
        );
        assert_eq!((sequence, commit), (EventSequence::BEGIN, None));
        assert_eq!(
            decide_lane(commit, sequence, Ordering::Commit),
            Ok(LaneChoice::Commit(CommitSequence::BEGIN))
        );
    }

    #[test]
    fn rewinding_the_insert_lane_sets_the_sequence_and_clears_the_commit_cursor() {
        let (sequence, commit) =
            InsertOrder::rewound(EventSequence::from(9u64), None, EventSequence::from(3u64));
        assert_eq!(sequence, EventSequence::from(3u64));
        assert!(commit.is_none());
        assert_eq!(
            decide_lane(commit, sequence, Ordering::Insert),
            Ok(LaneChoice::Insert(EventSequence::from(3u64)))
        );
    }

    #[test]
    fn rewinding_the_commit_lane_sets_the_cursor_and_keeps_the_sequence() {
        let (sequence, commit) = CommitOrder::rewound(
            EventSequence::from(9u64),
            Some(CommitSequence::from(6u64)),
            CommitSequence::from(2u64),
        );
        assert_eq!(commit, Some(CommitSequence::from(2u64)));
        assert_eq!(sequence, EventSequence::from(9u64));
        assert_eq!(
            decide_lane(commit, sequence, Ordering::Commit),
            Ok(LaneChoice::Commit(CommitSequence::from(2u64)))
        );
    }

    #[test]
    fn lane_can_fill_needs_the_remaining_capacity() {
        assert!(lane_can_fill(10, 4, 6));
        assert!(lane_can_fill(10, 0, 1_000));
        assert!(!lane_can_fill(10, 4, 5));
        assert!(!lane_can_fill(10, 0, 0));
    }

    #[test]
    fn lane_can_fill_ends_once_a_batch_of_deliveries_was_seen() {
        assert!(!lane_can_fill(10, 10, u64::MAX));
        // No underflow past the ceiling.
        assert!(!lane_can_fill(10, 11, u64::MAX));
    }

    #[test]
    fn full_batches_during_catch_up_is_opt_in() {
        let config = OutboxEventJobConfig::new(JobType::new("test"));
        assert!(!config.full_batches_during_catch_up);
        let window = std::time::Duration::from_millis(250);
        let config = config
            .with_batch_window(window)
            .with_full_batches_during_catch_up();
        assert!(config.full_batches_during_catch_up);
        assert_eq!(config.batch_window, window);
    }

    #[test]
    fn batch_window_is_opt_in() {
        let config = OutboxEventJobConfig::new(JobType::new("singleton-window-default"));
        assert_eq!(config.batch_window, std::time::Duration::ZERO);
        let window = std::time::Duration::from_secs(2);
        assert_eq!(config.with_batch_window(window).batch_window, window);
    }

    #[test]
    fn job_config_uses_resident_retry_defaults() {
        let config = OutboxEventJobConfig::new(JobType::new("singleton-retry-default"));
        assert_eq!(
            format!("{:?}", config.retry_settings),
            format!("{:?}", crate::DEFAULT_RESIDENT_RETRY_SETTINGS)
        );
        assert_eq!(
            config.retry_settings.backoff.transient_min(),
            std::time::Duration::from_secs(1)
        );
        assert_eq!(
            config.retry_settings.backoff.fatal_min(),
            std::time::Duration::from_secs(8)
        );
        assert_eq!(
            config.retry_settings.backoff.max(),
            std::time::Duration::from_secs(30)
        );
        assert_eq!(config.retry_settings.backoff.jitter_pct(), 20);
        assert_eq!(
            config.retry_settings.attempt_reset_after_healthy_run,
            Some(std::time::Duration::from_secs(60))
        );
    }

    #[test]
    fn job_config_carries_overridden_retry_settings() {
        let custom = RetrySettings {
            attempt_reset_after_healthy_run: None,
            ..RetrySettings::default()
        };
        let config = OutboxEventJobConfig::new(JobType::new("singleton-retry-custom"))
            .with_retry_settings(custom.clone());
        assert_eq!(
            format!("{:?}", config.retry_settings),
            format!("{custom:?}")
        );
    }
}
