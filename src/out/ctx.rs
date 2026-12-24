//! Handler-controlled transaction scoping for outbox event-handler jobs.
//!
//! Every persistent event delivered to an
//! [`SingletonSubscriber`](super::SingletonSubscriber) comes with an
//! [`EventCtx`] that the handler must resolve into a [`Handled`] token by
//! choosing exactly one of three entry verbs — a monotone cost ladder:
//!
//! | verb | meaning | cost |
//! |------|---------|------|
//! | [`EventCtx::skip`] | not my event | zero — no transaction is opened |
//! | [`EventCtx::collect_with`] (and the [`collect`](EventCtx::collect) sugar) | contribute an item to the pending batch's accumulator | zero at collect time — one [`flush`](super::SingletonSubscriber::flush) call per batch applies all items |
//! | [`EventCtx::consume`] | land the pending batch first, then do my work in a fresh op | my event is its own atomic unit, fenced from history |
//!
//! and — when an op was taken — the single exit verb
//! [`IsolatedOp::commit`], which lands the op (work + checkpoint,
//! atomically) when the invocation returns.
//!
//! A pending batch is **only ever collected items**: no transaction is left
//! open across event invocations. By default it exists only while there is
//! ready persistent backlog, adding no latency at low traffic. Singleton
//! subscribers can opt into a fixed first-collect batch window via
//! [`with_batch_window`](super::OutboxEventJobConfig::with_batch_window):
//! collection then spans temporary stream pauses, and a nonempty landing
//! waits for that deadline **before** opening its transaction — unless the
//! batch already reached `max_batch_size`, which has nothing left to
//! coalesce and lands at its next commit-group boundary, or the landing is
//! a [`consume`](EventCtx::consume) entry: the runner reads nothing while
//! that fence lands, so waiting there would stall the consuming event
//! without coalescing anything.
//!
//! Every flush — whichever of the triggers fires — first hands all collected
//! items to the handler's [`flush`](super::SingletonSubscriber::flush) inside
//! a transaction opened for the landing, then persists the checkpoint at the
//! last *fully handled* sequence (skips included), then commits: items, work
//! and pointer are inseparable. A failed flush rolls everything back and
//! replays the whole batch (items are re-collected), so collected work must
//! tolerate wholesale replay.
//!
//! # The two ctx types, and why they differ
//!
//! [`EventCtx`] and [`KeyedEventCtx`] are facades over the same internals,
//! not a fork — but they deliberately expose different verbs:
//!
//! | capability | singleton | keyed |
//! |------------|-----------|-------|
//! | ephemeral delivery | no — see [`EphemeralOutbox`](crate::EphemeralOutbox) | no |
//! | [`pause_until`](KeyedEventCtx::pause_until), staged chains | no — by presence | yes |
//! | dormancy / wake | no | yes |
//! | finish (end from a flush) | no — by presence | yes |
//!
//! The asymmetry is the **presence contract**, not scheduling mechanics. A
//! singleton subscriber is always on. A verb that pauses consumption
//! contradicts the property that defines the mode — which is why the pause
//! and staged verbs are keyed-only, and why nothing is gained by adding a
//! pause-less staged variant to the singleton.
//!
//! A single-instance flow that genuinely needs to pause or stage is
//! persistent-only by definition. Host it as a keyed subscriber with one
//! static key — a legitimate and intended shape (foreign-system relays with
//! backpressure, single-instance exporters), which also brings dormancy for
//! free.

use crate::error::ObixFault;
use serde::{Deserialize, Serialize};

use std::marker::PhantomData;

use job::CurrentJob;
use tracing::Instrument;

use crate::out::lane::{InsertOrder, Lane};
use crate::out::subscription::StreamPosition;
use crate::sequence::{CommitSequence, EventSequence};

/// Error type shared with the handler trait methods.
pub(crate) type HandlerError = Box<dyn std::error::Error + Send + Sync>;

/// Decode the running job's committed state. Absent — no execution row, or a
/// job that has not checkpointed yet — reads as `None`, which each runner
/// resolves to its own starting cursor.
///
/// Both runners decode the same type under the same rule-4 override, so it is
/// written once; the laned return is what makes `.map_err(Variant)?` enough at
/// the two call sites, and it has to happen in a laned frame. Boxing the
/// wrapper raw would leave the boundary's `Fault::classify` to find the bare
/// `serde_json::Error` underneath and lane it `Fatal(Invariant)` — silently
/// losing the `Fatal(CorruptState)` these bytes earn by coming out of Postgres.
pub(crate) fn decode_execution_state(
    current_job: &CurrentJob,
) -> Result<Option<OutboxEventJobState>, ObixFault> {
    Ok(current_job
        .execution_state::<OutboxEventJobState>()
        .map_err(crate::out::error::CouldNotDecodeStored::ExecutionState)?)
}

/// Persisted execution state of an outbox event-handler job: the sequence of
/// the last fully handled persistent event, plus (keyed subscribers only)
/// where the member last paused.
#[derive(Default, Clone, Serialize, Deserialize)]
pub(crate) struct OutboxEventJobState {
    pub(crate) sequence: EventSequence,
    /// The cursor on the commit-ordered lane. Its presence is what marks a
    /// subscription as checkpointed under `Ordering::Commit`; on the insert
    /// lane it stays `None` and `sequence` is the cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) commit_sequence: Option<CommitSequence>,
    /// Where and until when the member last paused. Read at run start: a
    /// wake that finds nothing persisted beyond the paused event is answered
    /// by pausing again, without the subscriber being invoked. Stale by
    /// construction once the cursor is past `sequence`.
    ///
    /// `serde(default)` so execution-state rows written before pausing
    /// existed still decode; `skip_serializing_if` so a singleton
    /// subscriber's state stays byte-identical to what it always wrote.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) paused: Option<PausedState>,
}

/// The pause slot: the event the cursor is parked before, and the instant
/// the member asked to be woken at.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct PausedState {
    pub(crate) sequence: EventSequence,
    pub(crate) until: chrono::DateTime<chrono::Utc>,
}

/// Book-keeping the runner shares with [`EventCtx`].
pub(crate) struct BatchTracker {
    /// Number of events that collected items since the last flush. Nonzero
    /// means the accumulator is dirty: a batch is pending, and no checkpoint
    /// may be persisted before the items are flushed. Also what
    /// `max_batch_size` bounds — with no deferred ops, the pending batch is
    /// exactly its collected events.
    pub(crate) collected: usize,
    /// Highest position whose checkpoint has been persisted, on the
    /// subscription's own lane. Dynamic because the ctx types are lane-free.
    pub(crate) persisted: StreamPosition,
    /// When the checkpoint was last persisted (any flush or standalone write).
    pub(crate) last_persist: tokio::time::Instant,
    batch_window: std::time::Duration,
    /// The runner's ceiling on one batch, so the landing fence can tell a
    /// batch that is still filling from one that cannot grow any further.
    max_batch_size: usize,
    deadline: Option<tokio::time::Instant>,
}

impl BatchTracker {
    pub(crate) fn new(
        persisted: StreamPosition,
        batch_window: std::time::Duration,
        max_batch_size: usize,
    ) -> Self {
        Self {
            collected: 0,
            persisted,
            last_persist: tokio::time::Instant::now(),
            batch_window,
            max_batch_size: max_batch_size.max(1),
            deadline: None,
        }
    }

    fn collect(&mut self) {
        if self.collected == 0 && !self.batch_window.is_zero() {
            self.deadline = Some(tokio::time::Instant::now() + self.batch_window);
        }
        self.collected += 1;
    }

    pub(crate) fn deadline(&self) -> Option<tokio::time::Instant> {
        self.deadline
    }

    /// Whether the accumulator has reached the runner's batch ceiling. The
    /// window exists to fill a batch, so a batch that cannot grow has
    /// nothing left to wait for: a catch-up replaying a backlog builds full
    /// batches back to back, and making each one sit out the window adds the
    /// window to every landing (measured at ~17% of a backfill flush) without
    /// coalescing a single extra event.
    pub(crate) fn holds_full_batch(&self) -> bool {
        self.collected >= self.max_batch_size
    }

    /// Disarm the window ahead of a `consume` entry's landing. The runner is
    /// suspended in the fence until the batch lands, so no further event can
    /// join it: like a full batch, it has nothing left to wait for, and
    /// sitting out the window would only stall the consuming event and
    /// everything queued behind it.
    pub(crate) fn close_window(&mut self) {
        self.deadline = None;
    }

    /// Only memory is pending while this runs. Cancellation leaves the batch
    /// unacknowledged, so a subsequent run re-collects it from durable events.
    async fn wait_for_window(&self) {
        if self.holds_full_batch() {
            return;
        }
        if let Some(deadline) = self.deadline {
            tokio::time::sleep_until(deadline).await;
        }
    }
}

/// Copies a keyed member's durable cursor into its `subscriptions` row,
/// inside the same transaction that persists the job checkpoint it mirrors.
///
/// Indirected through a trait object rather than a `Tables` type parameter
/// because everything in this module is shared with the singleton path,
/// which has no subscription row to mirror into and passes `None`. It also
/// keeps the mirror atomic with the checkpoint by construction: both writes
/// land on the same op, so the copy can never claim progress the job did not
/// commit.
///
/// `sqlx::Error`, not a laned carrier: obix owns this trait (it is driven by
/// the runner, never by an es-entity `CommitHook`), and every implementation
/// is a single `Tables::` call, so sqlx is the only error the method can
/// produce. Nothing is lost by leaving it raw: the sole caller is
/// [`commit_checkpoint`], which is laned, so `?` classifies it there.
pub(crate) trait CheckpointMirror: Send + Sync {
    fn mirror<'a>(
        &'a self,
        op: &'a mut es_entity::DbOp<'static>,
        checkpoint: EventSequence,
    ) -> futures::future::BoxFuture<'a, Result<(), sqlx::Error>>;

    /// Delete the member's `subscriptions` row on `op`, in the transaction
    /// that finishes it.
    fn retire<'a>(
        &'a self,
        op: &'a mut es_entity::DbOp<'static>,
    ) -> futures::future::BoxFuture<'a, Result<(), sqlx::Error>>;
}

/// What a keyed flush decided for the member after this landing.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FlushOutcome {
    /// Keep consuming. The default, and the only value a `flush` that does
    /// not override the trait method produces.
    #[default]
    Continue,
    /// This member is done. The runner commits this landing's work and
    /// checkpoint, retires the subscription row and completes the job, in
    /// the same transaction. Keyed-only by construction: a singleton's
    /// `flush` returns `()`.
    ///
    /// A failed finish transaction replays the whole batch, so the handler
    /// sees the same items again and must return `Finish` again; its writes
    /// roll back with the op.
    ///
    /// Allowed from any keyed member: it cancels the member from inside and
    /// completes it, atomically, and the key is then retired: subscribing it
    /// again is rejected with `KeyRetired`.
    ///
    /// A `Finish` landed by a later event's
    /// [`consume`](KeyedEventCtx::consume) ends the member *before* that
    /// event: the event is never handled and `consume()` returns
    /// [`FinishedAtFence`].
    Finish,
}

/// Returned by [`KeyedEventCtx::consume`] when the pending batch it landed
/// ended the member with [`FlushOutcome::Finish`]. The event `consume` was
/// called for is not handled. Propagate it unchanged so the runner can
/// complete the member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FinishedAtFence;

impl std::fmt::Display for FinishedAtFence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the member finished at the consume fence")
    }
}

impl std::error::Error for FinishedAtFence {}

/// How a keyed [`flush_batch`] call ended.
pub(crate) enum Landed {
    /// Landed and committed (or nothing was pending).
    Continue,
    /// The flush asked to finish: the op carries the work, the checkpoint and
    /// the row retirement, uncommitted. Completing the job with it commits all
    /// of it at once.
    Finished(es_entity::DbOp<'static>),
}

/// What a runner does with a batch op once the handler's flush has decided:
/// the verdict the flush can return, and what the landing hands back.
pub(crate) trait Landing: Copy + Send + Sync {
    /// What the handler's flush returns.
    type Verdict: Default + Send;
    /// How a landing ended.
    type Landed;

    /// Nothing was pending, so nothing landed.
    fn idle() -> Self::Landed;

    /// Where this landing copies the checkpoint, if anywhere: the same copy
    /// on a batch landing and on a skip-only persist. Default: nowhere.
    fn mirror(&self) -> Option<&dyn CheckpointMirror> {
        None
    }

    /// Called once, immediately after the landing op is materialised and
    /// before any handler statement runs on it. Default: nothing.
    fn enter(
        self,
        op: &mut es_entity::DbOp<'static>,
    ) -> impl std::future::Future<Output = Result<(), ObixFault>> + Send {
        let _ = op;
        std::future::ready(Ok(()))
    }

    /// Persist the checkpoint on `op` and land it as `verdict` says.
    fn land(
        self,
        verdict: Self::Verdict,
        current_job: &mut CurrentJob,
        state: &mut OutboxEventJobState,
        op: es_entity::DbOp<'static>,
    ) -> impl std::future::Future<Output = Result<Self::Landed, ObixFault>> + Send;
}

/// A singleton runner's landing: no subscription row, so it can only commit.
#[derive(Clone, Copy)]
pub(crate) struct Singleton;

impl Landing for Singleton {
    type Verdict = ();
    type Landed = ();

    fn idle() {}

    async fn land(
        self,
        (): (),
        current_job: &mut CurrentJob,
        state: &mut OutboxEventJobState,
        op: es_entity::DbOp<'static>,
    ) -> Result<(), ObixFault> {
        commit_checkpoint(current_job, op, state, self.mirror()).await
    }
}

/// A keyed member's landing: mirrors the checkpoint into its `subscriptions`
/// row, or retires the row when the flush returns [`FlushOutcome::Finish`].
#[derive(Clone, Copy)]
pub(crate) struct Keyed<'m>(pub(crate) &'m dyn CheckpointMirror);

impl Landing for Keyed<'_> {
    type Verdict = FlushOutcome;
    type Landed = Landed;

    fn idle() -> Landed {
        Landed::Continue
    }

    fn mirror(&self) -> Option<&dyn CheckpointMirror> {
        Some(self.0)
    }

    async fn land(
        self,
        verdict: FlushOutcome,
        current_job: &mut CurrentJob,
        state: &mut OutboxEventJobState,
        mut op: es_entity::DbOp<'static>,
    ) -> Result<Landed, ObixFault> {
        match verdict {
            FlushOutcome::Continue => {
                commit_checkpoint(current_job, op, state, self.mirror()).await?;
                Ok(Landed::Continue)
            }
            FlushOutcome::Finish => {
                state.paused = None;
                current_job
                    .update_execution_state_in_op(&mut op, &*state)
                    .await?;
                self.0.retire(&mut op).await?;
                Ok(Landed::Finished(op))
            }
        }
    }
}

/// The tip row's lock: the first statement of every tip landing, of opening a
/// catch-up, and of a catch-up's join landing.
///
/// `sqlx::Error` for the reason [`CheckpointMirror`] documents.
pub(crate) trait TipLock: Send + Sync {
    /// Lock the row on `op` and read the checkpoint it protects: `None` while
    /// the tip has not reported one.
    fn lock<'a>(
        &'a self,
        op: &'a mut es_entity::DbOp<'static>,
    ) -> futures::future::BoxFuture<'a, Result<Option<EventSequence>, sqlx::Error>>;
}

/// A joinable tip's landing: takes the tip row's lock as the first statement
/// of every landing transaction and mirrors the checkpoint into that row.
#[derive(Clone, Copy)]
pub(crate) struct Tip<'m> {
    pub(crate) mirror: &'m dyn CheckpointMirror,
    pub(crate) lock: &'m dyn TipLock,
}

impl Landing for Tip<'_> {
    type Verdict = ();
    type Landed = ();

    fn idle() {}

    fn mirror(&self) -> Option<&dyn CheckpointMirror> {
        Some(self.mirror)
    }

    async fn enter(self, op: &mut es_entity::DbOp<'static>) -> Result<(), ObixFault> {
        self.lock.lock(op).await?;
        Ok(())
    }

    async fn land(
        self,
        (): (),
        current_job: &mut CurrentJob,
        state: &mut OutboxEventJobState,
        op: es_entity::DbOp<'static>,
    ) -> Result<(), ObixFault> {
        commit_checkpoint(current_job, op, state, Landing::mirror(&self)).await
    }
}

pub(crate) struct CtxParts<'inv, L> {
    pub(crate) op_slot: &'inv mut Option<es_entity::DbOp<'static>>,
    pub(crate) current_job: &'inv mut CurrentJob,
    /// Mutable so the pause verbs can record where the member paused in the
    /// state the runner is about to persist. `sequence` remains the runner's
    /// alone.
    pub(crate) state: &'inv mut OutboxEventJobState,
    pub(crate) tracker: &'inv mut BatchTracker,
    /// [`Singleton`] or [`Keyed`]: decides what a flush may return and how
    /// its batch lands.
    pub(crate) landing: L,
}

/// Proof that a persistent event was resolved in one of the legal ways.
///
/// Only obtainable from [`EventCtx::skip`], [`EventCtx::collect_with`] (or
/// its [`collect`](EventCtx::collect) sugar) or [`IsolatedOp::commit`] — the
/// type system forces every
/// [`handle_persistent`](super::SingletonSubscriber::handle_persistent)
/// invocation to decide the transactional fate of its event.
///
/// The token is branded with the invocation's lifetime, so it cannot leave
/// the invocation that minted it: handlers are `'static`, so stashing a
/// token for a later invocation does not compile —
///
/// ```compile_fail
/// use obix::{EventCtx, Handled};
///
/// struct Evil {
///     stash: std::sync::Mutex<Option<Handled<'static>>>,
/// }
///
/// fn stash_it(ctx: EventCtx<'_>, evil: &Evil) {
///     // error[E0521]: borrowed data escapes outside of function
///     *evil.stash.lock().unwrap() = Some(ctx.skip());
/// }
/// ```
///
/// Combined with the entry verbs consuming the [`EventCtx`] (each invocation
/// can mint exactly one token), the returned token is always *the* token of
/// the current invocation, of the kind that actually happened.
#[must_use = "return the Handled token from handle_persistent"]
pub struct Handled<'inv> {
    pub(crate) outcome: Outcome,
    pub(crate) _invocation: PhantomData<&'inv ()>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Skip,
    Collect,
    Commit,
    /// Keyed-only: my cursor stays *before* this event until the given time.
    /// Only [`KeyedEventCtx::pause_until`] mints this — the singleton runner
    /// never constructs a ctx that can, so this variant is unreachable from
    /// [`EventCtx`].
    Pause(chrono::DateTime<chrono::Utc>),
    /// Keyed-only: commit the staged op left in `op_slot`, but the cursor
    /// still stays *before* this event until the given time. Only
    /// [`StagedOp::pause_until`] mints this.
    CommitAndPause(chrono::DateTime<chrono::Utc>),
}

/// Per-event decision point handed to
/// [`handle_persistent`](super::SingletonSubscriber::handle_persistent).
///
/// Generic over the handler's
/// [`Batch`](super::SingletonSubscriber::Batch) accumulator `B` (defaulting
/// to `()` for handlers that never collect). See the [module docs](self)
/// for the semantics of the three entry verbs.
///
/// # Presence contract
///
/// A singleton subscriber is **always on**. This ctx therefore has no
/// pausing verb — no `pause_until`, no staged chain.
/// Their absence is semantic, not an omission: a verb that suspends
/// consumption would contradict the property that defines the mode.
///
/// ```compile_fail
/// use obix::{EventCtx, Handled};
///
/// fn pause_it<'inv>(ctx: EventCtx<'inv>) -> Handled<'inv> {
///     // error[E0599]: no method named `pause_until` found for struct `EventCtx`
///     //
///     // A flow that pauses or stages is persistent-only by definition —
///     // host it as a keyed subscriber; a single static key is legitimate.
///     ctx.pause_until()
/// }
/// ```
///
/// The control for the negative test above — same signature, with a verb a
/// singleton ctx does have. If this stops compiling, the `compile_fail`
/// above has started passing for the wrong reason:
///
/// ```
/// use obix::{EventCtx, Handled};
///
/// fn resolve_it<'inv>(ctx: EventCtx<'inv>) -> Handled<'inv> {
///     ctx.skip()
/// }
/// ```
#[must_use = "resolve the EventCtx via skip / collect / consume"]
pub struct EventCtx<'inv, B = ()> {
    pub(crate) parts: CtxParts<'inv, Singleton>,
    pub(crate) batch: &'inv mut B,
    pub(crate) flusher: &'inv dyn ItemFlush<B, ()>,
}

impl<'inv, B> EventCtx<'inv, B> {
    /// This event is not for me — no transaction is opened, an open batch op
    /// is left untouched, and the checkpoint advances lazily (piggybacked on
    /// the next flush, or persisted on the configured checkpoint interval).
    pub fn skip(self) -> Handled<'inv> {
        Handled {
            outcome: Outcome::Skip,
            _invocation: PhantomData,
        }
    }

    /// Contribute to the pending batch's accumulator — a pure memory write:
    /// no transaction is opened and no statement is executed now. The runner
    /// hands the accumulated batch to the handler's
    /// [`flush`](super::SingletonSubscriber::flush) exactly once per batch
    /// landing, inside the transaction that commits the checkpoint.
    ///
    /// Collected work shares fate with its neighbors and must tolerate
    /// whole-batch replay: on a failed flush the events replay and their
    /// items are re-collected.
    ///
    /// For `Vec` and `HashMap` accumulators the [`collect`](Self::collect)
    /// sugar is usually more convenient.
    pub fn collect_with(self, f: impl FnOnce(&mut B)) -> Handled<'inv> {
        f(self.batch);
        self.parts.tracker.collect();
        Handled {
            outcome: Outcome::Collect,
            _invocation: PhantomData,
        }
    }

    /// Land the pending batch first (its collected items and its checkpoint,
    /// at the last fully handled sequence), then hand back a fresh op: this
    /// event is its own atomic unit, sharing no fate with history — and none
    /// with the future either, since [`IsolatedOp`] only offers
    /// [`commit`](IsolatedOp::commit).
    ///
    /// This is the failure-isolation fence: if this event's work fails, only
    /// this event replays.
    pub async fn consume(self) -> Result<IsolatedOp<'inv>, HandlerError>
    where
        B: Default,
    {
        let EventCtx {
            mut parts,
            batch,
            flusher,
        } = self;
        parts.tracker.close_window();
        flush_batch(&mut parts, batch, flusher, "consume_entry").await?;
        *parts.op_slot = Some(open_landing_op(parts.current_job, parts.landing).await?);
        let op = parts.op_slot.as_mut().expect("just materialized above");
        Ok(IsolatedOp { op })
    }
}

impl<'inv, T> EventCtx<'inv, Vec<T>> {
    /// [`collect_with`](Self::collect_with) sugar for `Vec` accumulators:
    /// append one item to the pending batch.
    pub fn collect(self, item: T) -> Handled<'inv> {
        self.collect_with(|batch| batch.push(item))
    }
}

impl<'inv, K, V, S> EventCtx<'inv, std::collections::HashMap<K, V, S>>
where
    K: std::hash::Hash + Eq,
    S: std::hash::BuildHasher,
{
    /// [`collect_with`](Self::collect_with) sugar for `HashMap` accumulators:
    /// keyed last-write-wins insert. Persistent events arrive in ascending
    /// sequence, so within a batch this naturally keeps the newest item per
    /// key — the coalescing fold (N updates per key → 1 flushed entry).
    pub fn collect(self, key: K, value: V) -> Handled<'inv> {
        self.collect_with(|batch| {
            batch.insert(key, value);
        })
    }
}

/// An op holding exactly this event's work, fenced from the batch history.
/// Implements [`AtomicOperation`](es_entity::AtomicOperation). The only exit
/// is [`commit`](Self::commit) — isolation from future events is guaranteed
/// by construction, and there is no mutable access to the raw
/// [`es_entity::DbOp`] (only a shared [`Deref`](std::ops::Deref) view):
/// committing, rolling back, or swapping out the underlying op is
/// unrepresentable, so work and checkpoint can only land together, through
/// the runner.
#[must_use = "exit with .commit() to produce the Handled token"]
pub struct IsolatedOp<'inv> {
    op: &'inv mut es_entity::DbOp<'static>,
}

impl<'inv> IsolatedOp<'inv> {
    /// Land my work and my checkpoint, atomically, when the invocation
    /// returns.
    pub fn commit(self) -> Handled<'inv> {
        Handled {
            outcome: Outcome::Commit,
            _invocation: PhantomData,
        }
    }
}

impl std::ops::Deref for IsolatedOp<'_> {
    type Target = es_entity::DbOp<'static>;

    fn deref(&self) -> &Self::Target {
        self.op
    }
}

es_entity::delegate_atomic_operation!(IsolatedOp<'_>, { s => s.op });

pub(crate) type BoxFuture<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// Object-safe bridge from the runner (and [`EventCtx::consume`]'s
/// entry fence) to the handler's typed
/// [`flush`](super::SingletonSubscriber::flush) — erases the handler type so
/// [`EventCtx`] only needs to know the accumulator `B`. The whole
/// [`OutboxEventJobState`] is passed because only the implementor knows its `L`.
/// `V` is the flush's verdict: `()` for a singleton, [`FlushOutcome`] for a
/// keyed member — see [`Landing::Verdict`].
pub(crate) trait ItemFlush<B, V>: Send + Sync {
    fn flush_items<'a>(
        &'a self,
        op: &'a mut es_entity::DbOp<'static>,
        items: B,
        state: &'a OutboxEventJobState,
    ) -> BoxFuture<'a, Result<V, HandlerError>>;

    /// Where the subscription's cursor sits, on the handler's own lane.
    fn position_of(&self, state: &OutboxEventJobState) -> StreamPosition;
}

/// Restricted view of the batch op handed to
/// [`flush`](super::SingletonSubscriber::flush) — everything an
/// [`AtomicOperation`](es_entity::AtomicOperation) can do, and nothing else —
/// plus the lane position this batch lands at.
///
/// Committing belongs to the runner: after `flush` returns `Ok`, the
/// checkpoint is written and the transaction commits — items, work and
/// pointer land atomically. There is no access to the raw
/// [`es_entity::DbOp`], mirroring [`IsolatedOp`]'s sealing.
pub struct FlushOp<'a, L = InsertOrder>
where
    L: Lane,
{
    op: &'a mut es_entity::DbOp<'static>,
    position: L::Position,
}

impl<'a, L> FlushOp<'a, L>
where
    L: Lane,
{
    pub(crate) fn new(op: &'a mut es_entity::DbOp<'static>, position: L::Position) -> Self {
        Self { op, position }
    }

    /// Where this batch lands: the last *fully handled* event on this lane, and
    /// the checkpoint this transaction is about to commit. Folding `max` over the
    /// flushed items understates it when the batch ended on skipped events.
    pub fn position(&self) -> L::Position {
        self.position
    }
}

es_entity::delegate_atomic_operation!([<L: Lane>] FlushOp<'_, L>, { s => s.op });

/// A batch flush failed. Carries the sequence range actually at fault, so
/// the failure is not misattributed to the (innocent) event whose verb
/// happened to trigger the landing — e.g. a later event entering
/// [`consume`](EventCtx::consume).
///
/// Propagates through `handle_persistent` as a boxed error; downcast to
/// re-attribute in logs or traces.
#[derive(Debug)]
pub struct FlushError {
    /// Which trigger landed the batch (`"backlog_drained"`, `"batch_full"`,
    /// `"batch_window"`, `"commit"`, `"consume_entry"`, `"shutdown"`, `"stream_closed"`,
    /// `"undecodable_event"`, and for keyed subscribers `"pause_entry"` and
    /// `"staged_pause"`).
    pub reason: &'static str,
    /// The batch covers positions strictly after this (the last durable
    /// checkpoint)…
    pub after: StreamPosition,
    /// …through this (the last fully handled event).
    pub through: StreamPosition,
    pub source: HandlerError,
}

impl std::fmt::Display for FlushError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "flush of batch ({}, {}] failed (reason={}): {}",
            self.after, self.through, self.reason, self.source
        )
    }
}

impl std::error::Error for FlushError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

/// Open an op for a landing and give the landing its entry hook, before any
/// other statement runs on it. Every op a landing's handler work runs on is
/// materialised here.
pub(crate) async fn open_landing_op<L: Landing>(
    current_job: &CurrentJob,
    landing: L,
) -> Result<es_entity::DbOp<'static>, ObixFault> {
    let mut op = es_entity::DbOp::init_with_clock(current_job.pool(), current_job.clock()).await?;
    landing.enter(&mut op).await?;
    Ok(op)
}

fn flush_batch_span(
    job_id: &job::JobId,
    job_type: &job::JobType,
    reason: &'static str,
    collected: usize,
    checkpoint_seq: u64,
) -> tracing::Span {
    let caller_span = tracing::Span::current();
    let span = tracing::info_span!(
        parent: None,
        "outbox.flush_batch",
        job_id = %job_id,
        job_type = %job_type,
        reason = reason,
        collected = collected,
        checkpoint_seq = checkpoint_seq,
        otel.status_code = tracing::field::Empty,
    );
    if !caller_span.is_none() {
        span.follows_from(&caller_span);
    }
    span
}

fn persist_checkpoint_span(
    job_id: &job::JobId,
    job_type: &job::JobType,
    checkpoint_seq: u64,
) -> tracing::Span {
    let caller_span = tracing::Span::current();
    let span = tracing::info_span!(
        parent: None,
        "outbox.persist_checkpoint",
        job_id = %job_id,
        job_type = %job_type,
        checkpoint_seq = checkpoint_seq,
        otel.status_code = tracing::field::Empty,
    );
    if !caller_span.is_none() {
        span.follows_from(&caller_span);
    }
    span
}

/// Land the pending batch, if any: hand collected items to the handler's
/// flush (inside a transaction opened for the landing) → checkpoint at the
/// last fully handled sequence → commit. Also lands a runner-committed op
/// left in `op_slot` by [`EventCtx::consume`]. No-op when nothing is pending.
async fn land_batch<B: Default, L: Landing>(
    parts: &mut CtxParts<'_, L>,
    batch: &mut B,
    flusher: &dyn ItemFlush<B, L::Verdict>,
    reason: &'static str,
    force: bool,
) -> Result<L::Landed, HandlerError> {
    if parts.op_slot.is_none() && parts.tracker.collected == 0 {
        return Ok(L::idle());
    }
    let span = flush_batch_span(
        parts.current_job.id(),
        parts.current_job.job_type(),
        reason,
        parts.tracker.collected,
        u64::from(parts.state.sequence),
    );
    async move {
        let res = land_batch_inner(parts, batch, flusher, reason, force).await;
        if let Err(ref error) = res {
            tracing::Span::current().record("otel.status_code", "ERROR");
            tracing::error!(error = %error);
        }
        res
    }
    .instrument(span)
    .await
}

async fn land_batch_inner<B: Default, L: Landing>(
    parts: &mut CtxParts<'_, L>,
    batch: &mut B,
    flusher: &dyn ItemFlush<B, L::Verdict>,
    reason: &'static str,
    force: bool,
) -> Result<L::Landed, HandlerError> {
    if parts.tracker.collected > 0 && parts.tracker.deadline().is_some() {
        // A singleton consume fences and drains the accumulator before it
        // opens an isolated op, and it closes the window first (see
        // `BatchTracker::close_window`), so it never waits here either.
        // Keyed/joinable trackers have a zero window (catch-up may already
        // own a join op), so they never wait here.
        // A batch that already hit `max_batch_size` lands without waiting
        // (see `BatchTracker::holds_full_batch`).
        assert!(parts.op_slot.is_none(), "batch window requires no open op");
        parts.tracker.wait_for_window().await;
    }
    let mut verdict = L::Verdict::default();
    if parts.tracker.collected > 0 || force {
        if parts.op_slot.is_none() {
            *parts.op_slot = Some(open_landing_op(parts.current_job, parts.landing).await?);
        }
        // Drain before the call: on error the items are dropped with the op,
        // and the replayed events re-collect them — the accumulator never
        // leaks stale state into a retry.
        let items = std::mem::take(batch);
        parts.tracker.collected = 0;
        let state = &*parts.state;
        let op = parts.op_slot.as_mut().expect("op was materialized above");
        let through = flusher.position_of(state);
        match flusher.flush_items(op, items, state).await {
            Ok(flushed) => verdict = flushed,
            Err(source) => {
                return Err(Box::new(FlushError {
                    reason,
                    after: parts.tracker.persisted,
                    through,
                    source,
                }));
            }
        }
    }
    let op = parts
        .op_slot
        .take()
        .expect("a pending batch always has an op by now");
    let landed = parts
        .landing
        .land(verdict, parts.current_job, parts.state, op)
        .await?;
    parts.tracker.persisted = flusher.position_of(parts.state);
    parts.tracker.last_persist = tokio::time::Instant::now();
    parts.tracker.deadline = None;
    Ok(landed)
}

pub(crate) async fn flush_batch<B: Default, L: Landing>(
    parts: &mut CtxParts<'_, L>,
    batch: &mut B,
    flusher: &dyn ItemFlush<B, L::Verdict>,
    reason: &'static str,
) -> Result<L::Landed, HandlerError> {
    land_batch(parts, batch, flusher, reason, false).await
}

/// [`flush_batch`] for a landing whose handler must run even over an empty
/// batch: a catch-up's join landing, whose `flush` carries the join sequence.
pub(crate) async fn flush_joining<B: Default, L: Landing>(
    parts: &mut CtxParts<'_, L>,
    batch: &mut B,
    flusher: &dyn ItemFlush<B, L::Verdict>,
    reason: &'static str,
) -> Result<L::Landed, HandlerError> {
    land_batch(parts, batch, flusher, reason, true).await
}

/// Write the checkpoint — and, for a keyed member, its mirrored copy — onto
/// `op`, then commit.
///
/// The one place both land, which is what makes the mirror atomic with the
/// checkpoint by construction: the copy can never claim progress the job did
/// not commit. Shared by [`flush_batch`] (which brings the batch's own op) and
/// [`persist_checkpoint`] (which opens one just for this).
pub(crate) async fn commit_checkpoint(
    current_job: &mut CurrentJob,
    mut op: es_entity::DbOp<'static>,
    state: &OutboxEventJobState,
    mirror: Option<&dyn CheckpointMirror>,
) -> Result<(), ObixFault> {
    current_job
        .update_execution_state_in_op(&mut op, state)
        .await?;
    if let Some(mirror) = mirror {
        mirror.mirror(&mut op, state.sequence).await?;
    }
    Ok(op.commit().await?)
}

/// Persist the checkpoint on its own — used for skip-only stretches where no
/// work op ever materialized, bounded by the configured checkpoint interval.
pub(crate) async fn persist_checkpoint(
    current_job: &mut CurrentJob,
    state: &OutboxEventJobState,
    mirror: Option<&dyn CheckpointMirror>,
) -> Result<(), ObixFault> {
    let span = persist_checkpoint_span(
        current_job.id(),
        current_job.job_type(),
        u64::from(state.sequence),
    );
    async move {
        let res = async {
            let op =
                es_entity::DbOp::init_with_clock(current_job.pool(), current_job.clock()).await?;
            commit_checkpoint(current_job, op, state, mirror).await
        }
        .await;
        if let Err(ref error) = res {
            tracing::Span::current().record("otel.status_code", "ERROR");
            tracing::error!(error = %error);
        }
        res
    }
    .instrument(span)
    .await
}

/// Per-event decision point handed to
/// [`JoinableSubscriber::handle`](super::JoinableSubscriber::handle): the
/// same on the tip and on every catch-up, with the two verbs that are safe
/// on both.
///
/// There is no `consume` and no `pause_until`. A join landing drains the
/// catch-up with its landing op already open, so a verb that opens a second
/// op is unrepresentable rather than rejected at runtime; a catch-up never
/// passivates, so a verb that parks it contradicts the mode.
///
/// ```compile_fail
/// use obix::{Handled, JoinableEventCtx};
///
/// async fn consume_it<'inv>(ctx: JoinableEventCtx<'inv, ()>) -> Handled<'inv> {
///     // error[E0599]: no method named `consume` found for struct `JoinableEventCtx`
///     let _op = ctx.consume().await.unwrap();
///     unreachable!()
/// }
/// ```
///
/// ```compile_fail
/// use obix::{Handled, JoinableEventCtx};
///
/// fn pause_it<'inv>(ctx: JoinableEventCtx<'inv, ()>) -> Handled<'inv> {
///     // error[E0599]: no method named `pause_until` found for struct `JoinableEventCtx`
///     ctx.pause_until(chrono::Utc::now())
/// }
/// ```
///
/// The control for the two tests above — same signature, with a verb the ctx
/// does have. If this stops compiling, those `compile_fail` tests have
/// started passing for the wrong reason:
///
/// ```
/// use obix::{Handled, JoinableEventCtx};
///
/// fn resolve_it<'inv>(ctx: JoinableEventCtx<'inv, ()>) -> Handled<'inv> {
///     ctx.skip()
/// }
/// ```
#[must_use = "resolve the JoinableEventCtx via skip / collect_with"]
pub struct JoinableEventCtx<'inv, B = ()> {
    pub(crate) batch: &'inv mut B,
    pub(crate) tracker: &'inv mut BatchTracker,
}

impl<'inv, B> JoinableEventCtx<'inv, B> {
    /// Identical to [`EventCtx::skip`].
    pub fn skip(self) -> Handled<'inv> {
        Handled {
            outcome: Outcome::Skip,
            _invocation: PhantomData,
        }
    }

    /// Identical to [`EventCtx::collect_with`].
    pub fn collect_with(self, f: impl FnOnce(&mut B)) -> Handled<'inv> {
        f(self.batch);
        self.tracker.collect();
        Handled {
            outcome: Outcome::Collect,
            _invocation: PhantomData,
        }
    }
}

impl<'inv, T> JoinableEventCtx<'inv, Vec<T>> {
    /// [`collect_with`](Self::collect_with) sugar for `Vec` accumulators.
    pub fn collect(self, item: T) -> Handled<'inv> {
        self.collect_with(|batch| batch.push(item))
    }
}

impl<'inv, K, V, S> JoinableEventCtx<'inv, std::collections::HashMap<K, V, S>>
where
    K: std::hash::Hash + Eq,
    S: std::hash::BuildHasher,
{
    /// [`collect_with`](Self::collect_with) sugar for `HashMap` accumulators.
    pub fn collect(self, key: K, value: V) -> Handled<'inv> {
        self.collect_with(|batch| {
            batch.insert(key, value);
        })
    }
}

// === Keyed subscribers ===
//
// [`KeyedEventCtx`] below is the keyed counterpart of [`EventCtx`] — a facade
// over the exact same internals (`CtxParts`, `Outcome`, `flush_batch`) rather
// than a fork of them. It adds two capabilities past the shared verb set:
//
//   - the pause verb ([`KeyedEventCtx::pause_until`]), which mints
//     `Outcome::Pause`;
//   - staged processing ([`StagedOp`] / [`Suspended`]), which lets one
//     event be processed across N committed transactions with external I/O
//     between them, and whose paused exit mints `Outcome::CommitAndPause`.
//
// Both live on a distinct type because the split is CONTRACTUAL, not just a
// convenient type-gate. A singleton subscriber is always present; a verb
// that pauses consumption would contradict it. So the type-gating is a consequence of the semantics
// rather than the reason for it — the singleton runner never constructs a
// ctx that can reach these, and its `Outcome::Pause`/`CommitAndPause` arm is
// an `unreachable!` by construction.

/// Per-event decision point handed to
/// [`KeyedSubscriber::handle`](super::KeyedSubscriber::handle) — the keyed
/// counterpart of [`EventCtx`], sharing its verb semantics;
/// [`pause_until`](Self::pause_until) and [`consume`](Self::consume)'s staged
/// chain are the keyed-only additions.
#[must_use = "resolve the KeyedEventCtx via skip / collect / consume / pause_until"]
pub struct KeyedEventCtx<'inv, B = ()> {
    pub(crate) parts: CtxParts<'inv, Keyed<'inv>>,
    pub(crate) batch: &'inv mut B,
    pub(crate) flusher: &'inv dyn ItemFlush<B, FlushOutcome>,
    /// Sequence of the event being processed. Distinct from
    /// `parts.state.sequence`, which is the last *fully handled* sequence —
    /// i.e. strictly before this one.
    pub(crate) event_seq: EventSequence,
}

impl<'inv, B> KeyedEventCtx<'inv, B> {
    /// Identical to [`EventCtx::skip`].
    pub fn skip(self) -> Handled<'inv> {
        Handled {
            outcome: Outcome::Skip,
            _invocation: PhantomData,
        }
    }

    /// Identical to [`EventCtx::collect_with`].
    pub fn collect_with(self, f: impl FnOnce(&mut B)) -> Handled<'inv> {
        f(self.batch);
        self.parts.tracker.collect();
        Handled {
            outcome: Outcome::Collect,
            _invocation: PhantomData,
        }
    }

    /// Take this event's work, in one stage or many.
    ///
    /// Same entry fence as [`EventCtx::consume`]: the pending batch (its
    /// collected items and its checkpoint, at the last fully-handled
    /// sequence — strictly before this event) lands first, then a fresh op
    /// is opened. The difference is the exits: a [`StagedOp`] can be
    /// [`commit`](StagedOp::commit)ted (cursor advances, exactly the
    /// isolated-commit semantics), or it can [`suspend`](StagedOp::suspend)
    /// — land this stage and hand back a [`Suspended`] with **no transaction
    /// open**, so the subscriber can do external I/O before
    /// [`resume`](Suspended::resume) opens the next stage's op.
    ///
    /// The single-transaction case is the one-stage degenerate case: consume,
    /// work, [`commit`](StagedOp::commit).
    ///
    /// Interim stages are fenced before the cursor and replayed on crash:
    /// nothing a `suspend` landed is lost, but the event itself is re-read
    /// and re-handled from its first stage until a `commit` advances past
    /// it, so what an interim stage lands must tolerate landing again.
    pub async fn consume(self) -> Result<StagedOp<'inv>, HandlerError>
    where
        B: Default,
    {
        let KeyedEventCtx {
            mut parts,
            batch,
            flusher,
            event_seq,
        } = self;
        if let Landed::Finished(op) =
            flush_batch(&mut parts, batch, flusher, "consume_entry").await?
        {
            *parts.op_slot = Some(op);
            return Err(Box::new(FinishedAtFence));
        }
        let op = open_landing_op(parts.current_job, parts.landing).await?;
        Ok(StagedOp {
            op,
            parts,
            event_seq,
        })
    }

    /// My cursor stays *before* this event until `at` — entry and exit in
    /// one, nothing to record.
    ///
    /// The runner lands any pending batch first (the same fence as
    /// [`consume`](Self::consume)'s entry — checkpoint at
    /// the last fully-handled sequence, which is pre-this-event), persists
    /// the checkpoint if dirty, then ends the run rescheduled at `at`. Does
    /// **not** advance the checkpoint past this event: the next run re-reads
    /// and re-evaluates it, so a paused event is retried, not skipped.
    ///
    /// The resume time is domain knowledge (e.g. a retry schedule owned by
    /// the delivery entity) — the one fact obix cannot derive on its own.
    /// Everything else about parking and waking (passivation, generations,
    /// wake) is derivable and stays internal.
    ///
    /// A pause is cut short by traffic, not by time alone: a wake-key match
    /// for an event *behind* the paused one re-delivers the paused event
    /// early, so a subscriber that still cannot proceed pauses again. A wake
    /// with nothing persisted beyond the paused event — the match for that
    /// very event landing after the pause did — is answered by the runner
    /// pausing again, without the subscriber being invoked.
    pub fn pause_until(self, at: chrono::DateTime<chrono::Utc>) -> Handled<'inv> {
        let KeyedEventCtx {
            parts, event_seq, ..
        } = self;
        parts.state.paused = Some(PausedState {
            sequence: event_seq,
            until: at,
        });
        Handled {
            outcome: Outcome::Pause(at),
            _invocation: PhantomData,
        }
    }
}

impl<'inv, T> KeyedEventCtx<'inv, Vec<T>> {
    /// [`collect_with`](Self::collect_with) sugar for `Vec` accumulators.
    pub fn collect(self, item: T) -> Handled<'inv> {
        self.collect_with(|batch| batch.push(item))
    }
}

impl<'inv, K, V, S> KeyedEventCtx<'inv, std::collections::HashMap<K, V, S>>
where
    K: std::hash::Hash + Eq,
    S: std::hash::BuildHasher,
{
    /// [`collect_with`](Self::collect_with) sugar for `HashMap` accumulators.
    pub fn collect(self, key: K, value: V) -> Handled<'inv> {
        self.collect_with(|batch| {
            batch.insert(key, value);
        })
    }
}

/// One stage of a keyed subscriber's processing of one event: an open op,
/// whose work lands whichever exit is taken.
///
/// Implements [`AtomicOperation`](es_entity::AtomicOperation) — use it like
/// any atomic operation, then take exactly one exit:
///
/// | exit | meaning | cursor |
/// |------|---------|--------|
/// | [`commit`](Self::commit) | processing of this event is done | advances past the event |
/// | [`suspend`](Self::suspend) | this stage is done, the chain continues | unmoved |
/// | [`pause_until`](Self::pause_until) | this stage is done, processing pauses until `at` | unmoved |
///
/// The verbs are about the *event*, not the transaction: every exit lands
/// this stage's writes, and what differs is what happens to the cursor.
/// `commit` means what [`IsolatedOp::commit`] means — work and checkpoint
/// land together — so a keyed subscriber that never stages reads exactly
/// like a singleton one: consume, work, commit. `suspend` and `pause_until`
/// land the work and leave the checkpoint where it was.
///
/// As with [`IsolatedOp`], there is no mutable access to the raw
/// [`es_entity::DbOp`] — the op can only land through one of the exits, so
/// no stage can commit without the runner knowing what it meant.
///
/// Sealed to its invocation by the same brand [`Handled`] carries, so a
/// staged op cannot be stashed and resumed from a later event:
///
/// ```compile_fail
/// use obix::StagedOp;
///
/// struct Evil {
///     stash: std::sync::Mutex<Option<StagedOp<'static>>>,
/// }
///
/// async fn stash_it(op: StagedOp<'_>, evil: &Evil) {
///     // error[E0521]: borrowed data escapes outside of function
///     *evil.stash.lock().unwrap() = Some(op);
/// }
/// ```
#[must_use = "exit with .commit() / .suspend() / .pause_until()"]
pub struct StagedOp<'inv> {
    op: es_entity::DbOp<'static>,
    parts: CtxParts<'inv, Keyed<'inv>>,
    event_seq: EventSequence,
}

impl<'inv> StagedOp<'inv> {
    /// This stage is done, the event is not: the returned [`Suspended`]
    /// holds **no open transaction**, so the subscriber can await external
    /// I/O before [`resume`](Suspended::resume) opens the next stage's op.
    ///
    /// The cursor does not move — this event is still being processed, and a
    /// crash here replays it (with everything this stage committed already
    /// durable).
    pub async fn suspend(self) -> Result<Suspended<'inv>, HandlerError> {
        let StagedOp {
            op,
            parts,
            event_seq,
        } = self;
        op.commit().await?;
        Ok(Suspended { parts, event_seq })
    }

    /// This stage is done and processing pauses, with the cursor still
    /// parked *before* this event, until `at`.
    ///
    /// The op's work lands, but the checkpoint the runner folds in is still
    /// pre-this-event: the next run re-reads the event and re-evaluates. The
    /// resume time is domain knowledge (a retry schedule owned by the
    /// consumer's entities) — the one fact obix cannot derive.
    pub fn pause_until(self, at: chrono::DateTime<chrono::Utc>) -> Handled<'inv> {
        let StagedOp {
            op,
            parts,
            event_seq,
        } = self;
        parts.state.paused = Some(PausedState {
            sequence: event_seq,
            until: at,
        });
        *parts.op_slot = Some(op);
        Handled {
            outcome: Outcome::CommitAndPause(at),
            _invocation: PhantomData,
        }
    }

    /// Processing of this event is done: the runner folds the checkpoint at
    /// this event's sequence into the same transaction, so work and cursor
    /// advance together — what [`IsolatedOp::commit`] does for a singleton.
    pub fn commit(self) -> Handled<'inv> {
        let StagedOp { op, parts, .. } = self;
        *parts.op_slot = Some(op);
        Handled {
            outcome: Outcome::Commit,
            _invocation: PhantomData,
        }
    }
}

impl std::ops::Deref for StagedOp<'_> {
    type Target = es_entity::DbOp<'static>;

    fn deref(&self) -> &Self::Target {
        &self.op
    }
}

es_entity::delegate_atomic_operation!(StagedOp<'_>, { s => s.op });

/// The gap between two stages of processing one event: **no transaction is
/// open**, which is exactly the point — this is where a subscriber awaits
/// external I/O.
///
/// [`resume`](Self::resume) opens the next stage's op (it comes from the
/// job's pool and clock, and is traced like any other, which is why this is
/// ctx-mediated rather than a side-op the consumer opens itself);
/// [`pause_until`](Self::pause_until) pauses instead.
///
/// Sealed to its invocation, exactly as [`StagedOp`] is:
///
/// ```compile_fail
/// use obix::Suspended;
///
/// struct Evil {
///     stash: std::sync::Mutex<Option<Suspended<'static>>>,
/// }
///
/// async fn stash_it(staged: Suspended<'_>, evil: &Evil) {
///     // error[E0521]: borrowed data escapes outside of function
///     *evil.stash.lock().unwrap() = Some(staged);
/// }
/// ```
#[must_use = "continue with .resume() or pause with .pause_until()"]
pub struct Suspended<'inv> {
    parts: CtxParts<'inv, Keyed<'inv>>,
    event_seq: EventSequence,
}

impl<'inv> Suspended<'inv> {
    /// Processing of the event resumes: the next stage's op is opened.
    pub async fn resume(self) -> Result<StagedOp<'inv>, HandlerError> {
        let Suspended { parts, event_seq } = self;
        let op =
            es_entity::DbOp::init_with_clock(parts.current_job.pool(), parts.current_job.clock())
                .await?;
        Ok(StagedOp {
            op,
            parts,
            event_seq,
        })
    }

    /// Pause with nothing further to record: the cursor stays *before* this
    /// event until `at`, exactly as [`KeyedEventCtx::pause_until`] does.
    pub fn pause_until(self, at: chrono::DateTime<chrono::Utc>) -> Handled<'inv> {
        let Suspended { parts, event_seq } = self;
        parts.state.paused = Some(PausedState {
            sequence: event_seq,
            until: at,
        });
        Handled {
            outcome: Outcome::Pause(at),
            _invocation: PhantomData,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;

    #[tokio::test(start_paused = true)]
    async fn batch_window_is_fixed_by_first_collect() {
        use std::time::Duration;
        let mut tracker = BatchTracker::new(
            StreamPosition::Insert(EventSequence::BEGIN),
            Duration::from_secs(2),
            MAX_BATCH,
        );
        assert_eq!(tracker.deadline(), None);
        tracker.collect();
        let deadline = tracker.deadline().unwrap();
        for _ in 0..3 {
            tokio::time::advance(Duration::from_millis(500)).await;
            tracker.collect();
            assert_eq!(tracker.deadline(), Some(deadline));
            assert!(tracker.wait_for_window().now_or_never().is_none());
        }
        tokio::time::advance(Duration::from_millis(500)).await;
        tracker.wait_for_window().await;
        assert_eq!(tokio::time::Instant::now(), deadline);
        assert_eq!(tracker.collected, 4);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_window_wait_keeps_items_and_checkpoint_unacknowledged() {
        use std::time::Duration;
        let persisted = StreamPosition::Insert(EventSequence::from(7u64));
        let mut tracker = BatchTracker::new(persisted, Duration::from_secs(2), MAX_BATCH);
        tracker.collect();
        let deadline = tracker.deadline();
        // Poll and drop the wait, as when a runner future is cancelled. No
        // detached work, no checkpoint advancement, no accumulator drain.
        assert!(tracker.wait_for_window().now_or_never().is_none());
        assert_eq!(tracker.persisted, persisted);
        assert_eq!(tracker.collected, 1);
        assert_eq!(tracker.deadline(), deadline);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(tracker.wait_for_window().now_or_never().is_none());
        tracker.wait_for_window().await;
        assert_eq!(Some(tokio::time::Instant::now()), deadline);
    }

    /// A ceiling the partial-batch cases never reach, so the window's own
    /// waiting behaviour stays under test.
    const MAX_BATCH: usize = 1_000;

    #[tokio::test(start_paused = true)]
    async fn a_full_batch_lands_without_waiting_out_the_window() {
        use std::time::Duration;
        let mut tracker = BatchTracker::new(
            StreamPosition::Insert(EventSequence::BEGIN),
            Duration::from_secs(2),
            2,
        );
        tracker.collect();
        assert!(!tracker.holds_full_batch());
        // One short of the ceiling still coalesces.
        assert!(tracker.wait_for_window().now_or_never().is_none());
        let armed = tokio::time::Instant::now();
        tracker.collect();
        assert!(tracker.holds_full_batch());
        // At the ceiling the wait is a no-op, and time has not moved.
        tracker.wait_for_window().await;
        assert_eq!(tokio::time::Instant::now(), armed);
    }

    #[tokio::test(start_paused = true)]
    async fn a_batch_that_shrinks_back_below_the_ceiling_waits_again() {
        use std::time::Duration;
        let mut tracker = BatchTracker::new(
            StreamPosition::Insert(EventSequence::BEGIN),
            Duration::from_secs(2),
            2,
        );
        tracker.collect();
        tracker.collect();
        assert!(tracker.holds_full_batch());
        // A landing drains the accumulator and clears the deadline.
        tracker.collected = 0;
        tracker.deadline = None;
        tracker.collect();
        assert!(!tracker.holds_full_batch());
        assert!(tracker.wait_for_window().now_or_never().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_closed_window_lands_without_waiting_and_the_next_batch_rearms() {
        use std::time::Duration;
        let mut tracker = BatchTracker::new(
            StreamPosition::Insert(EventSequence::BEGIN),
            Duration::from_secs(2),
            MAX_BATCH,
        );
        tracker.collect();
        assert!(tracker.wait_for_window().now_or_never().is_none());
        let closed_at = tokio::time::Instant::now();
        tracker.close_window();
        assert_eq!(tracker.deadline(), None);
        tracker.wait_for_window().await;
        assert_eq!(tokio::time::Instant::now(), closed_at);
        // The fence's landing drains the accumulator; the next batch gets a
        // fresh window of its own.
        tracker.collected = 0;
        tracker.collect();
        assert_eq!(tracker.deadline(), Some(closed_at + Duration::from_secs(2)));
    }

    #[tokio::test(start_paused = true)]
    async fn zero_window_never_arms_a_timer() {
        let mut tracker = BatchTracker::new(
            StreamPosition::Insert(EventSequence::BEGIN),
            std::time::Duration::ZERO,
            MAX_BATCH,
        );
        let now = tokio::time::Instant::now();
        tracker.collect();
        tracker.collect();
        assert_eq!(tracker.deadline(), None);
        tracker.wait_for_window().await;
        assert_eq!(tokio::time::Instant::now(), now);
    }

    /// Execution-state rows written before pausing existed have no `paused`
    /// field. They must still decode — a keyed subscriber upgrading into
    /// this version resumes from its checkpoint rather than restarting.
    #[test]
    fn pre_pause_execution_state_still_decodes() {
        let state: OutboxEventJobState =
            serde_json::from_str(r#"{"sequence":42}"#).expect("legacy state must decode");
        assert_eq!(u64::from(state.sequence), 42);
        assert!(state.paused.is_none());
    }

    /// And a state with no pause serializes back to exactly what a singleton
    /// subscriber has always written — the new field adds no bytes.
    #[test]
    fn state_without_a_pause_serializes_unchanged() {
        let state = OutboxEventJobState {
            sequence: EventSequence::from(7u64),
            commit_sequence: None,
            paused: None,
        };
        assert_eq!(
            serde_json::to_string(&state).expect("serializes"),
            r#"{"sequence":7}"#
        );
    }

    #[test]
    fn batch_and_checkpoint_spans_detach_with_follows_from_link_to_worker() {
        use opentelemetry::trace::{SpanId, Status, TracerProvider as _};
        use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
        use tracing_subscriber::layer::SubscriberExt as _;

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("obix-ctx-test")));
        let job_id = job::JobId::new();
        let job_type = job::JobType::new("outbox_test_subscriber");
        let expected_job_id = job_id.to_string();

        tracing::subscriber::with_default(subscriber, || {
            let worker_span = tracing::info_span!("job.execute_job");
            worker_span.in_scope(|| {
                let flush = flush_batch_span(&job_id, &job_type, "backlog_drained", 3, 42);
                flush.in_scope(|| {
                    tracing::Span::current().record("otel.status_code", "ERROR");
                });
                let checkpoint = persist_checkpoint_span(&job_id, &job_type, 42);
                checkpoint.in_scope(|| {});
            });

            // Both spans must export immediately while the resident job.execute_job
            // span is still open, with no missing parent reference.
            provider
                .force_flush()
                .expect("flush batch/checkpoint spans while worker alive");
            let while_worker_alive = exporter.get_finished_spans().expect("finished spans");
            assert!(
                !while_worker_alive
                    .iter()
                    .any(|span| span.name == "job.execute_job"),
                "worker span should still be open"
            );

            drop(worker_span);
            provider.force_flush().expect("flush worker span");
            let all_finished = exporter.get_finished_spans().expect("all finished spans");
            let worker = all_finished
                .iter()
                .find(|span| span.name == "job.execute_job")
                .expect("worker span");

            for span_name in ["outbox.flush_batch", "outbox.persist_checkpoint"] {
                let span = while_worker_alive
                    .iter()
                    .find(|s| s.name == span_name)
                    .unwrap_or_else(|| panic!("missing {span_name} while worker alive"));
                assert_eq!(span.parent_span_id, SpanId::INVALID);
                assert_ne!(span.span_context.trace_id(), worker.span_context.trace_id());
                assert_eq!(
                    span.links.len(),
                    1,
                    "{span_name} should link to worker span"
                );
                let link_ctx = &span.links[0].span_context;
                assert_eq!(link_ctx.trace_id(), worker.span_context.trace_id());
                assert_eq!(link_ctx.span_id(), worker.span_context.span_id());
                let job_id_attr = span
                    .attributes
                    .iter()
                    .find(|kv| kv.key.as_str() == "job_id")
                    .map(|kv| kv.value.as_str());
                assert_eq!(job_id_attr.as_deref(), Some(expected_job_id.as_str()));
                let job_type_attr = span
                    .attributes
                    .iter()
                    .find(|kv| kv.key.as_str() == "job_type")
                    .map(|kv| kv.value.as_str());
                assert_eq!(job_type_attr.as_deref(), Some("outbox_test_subscriber"));
            }

            let flush_span = while_worker_alive
                .iter()
                .find(|s| s.name == "outbox.flush_batch")
                .expect("flush span");
            assert!(matches!(flush_span.status, Status::Error { .. }));
            let checkpoint_span = while_worker_alive
                .iter()
                .find(|s| s.name == "outbox.persist_checkpoint")
                .expect("checkpoint span");
            assert_eq!(checkpoint_span.status, Status::Unset);
        });

        provider.shutdown().expect("shutdown tracer provider");
    }

    #[test]
    fn batch_and_checkpoint_spans_without_active_worker_have_no_links() {
        use opentelemetry::trace::{SpanId, TracerProvider as _};
        use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
        use tracing_subscriber::layer::SubscriberExt as _;

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("obix-ctx-test")));
        let job_id = job::JobId::new();
        let job_type = job::JobType::new("outbox_test_subscriber");

        tracing::subscriber::with_default(subscriber, || {
            let flush = flush_batch_span(&job_id, &job_type, "shutdown", 0, 1);
            flush.in_scope(|| {});
            let checkpoint = persist_checkpoint_span(&job_id, &job_type, 1);
            checkpoint.in_scope(|| {});
        });

        provider.force_flush().expect("flush spans");
        let finished = exporter.get_finished_spans().expect("finished spans");
        for span_name in ["outbox.flush_batch", "outbox.persist_checkpoint"] {
            let span = finished
                .iter()
                .find(|s| s.name == span_name)
                .unwrap_or_else(|| panic!("missing {span_name}"));
            assert_eq!(span.parent_span_id, SpanId::INVALID);
            assert!(span.links.is_empty());
        }
        provider.shutdown().expect("shutdown tracer provider");
    }
}
