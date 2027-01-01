#![cfg_attr(feature = "fail-on-warnings", deny(warnings))]
#![cfg_attr(feature = "fail-on-warnings", deny(clippy::all))]
#![forbid(unsafe_code)]

pub mod prelude {
    pub use es_entity;
    pub use serde;
    pub use serde_json;
    pub use sqlx;
}

mod config;
mod error;
mod handle;
pub mod inbox;
pub mod migrate;
pub mod out;
mod payload_json;
mod sequence;
mod tables;

#[cfg(feature = "test-utils")]
pub mod test_utils;

pub use config::{
    CommitLane, DEFAULT_BACKFILL_PAGE_SIZE, DEFAULT_COMMIT_CHECKPOINT_EVERY,
    DEFAULT_COMMIT_CHECKPOINT_INTERVAL, DEFAULT_FORWARD_WINDOW, DEFAULT_GAP_FILL_GRACE,
    DEFAULT_IDLE_RESYNC_INTERVAL, DEFAULT_NOTIFY_DEBOUNCE, DEFAULT_PARTITION_MAINTAINER_INTERVAL,
    DEFAULT_PARTITION_PREMAKE, DEFAULT_PARTITION_WIDTH, DEFAULT_PERSIST_EVENTS_BATCH_SIZE,
    DEFAULT_RESIDENT_RETRY_SETTINGS, EventContextSource, MailboxConfig,
};
pub use error::ObixFault;

pub use inbox::{
    Inbox, InboxAttempt, InboxConfig, InboxEvent, InboxEventId, InboxEventStatus, InboxHandler,
    InboxIdempotencyKey, InboxRejection, InboxResult,
};
pub use obix_macros::{EphemeralSelection, MailboxTables, OutboxEvent};
pub use out::{
    BirthAheadOfFrontier, CatchUp, CatchUpId, CatchUpJoinTimeout, CatchUps, CommitLaneDisabled,
    CommitOrder, CommitOrderSnapshotCursor, CouldNotDecodeStored, DecodeFailure, Delivery,
    EphemeralConfig, EphemeralEvent, EphemeralEventType, EphemeralOutbox, EphemeralOutboxEvent,
    EphemeralOutboxListener, EphemeralSelection, EphemeralSubscriber, EphemeralSubscriberConfig,
    EphemeralSubscription, EventCtx, EventDelivery, FinishedAtFence, FlushError, FlushOp,
    FlushOutcome, Handled, InsertOrder, InsertOrderSnapshotCursor, IsolatedOp, JoinableEventCtx,
    JoinableHandle, JoinableSubscriber, JoinableSubscriberConfig, KeyRetired, KeyedEventCtx,
    KeyedSubscriber, KeyedSubscriberConfig, Lane, LaneMismatch, NoSuchSubscription, Ordering,
    Outbox, OutboxEventJobConfig, ParallelCommitOrderSnapshotCursor, PartitionMaintainerConfig,
    Partitions, PostPersistHook, PrefetchInsertOrderSnapshotCursor, RawPayload,
    ResumeAheadOfCheckpoint, ResumeProbeFailed, Scope, SingletonSubscriber, SnapshotEvent,
    SnapshotId, StagedOp, StreamPosition, SubscribeRejection, Subscription, SubscriptionDef,
    SubscriptionRejection, SubscriptionSnapshot, SubscriptionStreamStatus, Subscriptions,
    Suspended, UndecodableDelivery, UndecodableEventError, WakeKey, WakeKeys,
};
#[doc(hidden)]
pub use payload_json::{PayloadJson, serialize_payload, serialize_raw_payload};
pub use sequence::{CommitGroupId, CommitSequence, EventSequence};
#[doc(hidden)]
pub use tables::CommitCheckpoint;
pub use tables::DefaultMailboxTables;
#[doc(hidden)]
pub use tables::GroupOrderRow;
pub use tables::MailboxTables;
pub use tables::{CatchUpRows, PersistentEventRows, SubscriptionRow};
#[doc(hidden)]
pub use tables::{
    decode_persistent_event, decode_persistent_event_raw, decode_tracing_context_raw,
    record_ephemeral_event_type_undecodable, record_ephemeral_payload_undecodable,
    record_tracing_context_undecodable,
};
