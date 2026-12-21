//! The write-time payload gate: an integer outside the 64-bit range is refused
//! before any row is written, on both outbox paths, and the refusal leaves the
//! outbox healthy.

mod helpers;

use std::time::Duration;

use futures::stream::StreamExt;
use obix::{
    CommitLane, CommitSequence, EphemeralConfig, EphemeralEvent, EphemeralEventType, EventSequence,
    MailboxConfig,
};
use serde::{Deserialize, Serialize};
use serial_test::file_serial;

use helpers::{init_ephemeral, init_outbox, init_pool};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Wide {
    Amount { value: u128 },
    Marker { n: u64 },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct WideStatus(u128);

impl EphemeralEvent for WideStatus {
    const EVENT_TYPE: EphemeralEventType = EphemeralEventType::new("test.wide_status");
}

const TOO_BIG: u128 = u64::MAX as u128 + 1;

async fn persistent_rows(pool: &sqlx::PgPool) -> anyhow::Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT count(*) FROM persistent_outbox_events")
            .fetch_one(pool)
            .await?,
    )
}

async fn ephemeral_payload(pool: &sqlx::PgPool) -> anyhow::Result<Option<serde_json::Value>> {
    Ok(sqlx::query_scalar(
        "SELECT payload FROM ephemeral_outbox_events WHERE event_type = 'test.wide_status'",
    )
    .fetch_optional(pool)
    .await?)
}

fn assert_static_message(shown: &str) {
    assert!(shown.contains("64-bit range"), "{shown}");
    assert!(!shown.contains("340282366920938463"), "{shown}");
    assert!(!shown.contains("18446744073709551616"), "{shown}");
}

#[tokio::test]
#[file_serial]
async fn persistent_rejects_out_of_range_in_a_plain_transaction() -> anyhow::Result<()> {
    let pool = init_pool().await?;
    let outbox = init_outbox::<Wide>(&pool, MailboxConfig::builder().build()).await?;

    for value in [u128::MAX, TOO_BIG] {
        let mut op = pool.begin().await?;
        let err = outbox
            .publish_persisted_in_op(&mut op, Wide::Amount { value })
            .await
            .expect_err("out-of-range payload must be refused");
        assert!(matches!(err, sqlx::Error::Encode(_)), "{err:?}");
        assert_static_message(&format!("{err} {err:?}"));
        op.rollback().await?;
    }
    assert_eq!(persistent_rows(&pool).await?, 0);
    Ok(())
}

#[tokio::test]
#[file_serial]
async fn persistent_rejects_out_of_range_at_db_op_commit() -> anyhow::Result<()> {
    let pool = init_pool().await?;
    let outbox = init_outbox::<Wide>(&pool, MailboxConfig::builder().build()).await?;

    let mut op = outbox.begin_op().await?;
    outbox
        .publish_persisted_in_op(&mut op, Wide::Amount { value: u128::MAX })
        .await?;
    let err = op
        .commit()
        .await
        .expect_err("commit must surface the refusal");
    assert_static_message(&format!("{err} {err:?}"));
    assert_eq!(persistent_rows(&pool).await?, 0);
    Ok(())
}

#[tokio::test]
#[file_serial]
async fn persistent_batch_with_one_invalid_payload_persists_nothing() -> anyhow::Result<()> {
    let pool = init_pool().await?;
    let outbox = init_outbox::<Wide>(&pool, MailboxConfig::builder().build()).await?;

    let mut op = pool.begin().await?;
    let err = outbox
        .publish_all_persisted(
            &mut op,
            [
                Wide::Marker { n: 1 },
                Wide::Amount { value: TOO_BIG },
                Wide::Marker { n: 2 },
            ],
        )
        .await
        .expect_err("the whole batch is refused");
    assert!(matches!(err, sqlx::Error::Encode(_)), "{err:?}");
    op.commit().await?;
    assert_eq!(persistent_rows(&pool).await?, 0);
    Ok(())
}

#[tokio::test]
#[file_serial]
async fn persistent_delivers_on_both_lanes_after_a_rejected_publish() -> anyhow::Result<()> {
    let pool = init_pool().await?;
    let outbox = init_outbox::<Wide>(
        &pool,
        MailboxConfig::builder()
            .commit_lane(CommitLane::Enabled)
            .build(),
    )
    .await?;

    let mut rejected = outbox.begin_op().await?;
    outbox
        .publish_persisted_in_op(&mut rejected, Wide::Amount { value: u128::MAX })
        .await?;
    rejected.commit().await.expect_err("refused at commit");

    let mut op = outbox.begin_op().await?;
    outbox
        .publish_persisted_in_op(&mut op, Wide::Marker { n: 7 })
        .await?;
    op.commit().await?;

    let mut insert = outbox.listen_persisted(EventSequence::BEGIN);
    let mut commit = outbox.listen_commit_ordered(CommitSequence::BEGIN)?;

    let item = tokio::time::timeout(Duration::from_secs(10), insert.next())
        .await?
        .expect("insert lane open")?;
    assert_eq!(item.payload, Some(Wide::Marker { n: 7 }));
    let item = tokio::time::timeout(Duration::from_secs(10), commit.next())
        .await?
        .expect("commit lane open")?;
    assert_eq!(item.payload, Some(Wide::Marker { n: 7 }));
    Ok(())
}

/// A plain struct: serde decodes its `u128` field without buffering.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Plain {
    value: u128,
}

#[tokio::test]
#[file_serial]
async fn persistent_round_trips_the_largest_in_range_u128_on_both_lanes() -> anyhow::Result<()> {
    round_trip(Plain {
        value: u64::MAX as u128,
    })
    .await
}

/// The boundary value of a 64-bit field inside an internally tagged enum.
/// (A `u128` *field* of a tagged enum cannot be decoded at any value: serde
/// buffers tagged enums through a type with no 128-bit variant. That is a
/// property of the payload type's `Deserialize`, independent of this gate.)
#[tokio::test]
#[file_serial]
async fn persistent_round_trips_a_tagged_enum_at_the_u64_boundary_on_both_lanes()
-> anyhow::Result<()> {
    round_trip(Wide::Marker { n: u64::MAX }).await
}

async fn round_trip<P>(event: P) -> anyhow::Result<()>
where
    P: Serialize
        + serde::de::DeserializeOwned
        + Clone
        + PartialEq
        + std::fmt::Debug
        + Send
        + Sync
        + Unpin
        + 'static,
{
    let pool = init_pool().await?;
    let outbox = init_outbox::<P>(
        &pool,
        MailboxConfig::builder()
            .commit_lane(CommitLane::Enabled)
            .build(),
    )
    .await?;

    let mut op = outbox.begin_op().await?;
    outbox
        .publish_persisted_in_op(&mut op, event.clone())
        .await?;
    op.commit().await?;

    let mut insert = outbox.listen_persisted(EventSequence::BEGIN);
    let mut commit = outbox.listen_commit_ordered(CommitSequence::BEGIN)?;
    let item = tokio::time::timeout(Duration::from_secs(10), insert.next())
        .await?
        .expect("insert lane open")?;
    assert_eq!(item.payload.as_ref(), Some(&event));
    let item = tokio::time::timeout(Duration::from_secs(10), commit.next())
        .await?
        .expect("commit lane open")?;
    assert_eq!(item.payload.as_ref(), Some(&event));
    Ok(())
}

#[tokio::test]
#[file_serial]
async fn ephemeral_rejects_out_of_range_and_keeps_the_stored_row() -> anyhow::Result<()> {
    let pool = init_pool().await?;
    let outbox = init_ephemeral(&pool, EphemeralConfig::builder().build()).await?;
    let mut listener = outbox.listen::<WideStatus>();

    outbox.publish(WideStatus(5)).await?;
    let first = tokio::time::timeout(Duration::from_secs(5), listener.next())
        .await?
        .expect("listener open");
    assert_eq!(first.payload, WideStatus(5));

    let err = outbox
        .publish(WideStatus(u128::MAX))
        .await
        .expect_err("out-of-range payload must be refused");
    assert_static_message(&format!("{err} {err:?}"));
    assert_eq!(ephemeral_payload(&pool).await?, Some(serde_json::json!(5)));

    let mut tx = pool.begin().await?;
    let err = outbox
        .publish_in_op(&mut tx, WideStatus(TOO_BIG))
        .await
        .expect_err("out-of-range payload must be refused in an op too");
    assert_static_message(&format!("{err} {err:?}"));
    tx.commit().await?;
    assert_eq!(ephemeral_payload(&pool).await?, Some(serde_json::json!(5)));

    outbox.publish(WideStatus(7)).await?;
    let next = tokio::time::timeout(Duration::from_secs(5), listener.next())
        .await?
        .expect("listener open");
    assert_eq!(next.payload, WideStatus(7));
    assert_eq!(ephemeral_payload(&pool).await?, Some(serde_json::json!(7)));
    Ok(())
}
