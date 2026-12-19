#![allow(dead_code)]

use obix::{
    EphemeralConfig, EphemeralEvent, EphemeralEventType, EphemeralOutbox, EphemeralSelection,
    Inbox, InboxEventStatus, MailboxConfig,
    inbox::{InboxConfig, InboxEventId},
    out::Outbox,
};

#[derive(obix::MailboxTables)]
pub struct TestTables;

pub async fn init_pool() -> anyhow::Result<sqlx::PgPool> {
    let pg_con = std::env::var("PG_CON").unwrap();
    let pool = sqlx::PgPool::connect(&pg_con).await?;
    obix::migrate::run::<TestTables>(&pool).await?;
    Ok(pool)
}

/// [`init_pool`] with an explicit connection cap, for tests that hold many
/// transactions open at once.
pub async fn init_pool_sized(max_connections: u32) -> anyhow::Result<sqlx::PgPool> {
    let pg_con = std::env::var("PG_CON").unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(max_connections)
        .connect(&pg_con)
        .await?;
    obix::migrate::run::<TestTables>(&pool).await?;
    Ok(pool)
}

pub async fn wipeout_inbox_tables(pool: &sqlx::PgPool) -> anyhow::Result<()> {
    sqlx::query!("TRUNCATE inbox_events").execute(pool).await?;

    // Delete the per-job rows before the jobs they select from — the
    // subqueries below read `jobs`, so it must outlive them.
    sqlx::query!(
        r#"
        DELETE FROM job_events 
        WHERE id IN (SELECT id FROM jobs WHERE job_type = 'test-inbox')
        "#
    )
    .execute(pool)
    .await?;

    sqlx::query!(
        r#"
        DELETE FROM job_executions 
        WHERE id IN (SELECT id FROM jobs WHERE job_type = 'test-inbox')
        "#
    )
    .execute(pool)
    .await?;

    sqlx::query!("DELETE FROM jobs WHERE job_type = 'test-inbox'")
        .execute(pool)
        .await?;

    Ok(())
}

pub async fn wipeout_outbox_tables(pool: &sqlx::PgPool) -> anyhow::Result<()> {
    sqlx::query!("TRUNCATE persistent_outbox_events RESTART IDENTITY")
        .execute(pool)
        .await?;
    wipeout_ephemeral_table(pool).await?;
    wipeout_commit_log(pool).await?;
    Ok(())
}

pub async fn wipeout_ephemeral_table(pool: &sqlx::PgPool) -> anyhow::Result<()> {
    sqlx::query!("TRUNCATE ephemeral_outbox_events")
        .execute(pool)
        .await?;
    Ok(())
}

/// Reset the commit-ordered lane's checkpoints; they must go alongside the
/// events table, or a fold seeded from one skips a truncated stream's reissues.
pub async fn wipeout_commit_log(pool: &sqlx::PgPool) -> anyhow::Result<()> {
    sqlx::query!("TRUNCATE persistent_outbox_commit_checkpoints")
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn init_inbox<H>(
    pool: &sqlx::PgPool,
    jobs: &mut job::Jobs,
    handler: H,
) -> anyhow::Result<Inbox<TestTables>>
where
    H: obix::inbox::InboxHandler,
{
    wipeout_inbox_tables(pool).await?;
    let inbox = Inbox::<TestTables>::new(
        pool,
        jobs,
        InboxConfig::new(job::JobType::new("test-inbox")),
        handler,
    );
    Ok(inbox)
}

pub async fn init_inbox_with_clock<H>(
    pool: &sqlx::PgPool,
    jobs: &mut job::Jobs,
    handler: H,
    clock: es_entity::clock::ClockHandle,
) -> anyhow::Result<Inbox<TestTables>>
where
    H: obix::inbox::InboxHandler,
{
    wipeout_inbox_tables(pool).await?;
    let inbox_config = InboxConfig::new(job::JobType::new("test-inbox")).with_clock(clock);
    let inbox = Inbox::<TestTables>::new(pool, jobs, inbox_config, handler);
    Ok(inbox)
}

pub async fn wipeout_subscriptions(
    pool: &sqlx::PgPool,
    subscriber_type: &str,
) -> anyhow::Result<()> {
    sqlx::query("DELETE FROM subscriptions WHERE subscriber_type = $1")
        .bind(subscriber_type)
        .execute(pool)
        .await?;
    sqlx::query("DELETE FROM retired_subscriptions WHERE subscriber_type = $1")
        .bind(subscriber_type)
        .execute(pool)
        .await?;
    Ok(())
}

/// The waker's job type: one per outbox rather than one per subscriber type.
pub const KEYED_WAKER_JOB_TYPE: &str = "persistent_outbox_events.keyed-waker";

/// [`wipeout_outbox_job_tables`] for the per-key job type and the shared waker,
/// whose durable checkpoint must not outlive a truncated stream.
pub async fn wipeout_keyed_subscriber_job_tables(
    pool: &sqlx::PgPool,
    job_type: &str,
) -> anyhow::Result<()> {
    wipeout_outbox_job_tables(pool, job_type).await?;
    wipeout_outbox_job_tables(pool, KEYED_WAKER_JOB_TYPE).await?;
    Ok(())
}

pub async fn wipeout_outbox_job_tables(pool: &sqlx::PgPool, job_type: &str) -> anyhow::Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM job_events WHERE id IN (SELECT id FROM jobs WHERE job_type = '{job_type}')"
    )))
    .execute(pool)
    .await?;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM job_executions WHERE id IN (SELECT id FROM jobs WHERE job_type = '{job_type}')"
    )))
    .execute(pool)
    .await?;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM jobs WHERE job_type = '{job_type}'"
    )))
    .execute(pool)
    .await?;

    Ok(())
}

pub async fn init_outbox<P>(
    pool: &sqlx::PgPool,
    config: MailboxConfig,
) -> anyhow::Result<Outbox<P, TestTables>>
where
    P: serde::Serialize + serde::de::DeserializeOwned + Send + Sync + Unpin + 'static,
{
    wipeout_outbox_tables(pool).await?;
    let outbox = Outbox::<P, TestTables>::init(pool, config).await?;
    Ok(outbox)
}

pub async fn init_ephemeral(
    pool: &sqlx::PgPool,
    config: EphemeralConfig,
) -> anyhow::Result<EphemeralOutbox<TestTables>> {
    wipeout_ephemeral_table(pool).await?;
    let outbox = EphemeralOutbox::<TestTables>::init(pool, config).await?;
    Ok(outbox)
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
pub struct Status(pub u64);
impl EphemeralEvent for Status {
    const EVENT_TYPE: EphemeralEventType = EphemeralEventType::new("test.status");
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
pub struct Tick(pub u64);
impl EphemeralEvent for Tick {
    const EVENT_TYPE: EphemeralEventType = EphemeralEventType::new("test.tick");
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
pub struct Other(pub u64);
impl EphemeralEvent for Other {
    const EVENT_TYPE: EphemeralEventType = EphemeralEventType::new("test.other");
}

#[derive(EphemeralSelection, PartialEq, Debug)]
pub enum StatusOrTick {
    Status(Status),
    Tick(Tick),
}

pub async fn wait_for_inbox_status(
    inbox: &Inbox<TestTables>,
    event_id: InboxEventId,
    expected_status: InboxEventStatus,
    timeout: std::time::Duration,
) -> anyhow::Result<()> {
    let start = std::time::Instant::now();
    let poll_interval = std::time::Duration::from_millis(50);

    loop {
        let event = inbox.find_event_by_id(event_id).await?;
        if event.status == expected_status {
            return Ok(());
        }

        if start.elapsed() >= timeout {
            anyhow::bail!(
                "Timeout waiting for event {:?} to reach status {:?}, current status: {:?}",
                event_id,
                expected_status,
                event.status
            );
        }

        tokio::time::sleep(poll_interval).await;
    }
}
