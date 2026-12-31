//! Read-only snapshot cursors over a persistent outbox table.
//!
//! Designed for point-in-time exports and offline pipelines that run inside an
//! caller-owned `REPEATABLE READ READ ONLY` transaction (`&mut PgConnection`)
//! without spawning background tasks, persisting subscriber cursors, or
//! deserializing payloads into a fixed Rust event enum.

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    marker::PhantomData,
};

use chrono::{DateTime, Utc};
use es_entity::{ResultExt as _, errlanes};

use crate::{
    error::ObixFault,
    sequence::{CommitSequence, EventSequence},
    tables::{DefaultMailboxTables, MailboxTables},
};

const PREFETCH_CHANNEL_CAPACITY: usize = 1;

#[derive(Debug, errlanes::Classify)]
#[classify(fatal(Invariant), from)]
#[error("an obix snapshot integer does not fit in the target integer width")]
pub(crate) struct SnapshotIntegerOutOfRange(#[source] std::num::TryFromIntError);

#[derive(Debug, errlanes::Classify)]
#[classify(fatal(Invariant))]
#[error("postgres returned an invalid exported snapshot identifier")]
pub(crate) struct InvalidSnapshotId;

#[derive(Debug, errlanes::Classify)]
#[classify(fatal(Invariant))]
#[error("obix snapshot reader worker terminated before reaching end of stream")]
pub(crate) struct SnapshotReaderIncomplete;

#[derive(Debug, errlanes::Classify)]
#[classify(fatal(Invariant), from)]
#[error("obix snapshot reader task failed")]
pub(crate) struct SnapshotReaderTask(#[source] tokio::task::JoinError);

/// Validated PostgreSQL MVCC snapshot identifier returned by
/// `pg_export_snapshot()`.
///
/// Export once from a caller-owned `REPEATABLE READ READ ONLY` transaction and
/// pass to [`ParallelCommitOrderSnapshotCursor::init`] or
/// [`PrefetchInsertOrderSnapshotCursor::init`] so every worker connection reads
/// the exact same point-in-time snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotId(String);

impl SnapshotId {
    fn try_new(raw: String) -> Result<Self, ObixFault> {
        if raw.is_empty()
            || !raw
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
        {
            return Err(InvalidSnapshotId.into());
        }
        Ok(Self(raw))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Export the current transaction's MVCC snapshot so parallel worker
    /// connections can attach via [`Self::begin_tx`].
    pub async fn export(conn: &mut sqlx::PgConnection) -> Result<Self, ObixFault> {
        let raw = sqlx::query_scalar::<_, String>("SELECT pg_export_snapshot()")
            .fetch_one(&mut *conn)
            .await?;
        Self::try_new(raw)
    }

    /// Open a `REPEATABLE READ READ ONLY` transaction attached to this
    /// exported MVCC snapshot.
    pub async fn begin_tx(
        &self,
        pool: &sqlx::PgPool,
    ) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, ObixFault> {
        let mut tx = pool
            .begin_with("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SET TRANSACTION SNAPSHOT '{}'",
            self.as_str()
        )))
        .execute(&mut *tx)
        .await?;
        Ok(tx)
    }
}

/// One payload-bearing persistent outbox row returned by a read-only snapshot
/// cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotEvent<P> {
    pub position: P,
    pub recorded_at: DateTime<Utc>,
    pub payload_json: String,
    pub event_context_json: Option<String>,
}

type RawCommitDbRow = (i64, i64, DateTime<Utc>, String, Option<String>);
type RawInsertDbRow = (i64, DateTime<Utc>, String, Option<String>);

struct CommitMemberRow {
    sequence: i64,
    recorded_at: DateTime<Utc>,
    payload_json: String,
    event_context_json: Option<String>,
}

struct SequenceWindow {
    last_sequence: i64,
    max_sequence: i64,
    batch_size: i64,
    exhausted: bool,
}

impl SequenceWindow {
    fn new(max_sequence: Option<i64>, batch_size: i64) -> Self {
        let max_sequence = max_sequence.unwrap_or(0);
        Self {
            last_sequence: 0,
            max_sequence,
            batch_size,
            exhausted: max_sequence <= 0,
        }
    }

    fn is_exhausted(&self) -> bool {
        self.exhausted
    }

    fn last_sequence(&self) -> i64 {
        self.last_sequence
    }

    fn batch_size(&self) -> i64 {
        self.batch_size
    }

    fn next_bounds(&mut self) -> Option<(i64, i64)> {
        if self.exhausted || self.last_sequence >= self.max_sequence {
            self.exhausted = true;
            return None;
        }
        let end = self
            .last_sequence
            .saturating_add(self.batch_size)
            .min(self.max_sequence);
        Some((self.last_sequence, end))
    }

    fn advance_bounded(&mut self, window_end: i64) {
        self.last_sequence = window_end;
        if window_end >= self.max_sequence {
            self.exhausted = true;
        }
    }

    fn should_fallback_after_empty(&mut self, window_end: i64) -> bool {
        self.last_sequence = window_end;
        if window_end >= self.max_sequence {
            self.exhausted = true;
            false
        } else {
            true
        }
    }

    fn advance_fallback(
        &mut self,
        last_seq: Option<i64>,
        row_count: usize,
    ) -> Result<(), ObixFault> {
        let Some(last_seq) = last_seq else {
            self.last_sequence = self.max_sequence;
            self.exhausted = true;
            return Ok(());
        };
        self.last_sequence = last_seq;
        if i64::try_from(row_count).classify::<SnapshotIntegerOutOfRange>()? < self.batch_size
            || last_seq >= self.max_sequence
        {
            self.exhausted = true;
        }
        Ok(())
    }
}

async fn fetch_max_sequence(
    conn: &mut sqlx::PgConnection,
    table: &str,
) -> Result<Option<i64>, ObixFault> {
    let sql = format!("SELECT MAX(sequence) FROM {table}");
    let max_sequence = sqlx::query_scalar::<_, Option<i64>>(sqlx::AssertSqlSafe(sql))
        .fetch_one(&mut *conn)
        .await?;
    Ok(max_sequence)
}

async fn ensure_window<'a>(
    window: &'a mut Option<SequenceWindow>,
    conn: &mut sqlx::PgConnection,
    table: &str,
    batch_size: i64,
) -> Result<&'a mut SequenceWindow, ObixFault> {
    match window {
        Some(existing) => Ok(existing),
        None => {
            let max_sequence = fetch_max_sequence(conn, table).await?;
            Ok(window.insert(SequenceWindow::new(max_sequence, batch_size)))
        }
    }
}

/// Read-only cursor streaming payload-bearing rows from
/// `Tables::persistent_outbox_events_table()` in [`CommitOrder`](super::CommitOrder).
///
/// Events sharing a `commit_xid` are emitted contiguously at the position of
/// their first appearance, matching the live commit-ordered lane while reading
/// strictly through the caller's `&mut sqlx::PgConnection`.
pub struct CommitOrderSnapshotCursor<Tables = DefaultMailboxTables> {
    window: Option<SequenceWindow>,
    commit_head: u64,
    seen_groups: HashMap<i64, i64>,
    buffer: VecDeque<SnapshotEvent<CommitSequence>>,
    until_recorded_at: Option<DateTime<Utc>>,
    batch_size: i64,
    _tables: PhantomData<Tables>,
}

impl<Tables: MailboxTables> CommitOrderSnapshotCursor<Tables> {
    pub fn try_new(
        batch_size: usize,
        until_recorded_at: Option<DateTime<Utc>>,
    ) -> Result<Self, ObixFault> {
        let batch_size =
            i64::try_from(batch_size.max(1)).classify::<SnapshotIntegerOutOfRange>()?;
        Ok(Self {
            window: None,
            commit_head: 0,
            seen_groups: HashMap::new(),
            buffer: VecDeque::new(),
            until_recorded_at,
            batch_size,
            _tables: PhantomData,
        })
    }

    /// Return the current maximum `sequence` visible in `conn`'s snapshot.
    pub async fn max_sequence(conn: &mut sqlx::PgConnection) -> Result<Option<i64>, ObixFault> {
        fetch_max_sequence(conn, Tables::persistent_outbox_events_table()).await
    }

    fn is_exhausted(&self) -> bool {
        self.window
            .as_ref()
            .is_some_and(SequenceWindow::is_exhausted)
    }

    /// Peek at the next commit-ordered event, fetching the next page if needed.
    pub async fn peek(
        &mut self,
        conn: &mut sqlx::PgConnection,
    ) -> Result<Option<&SnapshotEvent<CommitSequence>>, ObixFault> {
        while self.buffer.is_empty() && !self.is_exhausted() {
            self.refill(conn).await?;
        }
        Ok(self.buffer.front())
    }

    /// Consume the previously peeked event without issuing a query.
    pub fn pop(&mut self) -> Option<SnapshotEvent<CommitSequence>> {
        self.buffer.pop_front()
    }

    /// Fetch and consume the next commit-ordered event.
    pub async fn next(
        &mut self,
        conn: &mut sqlx::PgConnection,
    ) -> Result<Option<SnapshotEvent<CommitSequence>>, ObixFault> {
        self.peek(conn).await?;
        Ok(self.pop())
    }

    fn collect_page(
        &mut self,
        batch_rows: Vec<RawCommitDbRow>,
    ) -> (Vec<i64>, HashMap<i64, Vec<CommitMemberRow>>) {
        let mut wanted_groups = Vec::new();
        let mut wanted_set = HashSet::new();
        let mut group_members: HashMap<i64, Vec<CommitMemberRow>> = HashMap::new();

        for (sequence, commit_xid, recorded_at, payload_json, event_context_json) in batch_rows {
            if let Some(&group_max) = self.seen_groups.get(&commit_xid) {
                if sequence >= group_max {
                    self.seen_groups.remove(&commit_xid);
                }
                continue;
            }
            if wanted_set.insert(commit_xid) {
                wanted_groups.push(commit_xid);
            }
            group_members
                .entry(commit_xid)
                .or_default()
                .push(CommitMemberRow {
                    sequence,
                    recorded_at,
                    payload_json,
                    event_context_json,
                });
        }

        (wanted_groups, group_members)
    }

    fn emit_groups(
        &mut self,
        batch_end: i64,
        wanted_groups: Vec<i64>,
        mut group_members: HashMap<i64, Vec<CommitMemberRow>>,
    ) {
        for commit_xid in wanted_groups {
            let Some(mut members) = group_members.remove(&commit_xid) else {
                continue;
            };
            members.sort_unstable_by_key(|member| member.sequence);
            if let Some(group_max) = members.last().map(|member| member.sequence)
                && group_max > batch_end
            {
                self.seen_groups.insert(commit_xid, group_max);
            }
            for member in members {
                self.commit_head += 1;
                self.buffer.push_back(SnapshotEvent {
                    position: CommitSequence::from(self.commit_head),
                    recorded_at: member.recorded_at,
                    payload_json: member.payload_json,
                    event_context_json: member.event_context_json,
                });
            }
        }
    }

    async fn fetch_next_batch(
        &mut self,
        conn: &mut sqlx::PgConnection,
    ) -> Result<Vec<RawCommitDbRow>, ObixFault> {
        let table = Tables::persistent_outbox_events_table();
        let window = ensure_window(&mut self.window, conn, table, self.batch_size).await?;
        let Some((window_start, window_end)) = window.next_bounds() else {
            return Ok(Vec::new());
        };

        let bounded_sql = format!(
            r#"SELECT sequence, commit_xid, recorded_at, payload::text, event_context::text
               FROM {table}
               WHERE sequence > $1
                 AND sequence <= $2
                 AND payload IS NOT NULL
                 AND ($3::timestamptz IS NULL OR recorded_at <= $3)
               ORDER BY sequence ASC"#
        );
        let rows = sqlx::query_as::<_, RawCommitDbRow>(sqlx::AssertSqlSafe(bounded_sql))
            .bind(window_start)
            .bind(window_end)
            .bind(self.until_recorded_at)
            .fetch_all(&mut *conn)
            .await?;

        if !rows.is_empty() {
            window.advance_bounded(window_end);
            return Ok(rows);
        }

        if !window.should_fallback_after_empty(window_end) {
            return Ok(Vec::new());
        }

        let unbounded_sql = format!(
            r#"SELECT sequence, commit_xid, recorded_at, payload::text, event_context::text
               FROM {table}
               WHERE sequence > $1
                 AND payload IS NOT NULL
                 AND ($2::timestamptz IS NULL OR recorded_at <= $2)
               ORDER BY sequence ASC
               LIMIT $3"#
        );
        let fallback = sqlx::query_as::<_, RawCommitDbRow>(sqlx::AssertSqlSafe(unbounded_sql))
            .bind(window_end)
            .bind(self.until_recorded_at)
            .bind(window.batch_size())
            .fetch_all(&mut *conn)
            .await?;
        window.advance_fallback(fallback.last().map(|row| row.0), fallback.len())?;
        Ok(fallback)
    }

    async fn refill(&mut self, conn: &mut sqlx::PgConnection) -> Result<(), ObixFault> {
        let batch_rows = self.fetch_next_batch(conn).await?;
        if batch_rows.is_empty() {
            return Ok(());
        }

        let batch_end = self
            .window
            .as_ref()
            .map_or(0, SequenceWindow::last_sequence);
        let (wanted_groups, mut group_members) = self.collect_page(batch_rows);

        if !self.is_exhausted() && !wanted_groups.is_empty() {
            let table = Tables::persistent_outbox_events_table();
            let straggler_sql = format!(
                r#"SELECT sequence, commit_xid, recorded_at, payload::text, event_context::text
                   FROM {table}
                   WHERE commit_xid = ANY($1)
                     AND sequence > $2
                     AND payload IS NOT NULL
                     AND ($3::timestamptz IS NULL OR recorded_at <= $3)"#
            );
            let straggler_rows =
                sqlx::query_as::<_, RawCommitDbRow>(sqlx::AssertSqlSafe(straggler_sql))
                    .bind(&wanted_groups)
                    .bind(batch_end)
                    .bind(self.until_recorded_at)
                    .fetch_all(&mut *conn)
                    .await?;

            for (sequence, commit_xid, recorded_at, payload_json, event_context_json) in
                straggler_rows
            {
                group_members
                    .entry(commit_xid)
                    .or_default()
                    .push(CommitMemberRow {
                        sequence,
                        recorded_at,
                        payload_json,
                        event_context_json,
                    });
            }
        }

        self.emit_groups(batch_end, wanted_groups, group_members);
        Ok(())
    }
}

/// Read-only cursor streaming payload-bearing rows from
/// `Tables::persistent_outbox_events_table()` in [`InsertOrder`](super::InsertOrder).
pub struct InsertOrderSnapshotCursor<Tables = DefaultMailboxTables> {
    window: Option<SequenceWindow>,
    buffer: VecDeque<SnapshotEvent<EventSequence>>,
    until_recorded_at: Option<DateTime<Utc>>,
    batch_size: i64,
    _tables: PhantomData<Tables>,
}

impl<Tables: MailboxTables> InsertOrderSnapshotCursor<Tables> {
    pub fn try_new(
        batch_size: usize,
        until_recorded_at: Option<DateTime<Utc>>,
    ) -> Result<Self, ObixFault> {
        let batch_size =
            i64::try_from(batch_size.max(1)).classify::<SnapshotIntegerOutOfRange>()?;
        Ok(Self {
            window: None,
            buffer: VecDeque::new(),
            until_recorded_at,
            batch_size,
            _tables: PhantomData,
        })
    }

    /// Return the current maximum `sequence` visible in `conn`'s snapshot.
    pub async fn max_sequence(conn: &mut sqlx::PgConnection) -> Result<Option<i64>, ObixFault> {
        fetch_max_sequence(conn, Tables::persistent_outbox_events_table()).await
    }

    /// Fetch and consume the next page of insert-ordered events as a single
    /// batch, returning `Ok(None)` at end of stream.
    pub async fn next_batch(
        &mut self,
        conn: &mut sqlx::PgConnection,
    ) -> Result<Option<VecDeque<SnapshotEvent<EventSequence>>>, ObixFault> {
        if self.peek(conn).await?.is_none() {
            return Ok(None);
        }
        Ok(Some(std::mem::take(&mut self.buffer)))
    }

    fn is_exhausted(&self) -> bool {
        self.window
            .as_ref()
            .is_some_and(SequenceWindow::is_exhausted)
    }

    /// Peek at the next insert-ordered event, fetching the next page if needed.
    pub async fn peek(
        &mut self,
        conn: &mut sqlx::PgConnection,
    ) -> Result<Option<&SnapshotEvent<EventSequence>>, ObixFault> {
        while self.buffer.is_empty() && !self.is_exhausted() {
            self.refill(conn).await?;
        }
        Ok(self.buffer.front())
    }

    /// Consume the previously peeked event without issuing a query.
    pub fn pop(&mut self) -> Option<SnapshotEvent<EventSequence>> {
        self.buffer.pop_front()
    }

    /// Fetch and consume the next insert-ordered event.
    pub async fn next(
        &mut self,
        conn: &mut sqlx::PgConnection,
    ) -> Result<Option<SnapshotEvent<EventSequence>>, ObixFault> {
        self.peek(conn).await?;
        Ok(self.pop())
    }

    async fn refill(&mut self, conn: &mut sqlx::PgConnection) -> Result<(), ObixFault> {
        let table = Tables::persistent_outbox_events_table();
        let window = ensure_window(&mut self.window, conn, table, self.batch_size).await?;
        let Some((window_start, window_end)) = window.next_bounds() else {
            return Ok(());
        };

        let bounded_sql = format!(
            r#"SELECT sequence, recorded_at, payload::text, event_context::text
               FROM {table}
               WHERE sequence > $1
                 AND sequence <= $2
                 AND payload IS NOT NULL
                 AND ($3::timestamptz IS NULL OR recorded_at <= $3)
               ORDER BY sequence ASC"#
        );
        let rows = sqlx::query_as::<_, RawInsertDbRow>(sqlx::AssertSqlSafe(bounded_sql))
            .bind(window_start)
            .bind(window_end)
            .bind(self.until_recorded_at)
            .fetch_all(&mut *conn)
            .await?;

        let batch_rows = if !rows.is_empty() {
            window.advance_bounded(window_end);
            rows
        } else if !window.should_fallback_after_empty(window_end) {
            return Ok(());
        } else {
            let unbounded_sql = format!(
                r#"SELECT sequence, recorded_at, payload::text, event_context::text
                   FROM {table}
                   WHERE sequence > $1
                     AND payload IS NOT NULL
                     AND ($2::timestamptz IS NULL OR recorded_at <= $2)
                   ORDER BY sequence ASC
                   LIMIT $3"#
            );
            let fallback = sqlx::query_as::<_, RawInsertDbRow>(sqlx::AssertSqlSafe(unbounded_sql))
                .bind(window_end)
                .bind(self.until_recorded_at)
                .bind(window.batch_size())
                .fetch_all(&mut *conn)
                .await?;
            window.advance_fallback(fallback.last().map(|row| row.0), fallback.len())?;
            fallback
        };

        for (sequence, recorded_at, payload_json, event_context_json) in batch_rows {
            let position = u64::try_from(sequence).classify::<SnapshotIntegerOutOfRange>()?;
            self.buffer.push_back(SnapshotEvent {
                position: EventSequence::from(position),
                recorded_at,
                payload_json,
                event_context_json,
            });
        }
        Ok(())
    }
}

struct CommitWindowJob {
    idx: u64,
    start: i64,
    end: i64,
    is_final: bool,
}

enum CommitWindowPayload {
    Rows {
        end: i64,
        rows: Vec<RawCommitDbRow>,
        stragglers: Vec<RawCommitDbRow>,
    },
    Empty,
}

struct CommitWindowResult {
    worker_id: usize,
    idx: u64,
    payload: Result<CommitWindowPayload, ObixFault>,
}

struct WorkerCompletionGuard {
    worker_id: usize,
    idx: u64,
    tx: Option<tokio::sync::mpsc::Sender<CommitWindowResult>>,
}

impl WorkerCompletionGuard {
    fn new(worker_id: usize, idx: u64, tx: tokio::sync::mpsc::Sender<CommitWindowResult>) -> Self {
        Self {
            worker_id,
            idx,
            tx: Some(tx),
        }
    }

    fn disarm(&mut self) {
        self.tx = None;
    }
}

impl Drop for WorkerCompletionGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.try_send(CommitWindowResult {
                worker_id: self.worker_id,
                idx: self.idx,
                payload: Err(SnapshotReaderIncomplete.into()),
            });
        }
    }
}

async fn fetch_commit_window(
    conn: &mut sqlx::PgConnection,
    table: &str,
    job: &CommitWindowJob,
    until_recorded_at: Option<DateTime<Utc>>,
) -> Result<CommitWindowPayload, ObixFault> {
    let bounded_sql = format!(
        r#"SELECT sequence, commit_xid, recorded_at, payload::text, event_context::text
           FROM {table}
           WHERE sequence > $1
             AND sequence <= $2
             AND payload IS NOT NULL
             AND ($3::timestamptz IS NULL OR recorded_at <= $3)
           ORDER BY sequence ASC"#
    );
    let rows = sqlx::query_as::<_, RawCommitDbRow>(sqlx::AssertSqlSafe(bounded_sql))
        .bind(job.start)
        .bind(job.end)
        .bind(until_recorded_at)
        .fetch_all(&mut *conn)
        .await?;
    if rows.is_empty() {
        return Ok(CommitWindowPayload::Empty);
    }

    let mut stragglers = Vec::new();
    if !job.is_final {
        let mut seen = HashSet::new();
        let mut xids = Vec::new();
        for row in &rows {
            if seen.insert(row.1) {
                xids.push(row.1);
            }
        }
        if !xids.is_empty() {
            let straggler_sql = format!(
                r#"SELECT sequence, commit_xid, recorded_at, payload::text, event_context::text
                   FROM {table}
                   WHERE commit_xid = ANY($1)
                     AND sequence > $2
                     AND payload IS NOT NULL
                     AND ($3::timestamptz IS NULL OR recorded_at <= $3)"#
            );
            stragglers = sqlx::query_as::<_, RawCommitDbRow>(sqlx::AssertSqlSafe(straggler_sql))
                .bind(&xids)
                .bind(job.end)
                .bind(until_recorded_at)
                .fetch_all(&mut *conn)
                .await?;
        }
    }

    Ok(CommitWindowPayload::Rows {
        end: job.end,
        rows,
        stragglers,
    })
}

/// Parallel read-only cursor streaming payload-bearing rows from
/// `Tables::persistent_outbox_events_table()` in [`CommitOrder`](super::CommitOrder)
/// across multiple PostgreSQL connections sharing one exported [`SnapshotId`].
///
/// Dispatches disjoint bounded sequence windows across `concurrency` worker
/// connections and reassembles them in exact commit order, producing identical
/// output to [`CommitOrderSnapshotCursor`].
pub struct ParallelCommitOrderSnapshotCursor<Tables = DefaultMailboxTables> {
    max_sequence: i64,
    window_size: i64,
    concurrency: usize,
    until_recorded_at: Option<DateTime<Utc>>,
    dispatched_seq: i64,
    next_dispatch_idx: u64,
    next_emit_idx: u64,
    in_flight: usize,
    paused_for_gap: bool,
    exhausted: bool,
    commit_head: u64,
    seen_groups: HashMap<i64, i64>,
    ready_windows: BTreeMap<u64, CommitWindowPayload>,
    buffer: VecDeque<SnapshotEvent<CommitSequence>>,
    worker_txs: Vec<tokio::sync::mpsc::Sender<CommitWindowJob>>,
    idle_workers: VecDeque<usize>,
    result_rx: tokio::sync::mpsc::Receiver<CommitWindowResult>,
    worker_tasks: tokio::task::JoinSet<()>,
    _tables: PhantomData<Tables>,
}

impl<Tables: MailboxTables> ParallelCommitOrderSnapshotCursor<Tables> {
    /// Spawn `concurrency` snapshot worker transactions attached to
    /// `snapshot_id`. Pass `max_sequence` from
    /// [`CommitOrderSnapshotCursor::max_sequence`] taken on the exporting
    /// transaction.
    pub async fn init(
        pool: &sqlx::PgPool,
        snapshot_id: &SnapshotId,
        max_sequence: Option<i64>,
        batch_size: usize,
        concurrency: usize,
        until_recorded_at: Option<DateTime<Utc>>,
    ) -> Result<Self, ObixFault> {
        let window_size =
            i64::try_from(batch_size.max(1)).classify::<SnapshotIntegerOutOfRange>()?;
        let max_sequence = max_sequence.unwrap_or(0);
        let worker_count = concurrency.max(1);
        let (result_tx, result_rx) =
            tokio::sync::mpsc::channel::<CommitWindowResult>(worker_count.saturating_mul(2).max(2));
        let mut worker_txs = Vec::with_capacity(worker_count);
        let mut idle_workers = VecDeque::with_capacity(worker_count);
        let mut worker_tasks = tokio::task::JoinSet::new();
        let table = Tables::persistent_outbox_events_table();

        if max_sequence > 0 {
            for worker_id in 0..worker_count {
                let mut worker_tx = snapshot_id.begin_tx(pool).await?;
                let (job_tx, mut job_rx) = tokio::sync::mpsc::channel::<CommitWindowJob>(1);
                let result_tx = result_tx.clone();
                worker_tasks.spawn(async move {
                    while let Some(job) = job_rx.recv().await {
                        let mut guard =
                            WorkerCompletionGuard::new(worker_id, job.idx, result_tx.clone());
                        let payload =
                            fetch_commit_window(&mut worker_tx, table, &job, until_recorded_at)
                                .await;
                        guard.disarm();
                        if result_tx
                            .send(CommitWindowResult {
                                worker_id,
                                idx: job.idx,
                                payload,
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    let _ = worker_tx.commit().await;
                });
                worker_txs.push(job_tx);
                idle_workers.push_back(worker_id);
            }
        }

        Ok(Self {
            max_sequence,
            window_size,
            concurrency: worker_count,
            until_recorded_at,
            dispatched_seq: 0,
            next_dispatch_idx: 0,
            next_emit_idx: 0,
            in_flight: 0,
            paused_for_gap: false,
            exhausted: max_sequence <= 0,
            commit_head: 0,
            seen_groups: HashMap::new(),
            ready_windows: BTreeMap::new(),
            buffer: VecDeque::new(),
            worker_txs,
            idle_workers,
            result_rx,
            worker_tasks,
            _tables: PhantomData,
        })
    }

    async fn fill_workers(&mut self) -> Result<(), ObixFault> {
        while !self.paused_for_gap
            && !self.exhausted
            && self.dispatched_seq < self.max_sequence
            && self.ready_windows.len().saturating_add(self.in_flight) < self.concurrency
        {
            let Some(worker_id) = self.idle_workers.pop_front() else {
                break;
            };
            let start = self.dispatched_seq;
            let end = start
                .saturating_add(self.window_size)
                .min(self.max_sequence);
            let job = CommitWindowJob {
                idx: self.next_dispatch_idx,
                start,
                end,
                is_final: end >= self.max_sequence,
            };
            if self.worker_txs[worker_id].send(job).await.is_err() {
                return Err(SnapshotReaderIncomplete.into());
            }
            self.dispatched_seq = end;
            self.next_dispatch_idx += 1;
            self.in_flight += 1;
        }
        Ok(())
    }

    fn apply_rows_window(
        &mut self,
        batch_end: i64,
        batch_rows: Vec<RawCommitDbRow>,
        straggler_rows: Vec<RawCommitDbRow>,
    ) {
        let mut wanted_groups = Vec::new();
        let mut wanted_set = HashSet::new();
        let mut group_members: HashMap<i64, Vec<CommitMemberRow>> = HashMap::new();

        for (sequence, commit_xid, recorded_at, payload_json, event_context_json) in batch_rows {
            if let Some(&group_max) = self.seen_groups.get(&commit_xid) {
                if sequence >= group_max {
                    self.seen_groups.remove(&commit_xid);
                }
                continue;
            }
            if wanted_set.insert(commit_xid) {
                wanted_groups.push(commit_xid);
            }
            group_members
                .entry(commit_xid)
                .or_default()
                .push(CommitMemberRow {
                    sequence,
                    recorded_at,
                    payload_json,
                    event_context_json,
                });
        }

        for (sequence, commit_xid, recorded_at, payload_json, event_context_json) in straggler_rows
        {
            if !wanted_set.contains(&commit_xid) {
                continue;
            }
            group_members
                .entry(commit_xid)
                .or_default()
                .push(CommitMemberRow {
                    sequence,
                    recorded_at,
                    payload_json,
                    event_context_json,
                });
        }

        for commit_xid in wanted_groups {
            let Some(mut members) = group_members.remove(&commit_xid) else {
                continue;
            };
            members.sort_unstable_by_key(|member| member.sequence);
            if let Some(group_max) = members.last().map(|member| member.sequence)
                && group_max > batch_end
            {
                self.seen_groups.insert(commit_xid, group_max);
            }
            for member in members {
                self.commit_head += 1;
                self.buffer.push_back(SnapshotEvent {
                    position: CommitSequence::from(self.commit_head),
                    recorded_at: member.recorded_at,
                    payload_json: member.payload_json,
                    event_context_json: member.event_context_json,
                });
            }
        }
    }

    /// Peek at the next commit-ordered event, driving parallel workers and
    /// jumping sparse gaps on `snapshot_tx` as needed.
    pub async fn peek(
        &mut self,
        snapshot_tx: &mut sqlx::PgConnection,
    ) -> Result<Option<&SnapshotEvent<CommitSequence>>, ObixFault> {
        let table = Tables::persistent_outbox_events_table();
        while self.buffer.is_empty() && !self.exhausted {
            if let Some(payload) = self.ready_windows.remove(&self.next_emit_idx) {
                self.next_emit_idx += 1;
                match payload {
                    CommitWindowPayload::Rows {
                        end,
                        rows,
                        stragglers,
                    } => {
                        self.paused_for_gap = false;
                        self.apply_rows_window(end, rows, stragglers);
                        self.fill_workers().await?;
                    }
                    CommitWindowPayload::Empty => {
                        self.paused_for_gap = true;
                    }
                }
                continue;
            }

            if self.in_flight > 0 {
                let Some(result) = self.result_rx.recv().await else {
                    return Err(SnapshotReaderIncomplete.into());
                };
                self.in_flight -= 1;
                self.idle_workers.push_back(result.worker_id);
                let payload = result.payload?;
                self.ready_windows.insert(result.idx, payload);
                continue;
            }

            if self.dispatched_seq >= self.max_sequence {
                self.exhausted = true;
                break;
            }

            if self.paused_for_gap {
                let next_seq_sql = format!(
                    r#"SELECT MIN(sequence)
                       FROM {table}
                       WHERE sequence > $1
                         AND payload IS NOT NULL
                         AND ($2::timestamptz IS NULL OR recorded_at <= $2)"#
                );
                let next_seq =
                    sqlx::query_scalar::<_, Option<i64>>(sqlx::AssertSqlSafe(next_seq_sql))
                        .bind(self.dispatched_seq)
                        .bind(self.until_recorded_at)
                        .fetch_one(&mut *snapshot_tx)
                        .await?;
                match next_seq {
                    Some(seq) => {
                        self.dispatched_seq = seq.saturating_sub(1);
                        self.paused_for_gap = false;
                        self.fill_workers().await?;
                    }
                    None => {
                        self.dispatched_seq = self.max_sequence;
                        self.exhausted = true;
                        break;
                    }
                }
            } else {
                self.fill_workers().await?;
            }
        }
        Ok(self.buffer.front())
    }

    /// Consume the previously peeked event without issuing a query.
    pub fn pop(&mut self) -> Option<SnapshotEvent<CommitSequence>> {
        self.buffer.pop_front()
    }

    /// Fetch and consume the next commit-ordered event.
    pub async fn next(
        &mut self,
        snapshot_tx: &mut sqlx::PgConnection,
    ) -> Result<Option<SnapshotEvent<CommitSequence>>, ObixFault> {
        self.peek(snapshot_tx).await?;
        Ok(self.pop())
    }

    /// Shut down worker connections cleanly and verify no worker task panicked.
    pub async fn close(self) -> Result<(), ObixFault> {
        let Self {
            worker_txs,
            result_rx,
            mut worker_tasks,
            ..
        } = self;
        drop(worker_txs);
        drop(result_rx);
        while let Some(res) = worker_tasks.join_next().await {
            if let Err(join_err) = res {
                worker_tasks.abort_all();
                while worker_tasks.join_next().await.is_some() {}
                return Err(SnapshotReaderTask::from(join_err).into());
            }
        }
        Ok(())
    }
}

enum InsertStreamItem {
    Batch(VecDeque<SnapshotEvent<EventSequence>>),
    Eof,
}

/// Background-prefetching read-only cursor streaming payload-bearing rows from
/// `Tables::persistent_outbox_events_table()` in [`InsertOrder`](super::InsertOrder)
/// on a dedicated connection attached to an exported [`SnapshotId`].
pub struct PrefetchInsertOrderSnapshotCursor<Tables = DefaultMailboxTables> {
    rx: tokio::sync::mpsc::Receiver<Result<InsertStreamItem, ObixFault>>,
    buffer: VecDeque<SnapshotEvent<EventSequence>>,
    exhausted: bool,
    worker_tasks: tokio::task::JoinSet<()>,
    _tables: PhantomData<Tables>,
}

impl<Tables: MailboxTables + Send + 'static> PrefetchInsertOrderSnapshotCursor<Tables> {
    /// Spawn a background worker transaction attached to `snapshot_id`. Pass
    /// `max_sequence` from [`InsertOrderSnapshotCursor::max_sequence`] taken on
    /// the exporting transaction.
    pub async fn init(
        pool: &sqlx::PgPool,
        snapshot_id: &SnapshotId,
        max_sequence: Option<i64>,
        batch_size: usize,
        until_recorded_at: Option<DateTime<Utc>>,
    ) -> Result<Self, ObixFault> {
        let (tx, rx) = tokio::sync::mpsc::channel(PREFETCH_CHANNEL_CAPACITY);
        let mut worker_tasks = tokio::task::JoinSet::new();
        let max_seq = max_sequence.unwrap_or(0);
        if max_seq <= 0 {
            return Ok(Self {
                rx,
                buffer: VecDeque::new(),
                exhausted: true,
                worker_tasks,
                _tables: PhantomData,
            });
        }

        let batch_size_i64 =
            i64::try_from(batch_size.max(1)).classify::<SnapshotIntegerOutOfRange>()?;
        let mut worker_tx = snapshot_id.begin_tx(pool).await?;
        let mut cursor = InsertOrderSnapshotCursor::<Tables> {
            window: Some(SequenceWindow::new(max_sequence, batch_size_i64)),
            buffer: VecDeque::new(),
            until_recorded_at,
            batch_size: batch_size_i64,
            _tables: PhantomData,
        };
        worker_tasks.spawn(async move {
            loop {
                match cursor.next_batch(&mut worker_tx).await {
                    Ok(Some(batch)) => {
                        if tx.send(Ok(InsertStreamItem::Batch(batch))).await.is_err() {
                            break;
                        }
                    }
                    Ok(None) => {
                        let _ = tx.send(Ok(InsertStreamItem::Eof)).await;
                        break;
                    }
                    Err(err) => {
                        let _ = tx.send(Err(err)).await;
                        break;
                    }
                }
            }
            let _ = worker_tx.commit().await;
        });

        Ok(Self {
            rx,
            buffer: VecDeque::new(),
            exhausted: false,
            worker_tasks,
            _tables: PhantomData,
        })
    }

    /// Peek at the next insert-ordered event from the prefetch worker.
    pub async fn peek(&mut self) -> Result<Option<&SnapshotEvent<EventSequence>>, ObixFault> {
        while self.buffer.is_empty() && !self.exhausted {
            match self.rx.recv().await {
                Some(Ok(InsertStreamItem::Batch(batch))) => self.buffer = batch,
                Some(Ok(InsertStreamItem::Eof)) => self.exhausted = true,
                Some(Err(err)) => {
                    self.exhausted = true;
                    return Err(err);
                }
                None => {
                    self.exhausted = true;
                    return Err(SnapshotReaderIncomplete.into());
                }
            }
        }
        Ok(self.buffer.front())
    }

    /// Consume the previously peeked event without awaiting the worker.
    pub fn pop(&mut self) -> Option<SnapshotEvent<EventSequence>> {
        self.buffer.pop_front()
    }

    /// Fetch and consume the next insert-ordered event.
    pub async fn next(&mut self) -> Result<Option<SnapshotEvent<EventSequence>>, ObixFault> {
        self.peek().await?;
        Ok(self.pop())
    }

    /// Shut down the prefetch worker cleanly and verify it did not panic.
    pub async fn close(self) -> Result<(), ObixFault> {
        let Self {
            rx,
            mut worker_tasks,
            ..
        } = self;
        drop(rx);
        while let Some(res) = worker_tasks.join_next().await {
            if let Err(join_err) = res {
                worker_tasks.abort_all();
                while worker_tasks.join_next().await.is_some() {}
                return Err(SnapshotReaderTask::from(join_err).into());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sequence_window_bounds_clamps_and_handles_fallback_exhaustion() {
        let mut empty = SequenceWindow::new(None, 10);
        assert!(empty.is_exhausted());
        assert_eq!(empty.next_bounds(), None);

        let mut win = SequenceWindow::new(Some(10), 4);
        assert_eq!(win.next_bounds(), Some((0, 4)));
        win.advance_bounded(4);
        assert!(!win.is_exhausted());

        assert_eq!(win.next_bounds(), Some((4, 8)));
        assert!(win.should_fallback_after_empty(8));
        win.advance_fallback(Some(9), 1).unwrap();
        assert!(win.is_exhausted());
        assert_eq!(win.last_sequence(), 9);
        assert_eq!(win.next_bounds(), None);

        let mut max_win = SequenceWindow::new(Some(i64::MAX), 4);
        max_win.advance_bounded(i64::MAX - 2);
        assert_eq!(max_win.next_bounds(), Some((i64::MAX - 2, i64::MAX)));
        assert!(!max_win.should_fallback_after_empty(i64::MAX));
        assert!(max_win.is_exhausted());
    }

    #[test]
    fn commit_cursor_groups_straddling_transactions_contiguously_without_duplicates() {
        let mut cursor = CommitOrderSnapshotCursor::<DefaultMailboxTables>::try_new(2, None)
            .expect("valid batch size");
        let t0: DateTime<Utc> = "2026-01-01T00:00:00Z".parse().unwrap();

        let (wanted1, mut members1) = cursor.collect_page(vec![
            (1, 100, t0, r#"{"n":1}"#.into(), None),
            (2, 200, t0, r#"{"n":2}"#.into(), None),
        ]);
        members1.entry(100).or_default().push(CommitMemberRow {
            sequence: 5,
            recorded_at: t0,
            payload_json: r#"{"n":5}"#.into(),
            event_context_json: None,
        });
        members1.entry(100).or_default().push(CommitMemberRow {
            sequence: 4,
            recorded_at: t0,
            payload_json: r#"{"n":4}"#.into(),
            event_context_json: Some(r#"{"actor":"a"}"#.into()),
        });
        cursor.emit_groups(2, wanted1, members1);

        let (wanted2, members2) = cursor.collect_page(vec![
            (3, 300, t0, r#"{"n":3}"#.into(), None),
            (
                4,
                100,
                t0,
                r#"{"n":4}"#.into(),
                Some(r#"{"actor":"a"}"#.into()),
            ),
        ]);
        cursor.emit_groups(4, wanted2, members2);
        assert_eq!(cursor.seen_groups.get(&100), Some(&5));

        let (wanted3, members3) =
            cursor.collect_page(vec![(5, 100, t0, r#"{"n":5}"#.into(), None)]);
        cursor.emit_groups(5, wanted3, members3);

        assert!(cursor.seen_groups.is_empty());

        let emitted: Vec<(u64, String, Option<String>)> = std::iter::from_fn(|| cursor.pop())
            .map(|ev| {
                (
                    u64::from(ev.position),
                    ev.payload_json,
                    ev.event_context_json,
                )
            })
            .collect();
        assert_eq!(
            emitted,
            vec![
                (1, r#"{"n":1}"#.into(), None),
                (2, r#"{"n":4}"#.into(), Some(r#"{"actor":"a"}"#.into())),
                (3, r#"{"n":5}"#.into(), None),
                (4, r#"{"n":2}"#.into(), None),
                (5, r#"{"n":3}"#.into(), None),
            ]
        );
    }

    #[test]
    fn snapshot_id_rejects_malformed_values() {
        assert!(SnapshotId::try_new("000002AE-00286EB6-1".into()).is_ok());
        assert!(SnapshotId::try_new(String::new()).is_err());
        assert!(SnapshotId::try_new("000002AE'; DROP TABLE x; --".into()).is_err());
        assert!(SnapshotId::try_new("000002AE-xyz".into()).is_err());
    }
}
