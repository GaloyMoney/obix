//! Read-only snapshot cursors over a persistent outbox table.
//!
//! Designed for point-in-time exports and offline pipelines that run inside an
//! caller-owned `REPEATABLE READ READ ONLY` transaction (`&mut PgConnection`)
//! without spawning background tasks, persisting subscriber cursors, or
//! deserializing payloads into a fixed Rust event enum.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    marker::PhantomData,
};

use chrono::{DateTime, Utc};
use es_entity::{ResultExt as _, errlanes};

use crate::{
    error::ObixFault,
    sequence::{CommitSequence, EventSequence},
    tables::{DefaultMailboxTables, MailboxTables},
};

#[derive(Debug, errlanes::Classify)]
#[classify(fatal(Invariant), from)]
#[error("an obix snapshot integer does not fit in the target integer width")]
pub(crate) struct SnapshotIntegerOutOfRange(#[source] std::num::TryFromIntError);

/// One payload-bearing persistent outbox row returned by a read-only snapshot
/// cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotEvent<P> {
    pub position: P,
    pub recorded_at: DateTime<Utc>,
    pub payload_json: String,
    pub event_context_json: Option<String>,
}

struct CommitMemberRow {
    sequence: i64,
    recorded_at: DateTime<Utc>,
    payload_json: String,
    event_context_json: Option<String>,
}

/// Read-only cursor streaming payload-bearing rows from
/// `Tables::persistent_outbox_events_table()` in [`CommitOrder`](super::CommitOrder).
///
/// Events sharing a `commit_xid` are emitted contiguously at the position of
/// their first appearance, matching the live commit-ordered lane while reading
/// strictly through the caller's `&mut sqlx::PgConnection`.
pub struct CommitOrderSnapshotCursor<Tables = DefaultMailboxTables> {
    last_sequence: i64,
    commit_head: u64,
    seen_groups: HashMap<i64, i64>,
    buffer: VecDeque<SnapshotEvent<CommitSequence>>,
    exhausted: bool,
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
            last_sequence: 0,
            commit_head: 0,
            seen_groups: HashMap::new(),
            buffer: VecDeque::new(),
            exhausted: false,
            until_recorded_at,
            batch_size,
            _tables: PhantomData,
        })
    }

    /// Peek at the next commit-ordered event, fetching the next page if needed.
    pub async fn peek(
        &mut self,
        conn: &mut sqlx::PgConnection,
    ) -> Result<Option<&SnapshotEvent<CommitSequence>>, ObixFault> {
        while self.buffer.is_empty() && !self.exhausted {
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

    fn apply_page(
        &mut self,
        order_rows: Vec<(i64, i64)>,
        mut group_members: HashMap<i64, Vec<CommitMemberRow>>,
    ) {
        for (sequence, commit_xid) in order_rows {
            if let Some(&group_max) = self.seen_groups.get(&commit_xid) {
                if sequence >= group_max {
                    self.seen_groups.remove(&commit_xid);
                }
                continue;
            }
            let Some(members) = group_members.remove(&commit_xid) else {
                continue;
            };
            let group_max = members
                .iter()
                .map(|member| member.sequence)
                .max()
                .unwrap_or(sequence);
            if group_max > sequence {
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

    async fn refill(&mut self, conn: &mut sqlx::PgConnection) -> Result<(), ObixFault> {
        let table = Tables::persistent_outbox_events_table();
        let order_sql = format!(
            r#"SELECT sequence, commit_xid
               FROM {table}
               WHERE sequence > $1
                 AND payload IS NOT NULL
                 AND ($2::timestamptz IS NULL OR recorded_at <= $2)
               ORDER BY sequence ASC
               LIMIT $3"#
        );
        let order_rows = sqlx::query_as::<_, (i64, i64)>(sqlx::AssertSqlSafe(order_sql))
            .bind(self.last_sequence)
            .bind(self.until_recorded_at)
            .bind(self.batch_size)
            .fetch_all(&mut *conn)
            .await?;

        if order_rows.is_empty() {
            self.exhausted = true;
            return Ok(());
        }

        if let Some(&(last_seq, _)) = order_rows.last() {
            self.last_sequence = last_seq;
        }
        if i64::try_from(order_rows.len()).classify::<SnapshotIntegerOutOfRange>()?
            < self.batch_size
        {
            self.exhausted = true;
        }

        let mut wanted_groups = Vec::new();
        let mut wanted_set = HashSet::new();
        let mut floor: Option<i64> = None;
        for &(sequence, commit_xid) in &order_rows {
            if self.seen_groups.contains_key(&commit_xid) {
                continue;
            }
            if wanted_set.insert(commit_xid) {
                wanted_groups.push(commit_xid);
                floor.get_or_insert(sequence);
            }
        }

        let mut group_members: HashMap<i64, Vec<CommitMemberRow>> = HashMap::new();
        if let Some(floor_seq) = floor {
            let member_sql = format!(
                r#"SELECT sequence, commit_xid, recorded_at, payload::text, event_context::text
                   FROM {table}
                   WHERE commit_xid = ANY($1)
                     AND sequence >= $2
                     AND payload IS NOT NULL
                     AND ($3::timestamptz IS NULL OR recorded_at <= $3)
                   ORDER BY sequence ASC"#
            );
            let member_rows =
                sqlx::query_as::<_, (i64, i64, DateTime<Utc>, String, Option<String>)>(
                    sqlx::AssertSqlSafe(member_sql),
                )
                .bind(&wanted_groups)
                .bind(floor_seq)
                .bind(self.until_recorded_at)
                .fetch_all(&mut *conn)
                .await?;

            for (sequence, commit_xid, recorded_at, payload_json, event_context_json) in member_rows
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

        self.apply_page(order_rows, group_members);
        Ok(())
    }
}

/// Read-only cursor streaming payload-bearing rows from
/// `Tables::persistent_outbox_events_table()` in [`InsertOrder`](super::InsertOrder).
pub struct InsertOrderSnapshotCursor<Tables = DefaultMailboxTables> {
    last_sequence: i64,
    buffer: VecDeque<SnapshotEvent<EventSequence>>,
    exhausted: bool,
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
            last_sequence: 0,
            buffer: VecDeque::new(),
            exhausted: false,
            until_recorded_at,
            batch_size,
            _tables: PhantomData,
        })
    }

    /// Peek at the next insert-ordered event, fetching the next page if needed.
    pub async fn peek(
        &mut self,
        conn: &mut sqlx::PgConnection,
    ) -> Result<Option<&SnapshotEvent<EventSequence>>, ObixFault> {
        if self.buffer.is_empty() && !self.exhausted {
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
        let sql = format!(
            r#"SELECT sequence, recorded_at, payload::text, event_context::text
               FROM {table}
               WHERE sequence > $1
                 AND payload IS NOT NULL
                 AND ($2::timestamptz IS NULL OR recorded_at <= $2)
               ORDER BY sequence ASC
               LIMIT $3"#
        );
        let rows = sqlx::query_as::<_, (i64, DateTime<Utc>, String, Option<String>)>(
            sqlx::AssertSqlSafe(sql),
        )
        .bind(self.last_sequence)
        .bind(self.until_recorded_at)
        .bind(self.batch_size)
        .fetch_all(&mut *conn)
        .await?;

        if rows.is_empty() {
            self.exhausted = true;
            return Ok(());
        }
        if let Some(&(last_seq, _, _, _)) = rows.last() {
            self.last_sequence = last_seq;
        }
        if i64::try_from(rows.len()).classify::<SnapshotIntegerOutOfRange>()? < self.batch_size {
            self.exhausted = true;
        }
        for (sequence, recorded_at, payload_json, event_context_json) in rows {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_cursor_groups_straddling_transactions_contiguously_without_duplicates() {
        let mut cursor = CommitOrderSnapshotCursor::<DefaultMailboxTables>::try_new(2, None)
            .expect("valid batch size");
        let t0: DateTime<Utc> = "2026-01-01T00:00:00Z".parse().unwrap();

        let mut page1_members: HashMap<i64, Vec<CommitMemberRow>> = HashMap::new();
        page1_members.insert(
            100,
            vec![
                CommitMemberRow {
                    sequence: 1,
                    recorded_at: t0,
                    payload_json: r#"{"n":1}"#.into(),
                    event_context_json: None,
                },
                CommitMemberRow {
                    sequence: 4,
                    recorded_at: t0,
                    payload_json: r#"{"n":4}"#.into(),
                    event_context_json: Some(r#"{"actor":"a"}"#.into()),
                },
            ],
        );
        page1_members.insert(
            200,
            vec![CommitMemberRow {
                sequence: 2,
                recorded_at: t0,
                payload_json: r#"{"n":2}"#.into(),
                event_context_json: None,
            }],
        );
        cursor.apply_page(vec![(1, 100), (2, 200)], page1_members);

        let mut page2_members: HashMap<i64, Vec<CommitMemberRow>> = HashMap::new();
        page2_members.insert(
            300,
            vec![CommitMemberRow {
                sequence: 3,
                recorded_at: t0,
                payload_json: r#"{"n":3}"#.into(),
                event_context_json: None,
            }],
        );
        cursor.apply_page(vec![(3, 300), (4, 100)], page2_members);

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
                (3, r#"{"n":2}"#.into(), None),
                (4, r#"{"n":3}"#.into(), None),
            ]
        );
    }
}
