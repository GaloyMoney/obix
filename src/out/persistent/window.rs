//! The forward window: committed local rows waiting in memory for the
//! broadcast cursor to reach them.
//!
//! One rule: a committed local row is kept if and only if its sequence is at
//! most `cursor + capacity`. Everything above is left to the database, which
//! already has it; the window only remembers *that* something was shed.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{
    Arc, Mutex, MutexGuard,
    atomic::{AtomicU64, Ordering},
};

use serde::{Serialize, de::DeserializeOwned};

use crate::{
    out::{event::Transport, lane::InsertOrder},
    sequence::EventSequence,
};

type InsertTransport<P> = Transport<InsertOrder, P>;

type Rows<P> = BTreeMap<EventSequence, InsertTransport<P>>;

/// Committed local rows waiting for the broadcast cursor to reach them.
///
/// INVARIANT: every key is in `(cursor, cursor + capacity]` for a cursor value
/// this window has been told about, so `len() <= capacity` always, even if the
/// cache loop is dead.
pub(crate) struct ForwardWindow<P>
where
    P: Serialize + DeserializeOwned + Send,
{
    inner: Arc<Inner<P>>,
}

struct Inner<P>
where
    P: Serialize + DeserializeOwned + Send,
{
    rows: Mutex<Rows<P>>,
    /// The broadcast cursor, as last published by the cache loop.
    cursor: AtomicU64,
    capacity: u64,
    wake: tokio::sync::Notify,
    /// Rows shed since the last [`ForwardWindow::take_shed`].
    shed_rows: AtomicU64,
    /// Highest sequence ever shed; `0` means none.
    shed_high: AtomicU64,
}

impl<P> Clone for ForwardWindow<P>
where
    P: Serialize + DeserializeOwned + Send,
{
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<P> std::fmt::Debug for ForwardWindow<P>
where
    P: Serialize + DeserializeOwned + Send,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ForwardWindow").finish_non_exhaustive()
    }
}

impl<P> ForwardWindow<P>
where
    P: Serialize + DeserializeOwned + Send,
{
    pub(crate) fn new(capacity: usize, cursor: EventSequence) -> Self {
        Self {
            inner: Arc::new(Inner {
                rows: Mutex::new(BTreeMap::new()),
                cursor: AtomicU64::new(u64::from(cursor)),
                capacity: capacity as u64,
                wake: tokio::sync::Notify::new(),
                shed_rows: AtomicU64::new(0),
                shed_high: AtomicU64::new(0),
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Rows<P>> {
        // A poisoned lock still guards a structurally valid map.
        match self.inner.rows.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// Called by the commit hook. Keeps the rows in `(cursor, cursor + W]`,
    /// sheds those above, ignores those at or below the cursor.
    pub(crate) fn admit(&self, rows: Vec<InsertTransport<P>>) {
        let (mut shed, mut shed_high) = (0u64, 0u64);
        {
            let mut map = self.lock();
            // Read under the lock, so a concurrent `admit` can never prune
            // against an older cursor than the one that bounded its inserts.
            let cursor = self.inner.cursor.load(Ordering::Acquire);
            let limit = cursor.saturating_add(self.inner.capacity);
            Self::drop_at_or_below(&mut map, cursor);
            for row in rows {
                let seq = u64::from(row.sequence());
                if seq <= cursor {
                    continue;
                }
                if seq > limit {
                    shed += 1;
                    shed_high = shed_high.max(seq);
                    continue;
                }
                map.entry(row.sequence()).or_insert(row);
            }
        }
        if shed > 0 {
            self.inner.shed_rows.fetch_add(shed, Ordering::AcqRel);
            self.inner.shed_high.fetch_max(shed_high, Ordering::AcqRel);
        }
    }

    /// Remove and return the contiguous run starting at `cursor + 1`, at most
    /// `max` rows.
    pub(crate) fn take_run(&self, cursor: EventSequence, max: usize) -> Vec<InsertTransport<P>> {
        let mut map = self.lock();
        Self::drop_at_or_below(&mut map, u64::from(cursor));
        let mut out = Vec::new();
        let mut expected = cursor.next();
        while out.len() < max {
            match map.first_entry() {
                Some(entry) if *entry.key() == expected => {
                    out.push(entry.remove());
                    expected = expected.next();
                }
                _ => break,
            }
        }
        out
    }

    /// The lowest held sequence above `cursor`.
    pub(crate) fn front_after(&self, cursor: EventSequence) -> Option<EventSequence> {
        self.lock()
            .range((Bound::Excluded(cursor), Bound::Unbounded))
            .next()
            .map(|(key, _)| *key)
    }

    /// Highest sequence in `candidates` that is not currently held in the
    /// window.
    pub(crate) fn highest_unheld(
        &self,
        candidates: impl IntoIterator<Item = EventSequence>,
    ) -> Option<EventSequence> {
        let mut candidates = candidates.into_iter().peekable();
        candidates.peek()?;
        let map = self.lock();
        candidates.filter(|seq| !map.contains_key(seq)).max()
    }

    pub(crate) fn publish_cursor(&self, cursor: EventSequence) {
        self.inner
            .cursor
            .fetch_max(u64::from(cursor), Ordering::AcqRel);
    }

    /// Committed rows above `cursor` were shed and exist only in the database.
    pub(crate) fn shed_ahead_of(&self, cursor: EventSequence) -> bool {
        self.inner.shed_high.load(Ordering::Acquire) > u64::from(cursor)
    }

    /// Rows shed since the previous call.
    pub(crate) fn take_shed(&self) -> u64 {
        self.inner.shed_rows.swap(0, Ordering::AcqRel)
    }

    pub(crate) fn wake(&self) {
        self.inner.wake.notify_one();
    }

    pub(crate) async fn woken(&self) {
        self.inner.wake.notified().await
    }

    /// Pop-front prune. Never `split_off` or `retain`: both can cost O(len)
    /// per call, which would reintroduce the scan this design removes.
    fn drop_at_or_below(map: &mut Rows<P>, cursor: u64) {
        while let Some(entry) = map.first_entry() {
            if u64::from(*entry.key()) <= cursor {
                entry.remove();
            } else {
                break;
            }
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.lock().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        out::event::{OutboxEventId, PersistentDelivery, PersistentOutboxEvent},
        sequence::CommitGroupId,
    };

    fn row(seq: u64) -> InsertTransport<()> {
        InsertTransport::insert(PersistentDelivery::from(Ok(PersistentOutboxEvent {
            id: OutboxEventId::new(),
            sequence: EventSequence::from(seq),
            payload: None,
            tracing_context: None,
            event_context: None,
            recorded_at: chrono::Utc::now(),
            commit_group: CommitGroupId::from(0i64),
        })))
    }

    fn rows(seqs: impl IntoIterator<Item = u64>) -> Vec<InsertTransport<()>> {
        seqs.into_iter().map(row).collect()
    }

    fn seq(n: u64) -> EventSequence {
        EventSequence::from(n)
    }

    fn sequences(run: &[InsertTransport<()>]) -> Vec<u64> {
        run.iter().map(|r| u64::from(r.sequence())).collect()
    }

    #[test]
    fn take_run_returns_the_contiguous_run_and_stops_at_a_gap() {
        let window = ForwardWindow::<()>::new(100, seq(0));
        window.admit(rows([1, 2, 3, 5, 6]));
        assert_eq!(sequences(&window.take_run(seq(0), 100)), vec![1, 2, 3]);
        // What it returned is gone; the rest waits behind the gap.
        assert!(window.take_run(seq(3), 100).is_empty());
        assert_eq!(window.front_after(seq(3)), Some(seq(5)));
    }

    #[test]
    fn take_run_respects_max() {
        let window = ForwardWindow::<()>::new(100, seq(0));
        window.admit(rows(1..=10));
        assert_eq!(sequences(&window.take_run(seq(0), 4)), vec![1, 2, 3, 4]);
        assert_eq!(
            sequences(&window.take_run(seq(4), 100)),
            (5..=10).collect::<Vec<_>>()
        );
    }

    #[test]
    fn interleaved_batches_drain_as_one_run_in_either_order() {
        for order in [0, 1] {
            let window = ForwardWindow::<()>::new(100, seq(0));
            let (a, b) = (rows([1, 3, 5]), rows([2, 4, 6]));
            if order == 0 {
                window.admit(a);
                window.admit(b);
            } else {
                window.admit(b);
                window.admit(a);
            }
            assert_eq!(
                sequences(&window.take_run(seq(0), 100)),
                (1..=6).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn admit_keeps_the_window_sheds_above_and_ignores_at_or_below() {
        let window = ForwardWindow::<()>::new(5, seq(10));
        window.admit(rows([9, 10, 11, 15, 16, 20]));
        // 9 and 10 are at or below the cursor; 16 and 20 are above 10 + 5.
        assert_eq!(window.len(), 2);
        assert!(window.shed_ahead_of(seq(10)));
        assert!(window.shed_ahead_of(seq(19)));
        assert!(!window.shed_ahead_of(seq(20)));
        assert_eq!(window.take_shed(), 2);
        assert_eq!(window.take_shed(), 0);
        assert_eq!(sequences(&window.take_run(seq(10), 100)), vec![11]);
    }

    #[test]
    fn nothing_shed_means_not_shed_ahead() {
        let window = ForwardWindow::<()>::new(100, seq(0));
        window.admit(rows(1..=10));
        assert!(!window.shed_ahead_of(seq(0)));
    }

    #[test]
    fn a_batch_straddling_the_limit_keeps_its_prefix() {
        let window = ForwardWindow::<()>::new(3, seq(0));
        window.admit(rows(1..=6));
        assert_eq!(sequences(&window.take_run(seq(0), 100)), vec![1, 2, 3]);
        assert_eq!(window.take_shed(), 3);
    }

    #[test]
    fn the_window_never_holds_more_than_its_capacity() {
        const W: usize = 50;
        // A deterministic xorshift stands in for randomness.
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        let window = ForwardWindow::<()>::new(W, seq(0));
        let (mut head, mut cursor) = (0u64, 0u64);
        for _ in 0..2_000 {
            let n = next() % 30 + 1;
            window.admit(rows(head + 1..=head + n));
            head += n;
            assert!(window.len() <= W);
            if next() % 3 == 0 {
                cursor = (cursor + next() % 40).min(head);
                window.publish_cursor(seq(cursor));
            }
            assert!(window.len() <= W);
        }

        // And with the cursor never advancing.
        let stuck = ForwardWindow::<()>::new(W, seq(0));
        for batch in 0..100u64 {
            stuck.admit(rows(batch * 20 + 1..=batch * 20 + 20));
            assert!(stuck.len() <= W);
        }
        assert_eq!(stuck.len(), W);
    }

    #[test]
    fn a_zero_window_keeps_nothing() {
        let window = ForwardWindow::<()>::new(0, seq(0));
        window.admit(rows(1..=5));
        assert_eq!(window.len(), 0);
        assert_eq!(window.take_shed(), 5);
        assert!(window.shed_ahead_of(seq(4)));
        assert_eq!(window.front_after(seq(0)), None);
    }

    #[test]
    fn front_after_handles_empty_boundary_and_stale_rows() {
        let window = ForwardWindow::<()>::new(100, seq(0));
        assert_eq!(window.front_after(seq(0)), None);

        window.admit(rows([1, 2, 3, 7, 8]));
        assert_eq!(window.front_after(seq(0)), Some(seq(1)));
        // Run boundary: the lowest row strictly above the cursor.
        assert_eq!(window.front_after(seq(3)), Some(seq(7)));
        // Stale rows below the cursor are not the front.
        assert_eq!(window.front_after(seq(7)), Some(seq(8)));
        assert_eq!(window.front_after(seq(8)), None);
    }

    #[test]
    fn rows_at_or_below_the_published_cursor_are_pruned() {
        let window = ForwardWindow::<()>::new(100, seq(0));
        window.admit(rows(1..=10));
        window.publish_cursor(seq(6));
        window.admit(rows([]));
        assert_eq!(window.len(), 4);
    }

    #[test]
    fn highest_unheld_skips_held_rows_and_returns_highest_absent() {
        let window = ForwardWindow::<()>::new(100, seq(0));
        window.admit(rows([1, 20]));
        assert_eq!(window.highest_unheld([]), None);
        assert_eq!(window.highest_unheld([seq(1), seq(20)]), None);
        assert_eq!(
            window.highest_unheld([seq(1), seq(10), seq(15), seq(20)]),
            Some(seq(15))
        );
    }
}
