// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Per-query timeout, row cap and concurrency limit. Engine-free.

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use arrow::record_batch::RecordBatch;
use futures::StreamExt;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};

use super::{BatchStream, QueryResult, ReadError};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub timeout: Duration,
    pub max_rows: u64,
    pub max_concurrent: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(60),
            max_rows: 1_000_000,
            max_concurrent: crate::common::config::DEFAULT_READ_MAX_CONCURRENT,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum LimitError {
    #[error("too many concurrent queries")]
    Busy,
    #[error("query exceeded {0:?}")]
    TimedOut(Duration),
    #[error("result exceeds {0} rows")]
    TooManyRows(u64),
}

pub struct Gate {
    sem: Arc<Semaphore>,
    limits: Limits,
}

impl Gate {
    pub fn new(mut limits: Limits) -> Self {
        // Semaphore::new panics above MAX_PERMITS.
        limits.max_concurrent = limits.max_concurrent.min(Semaphore::MAX_PERMITS);
        Self {
            sem: Arc::new(Semaphore::new(limits.max_concurrent)),
            limits,
        }
    }

    /// Fails fast when full: a queued query holds a connection and hides overload.
    pub fn admit(&self) -> Result<Permit, LimitError> {
        Arc::clone(&self.sem)
            .try_acquire_owned()
            .map(|p| Permit { _held: p })
            .map_err(|_| LimitError::Busy)
    }

    pub fn in_use(&self) -> usize {
        self.limits.max_concurrent - self.sem.available_permits()
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn available_permits(&self) -> usize {
        self.sem.available_permits()
    }

    pub fn limits(&self) -> Limits {
        self.limits
    }
}

pub struct Permit {
    _held: OwnedSemaphorePermit,
}

/// Ends the stream at the deadline or past `max_rows`, whether or not the client reads.
pub fn limit(stream: BatchStream, permit: Permit, limits: Limits, started: Instant) -> BatchStream {
    let deadline = tokio::time::Instant::from_std(started + limits.timeout);
    let (tx, rx) = mpsc::channel(1);
    // Beside the channel: a full channel must not turn a timeout into a clean end.
    let end = Arc::new(Mutex::new(None));
    // Own task: tonic stops polling an unread body, so an in-stream deadline never fires.
    tokio::spawn(forward(
        stream,
        permit,
        limits,
        deadline,
        tx,
        Arc::clone(&end),
    ));
    futures::stream::unfold(Some((rx, end)), |state| async move {
        let (mut rx, end) = state?;
        if let Some(batch) = rx.recv().await {
            return Some((Ok(batch), Some((rx, end))));
        }
        let outcome = end.lock().unwrap_or_else(PoisonError::into_inner).take();
        match outcome {
            Some(Ok(())) => None,
            Some(Err(e)) => Some((Err(e), None)),
            None => Some((
                Err(ReadError::Internal("limit task ended early".into())),
                None,
            )),
        }
    })
    .boxed()
}

type Outcome = Arc<Mutex<Option<Result<(), ReadError>>>>;

async fn forward(
    mut inner: BatchStream,
    permit: Permit,
    limits: Limits,
    deadline: tokio::time::Instant,
    tx: mpsc::Sender<RecordBatch>,
    end: Outcome,
) {
    let outcome = pump(&mut inner, limits, deadline, &tx).await;
    drop(inner);
    drop(permit);
    if let Some(o) = outcome {
        *end.lock().unwrap_or_else(PoisonError::into_inner) = Some(o);
    }
    drop(tx);
}

async fn pump(
    inner: &mut BatchStream,
    limits: Limits,
    deadline: tokio::time::Instant,
    tx: &mpsc::Sender<RecordBatch>,
) -> Option<Result<(), ReadError>> {
    let timed_out = || Some(Err(LimitError::TimedOut(limits.timeout).into()));
    let mut seen = 0u64;
    loop {
        // A past-deadline sleep can still poll Pending once.
        if tokio::time::Instant::now() >= deadline {
            return timed_out();
        }
        let slot = tokio::select! {
            biased;
            () = tokio::time::sleep_until(deadline) => return timed_out(),
            slot = tx.reserve() => slot.ok()?,
        };
        let item = tokio::select! {
            biased;
            () = tokio::time::sleep_until(deadline) => return timed_out(),
            () = tx.closed() => return None,
            item = inner.next() => item,
        };
        let batch = match item {
            None => return Some(Ok(())),
            Some(Err(e)) => return Some(Err(e)),
            Some(Ok(b)) => b,
        };
        seen = seen.saturating_add(batch.num_rows() as u64);
        if seen > limits.max_rows {
            return Some(Err(LimitError::TooManyRows(limits.max_rows).into()));
        }
        slot.send(batch);
    }
}

/// `query()` and every batch share one deadline.
pub async fn run<F>(query: F, permit: Permit, limits: Limits) -> Result<QueryResult, ReadError>
where
    F: Future<Output = Result<QueryResult, ReadError>>,
{
    let started = Instant::now();
    let res = tokio::time::timeout(limits.timeout, query)
        .await
        .map_err(|_| LimitError::TimedOut(limits.timeout))??;
    Ok(QueryResult {
        schema: res.schema,
        batches: limit(res.batches, permit, limits, started),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};

    fn batch(rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let col = Int64Array::from_iter_values(0..rows as i64);
        RecordBatch::try_new(schema, vec![Arc::new(col)]).unwrap()
    }

    fn stub(sizes: &[usize]) -> BatchStream {
        let batches: Vec<_> = sizes.iter().map(|&n| Ok(batch(n))).collect();
        futures::stream::iter(batches).boxed()
    }

    fn capped(max_rows: u64) -> Limits {
        Limits {
            max_rows,
            ..Limits::default()
        }
    }

    async fn drain(s: &mut BatchStream) -> (Vec<usize>, Option<ReadError>) {
        let mut rows = Vec::new();
        let hang = Duration::from_secs(5);
        while let Some(item) = tokio::time::timeout(hang, s.next())
            .await
            .expect("stream hung")
        {
            match item {
                Ok(b) => rows.push(b.num_rows()),
                Err(e) => {
                    assert!(s.next().await.is_none(), "an error ends the stream");
                    return (rows, Some(e));
                }
            }
        }
        (rows, None)
    }

    fn is_too_many(e: &Option<ReadError>, n: u64) -> bool {
        matches!(e, Some(ReadError::Limit(LimitError::TooManyRows(m))) if *m == n)
    }

    #[tokio::test]
    async fn exactly_max_rows_is_served_in_full() {
        let gate = Gate::new(capped(10));
        let mut s = limit(
            stub(&[4, 6]),
            gate.admit().unwrap(),
            capped(10),
            Instant::now(),
        );
        let (rows, err) = drain(&mut s).await;
        assert_eq!(rows, [4, 6]);
        assert!(err.is_none(), "{err:?}");
    }

    #[tokio::test]
    async fn a_batch_crossing_the_cap_is_not_truncated_and_ends_the_stream() {
        let gate = Gate::new(capped(10));
        let mut s = limit(
            stub(&[4, 5, 3, 1]),
            gate.admit().unwrap(),
            capped(10),
            Instant::now(),
        );
        let (rows, err) = drain(&mut s).await;
        assert_eq!(rows, [4, 5], "the crossing batch is withheld whole");
        assert!(is_too_many(&err, 10), "{err:?}");
    }

    #[tokio::test]
    async fn the_deadline_fires_on_a_stream_that_never_yields() {
        let l = Limits {
            timeout: Duration::from_millis(500),
            ..Limits::default()
        };
        let gate = Gate::new(l);
        let mut s = limit(
            futures::stream::pending().boxed(),
            gate.admit().unwrap(),
            l,
            Instant::now(),
        );
        let (rows, err) = drain(&mut s).await;
        assert!(rows.is_empty());
        assert!(
            matches!(err, Some(ReadError::Limit(LimitError::TimedOut(d))) if d == l.timeout),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn the_deadline_counts_from_started_not_from_the_first_poll() {
        let l = Limits {
            timeout: Duration::from_secs(10),
            ..Limits::default()
        };
        let gate = Gate::new(l);
        let started = Instant::now() - Duration::from_secs(10);
        let mut s = limit(stub(&[1]), gate.admit().unwrap(), l, started);
        let (rows, err) = drain(&mut s).await;
        assert!(rows.is_empty(), "{rows:?}");
        assert!(
            matches!(err, Some(ReadError::Limit(LimitError::TimedOut(_)))),
            "{err:?}"
        );
    }

    #[test]
    fn admit_fails_fast_when_full_and_recovers_when_a_permit_drops() {
        let gate = Gate::new(Limits {
            max_concurrent: 2,
            ..Limits::default()
        });
        let a = gate.admit().expect("first");
        let _b = gate.admit().expect("second");
        assert_eq!(gate.in_use(), 2);
        assert!(matches!(gate.admit(), Err(LimitError::Busy)));
        drop(a);
        assert_eq!(gate.in_use(), 1);
        gate.admit().expect("a freed permit admits again");
    }

    #[tokio::test]
    async fn an_ended_stream_returns_its_permit_before_it_is_dropped() {
        let l = Limits {
            timeout: Duration::from_millis(100),
            max_rows: 5,
            max_concurrent: 4,
        };
        let gate = Gate::new(l);
        let failing =
            futures::stream::iter([Ok(batch(1)), Err(ReadError::Internal("boom".into()))]);
        // Pending last: its deadline would also fire on the streams after it.
        let inner: [BatchStream; 4] = [
            stub(&[2]),
            failing.boxed(),
            stub(&[3, 3]),
            futures::stream::pending().boxed(),
        ];
        let mut held: Vec<_> = inner
            .into_iter()
            .map(|s| limit(s, gate.admit().unwrap(), l, Instant::now()))
            .collect();
        assert_eq!(gate.in_use(), 4);
        let mut errs = 0;
        for s in &mut held {
            errs += usize::from(drain(s).await.1.is_some());
        }
        assert_eq!(errs, 3);
        assert_eq!(
            gate.available_permits(),
            4,
            "a permit outlived its stream's end"
        );
        drop(held);
        let mut dropped = limit(stub(&[1, 1]), gate.admit().unwrap(), l, Instant::now());
        dropped.next().await;
        assert_eq!(gate.in_use(), 1);
        drop(dropped);
        until_free(&gate, "a dropped stream kept its permit").await;
    }

    async fn until_free(gate: &Gate, what: &str) {
        tokio::time::timeout(Duration::from_secs(1), async {
            while gate.in_use() > 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect(what);
    }

    #[tokio::test]
    async fn an_unread_stream_frees_its_permit_at_the_deadline_and_still_reports_it() {
        let l = Limits {
            timeout: Duration::from_millis(200),
            max_rows: u64::MAX,
            ..Limits::default()
        };
        let gate = Gate::new(l);
        let endless = futures::stream::repeat_with(|| Ok(batch(1))).boxed();
        let mut s = limit(endless, gate.admit().unwrap(), l, Instant::now());
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(
            gate.in_use(),
            0,
            "an unread stream held its permit past the deadline"
        );
        let (rows, err) = drain(&mut s).await;
        assert_eq!(rows, [1], "only the one buffered batch");
        assert!(
            matches!(err, Some(ReadError::Limit(LimitError::TimedOut(_)))),
            "a full channel must not read as a complete result: {err:?}"
        );
    }

    #[tokio::test]
    async fn run_times_out_a_query_that_never_returns_and_frees_its_permit() {
        let l = Limits {
            timeout: Duration::from_millis(100),
            ..Limits::default()
        };
        let gate = Gate::new(l);
        let never = std::future::pending::<Result<QueryResult, ReadError>>();
        let err = run(never, gate.admit().unwrap(), l).await.err();
        assert!(
            matches!(err, Some(ReadError::Limit(LimitError::TimedOut(_)))),
            "{err:?}"
        );
        assert_eq!(gate.in_use(), 0);
    }

    #[tokio::test]
    async fn a_run_dropped_mid_query_frees_its_permit() {
        let gate = Gate::new(Limits::default());
        let never = std::future::pending::<Result<QueryResult, ReadError>>();
        let fut = run(never, gate.admit().unwrap(), Limits::default());
        assert!(tokio::time::timeout(Duration::from_millis(20), fut)
            .await
            .is_err());
        assert_eq!(
            gate.in_use(),
            0,
            "the client left mid-query and the permit stayed"
        );
    }
}
