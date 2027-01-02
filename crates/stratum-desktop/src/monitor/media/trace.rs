//! Never serialize a catalog ID. A recording owns the only translation table.
//! A task carries a weak subscription even if no recording was active when
//! queued, so a late reply cannot be attributed to another recording.
use super::{Detail, Pending, Sink, active};
use serde::Serialize;
use std::{
    hash::BuildHasher,
    sync::{
        Weak,
        atomic::{AtomicU16, Ordering},
    },
    time::Instant,
};

tokio::task_local! {
    static CURRENT: Trace;
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub(super) struct Numbers {
    #[serde(skip_serializing_if = "Option::is_none")]
    card: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    operation: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    candidate: Option<usize>,
}

#[derive(Clone, Debug)]
pub(crate) struct Trace {
    recording: Weak<Sink>,
    numbers: Numbers,
}

impl Pending {
    fn number(&mut self, id: i64) -> u64 {
        // A fresh table has a fresh random seed, including across a linked
        // restart. Consecutive numbers after that offset cannot collide.
        let next = 1000 + self.cards.hasher().hash_one(0u64) % 9000 + self.cards.len() as u64;
        *self.cards.entry(id).or_insert(next)
    }
}

pub(crate) fn card_number(id: i64) -> Option<u64> {
    let sink = active()?;
    let mut pending = sink.pending.lock().ok()?;
    (!pending.closed).then(|| pending.number(id))
}

impl Default for Trace {
    fn default() -> Self {
        Self {
            recording: active()
                .map(|sink| std::sync::Arc::downgrade(&sink))
                .unwrap_or_default(),
            numbers: Numbers::default(),
        }
    }
}

impl Trace {
    pub(crate) fn new(card_id: i64) -> Self {
        let mut trace = Self::default();
        if let Some(sink) = trace.recording.upgrade()
            && let Ok(mut pending) = sink.pending.lock()
            && !pending.closed
        {
            pending.operations += 1;
            trace.numbers.card = Some(pending.number(card_id));
            trace.numbers.operation = Some(pending.operations);
        }
        trace
    }

    pub(crate) fn current() -> Self {
        CURRENT.try_with(Clone::clone).unwrap_or_default()
    }

    // A user can select a cached candidate after restarting the monitor.
    // That new action needs a new number, unlike a late network response.
    pub(crate) fn is_current(&self) -> bool {
        self.run(|| active().is_some_and(|s| s.pending.lock().is_ok_and(|p| !p.closed)))
    }

    pub(crate) fn candidate(&self, index: usize) -> Self {
        let mut trace = self.clone();
        trace.numbers.candidate = index.checked_add(1);
        trace
    }

    pub(crate) fn run<R>(&self, f: impl FnOnce() -> R) -> R {
        CURRENT.sync_scope(self.clone(), f)
    }

    pub(crate) async fn scope<F: Future>(&self, future: F) -> F::Output {
        CURRENT.scope(self.clone(), future).await
    }
}

pub(super) fn matches_recording(current: &Weak<Sink>) -> bool {
    CURRENT
        .try_with(|t| t.recording.ptr_eq(current))
        .unwrap_or(true)
}

pub(super) fn numbers() -> Numbers {
    CURRENT.try_with(|t| t.numbers).unwrap_or_default()
}

// One outcome per metadata HTTP attempt, even if a timeout cancels the future
// between receiving the headers and reading the response body.
pub(crate) struct LookupRequest {
    trace: Trace,
    provider: &'static str,
    stage: &'static str,
    started: Instant,
    status: AtomicU16,
}

impl LookupRequest {
    pub(crate) fn new(provider: &'static str, stage: &'static str) -> Self {
        Self {
            trace: Trace::current(),
            provider,
            stage,
            started: Instant::now(),
            status: AtomicU16::new(0),
        }
    }

    pub(crate) fn status(&self, status: u16) {
        self.status.store(status, Ordering::Relaxed);
    }

    pub(crate) fn report(&self, code: &'static str, http: Option<u16>) {
        let previous = self.status.swap(u16::MAX, Ordering::Relaxed);
        if previous == u16::MAX {
            return;
        }
        self.trace.run(|| {
            if let Some(sink) = active() {
                sink.push(
                    "lookup",
                    self.provider,
                    self.stage,
                    code,
                    http.or(Some(previous)),
                    Some(Detail::Request(self.started.elapsed().as_millis())),
                );
            }
        });
    }
}

impl Drop for LookupRequest {
    fn drop(&mut self) {
        self.report("cancelled", None);
    }
}
