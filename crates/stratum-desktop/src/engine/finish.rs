//! Finalize files off the queue thread. Each Active owns at most one
//! outstanding snapshot, including time spent waiting for a disk slot.
use super::{Active, Backend, Engine, Meta, Phase, Running, Snapshot, TickMicros};
use crate::handles::Handles;
use anyhow::{Context, Result};
use std::{sync::Arc, time::Instant};
use tokio::sync::{Notify, Semaphore, oneshot};

pub(super) struct Pool {
    slots: Arc<Semaphore>,
    ready: Arc<Notify>,
}

impl Pool {
    pub(super) fn new(backend: &Backend) -> Self {
        let ready = match backend {
            Backend::Shardis(session) => session.ready_signal(),
            _ => Arc::new(Notify::new()),
        };
        Self {
            slots: Arc::new(Semaphore::new(4)),
            ready,
        }
    }
}

impl Engine {
    /// One queue consumer drains all Shardis Ready transitions and file results.
    pub fn finish_signal(&self) -> Arc<Notify> {
        self.finishes.ready.clone()
    }
}

struct Completed {
    snapshot: Snapshot,
    submitted: Instant,
    started: Instant,
    released: Instant,
    ended: Instant,
}

pub(super) struct Job(oneshot::Receiver<Result<Completed>>);

impl Pool {
    pub(super) fn submit(&self, handles: Handles, snapshot: Snapshot) -> Job {
        let submitted = Instant::now();
        let slots = self.slots.clone();
        let ready = self.ready.clone();
        let (send, receive) = oneshot::channel();
        tokio::spawn(async move {
            // Wait asynchronously, never occupy a blocking thread for a permit.
            let permit = slots.acquire_owned().await.expect("private semaphore");
            let result = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let started = Instant::now();
                handles.finish_verified(snapshot.finished, &snapshot.file_progress)?;
                let released = Instant::now();
                if snapshot.finished {
                    // A long final pass may have released early files while
                    // later ones were still being flushed.
                    handles.validate_released()?;
                }
                Ok(Completed {
                    snapshot,
                    submitted,
                    started,
                    released,
                    ended: Instant::now(),
                })
            })
            .await
            .context(crate::i18n::text("Сбой фоновой записи файлов"))
            .and_then(|result| result);
            // Publish first. A single wakeup can drain multiple finished jobs.
            let _ = send.send(result);
            ready.notify_one();
        });
        Job(receive)
    }
}

impl Active {
    // None means the worker is still running. Keep the last published
    // snapshot unchanged, including individual file readiness in the UI.
    pub(super) fn poll_finish(
        &mut self,
        measuring: &mut Option<TickMicros>,
    ) -> Option<Result<Option<Snapshot>>> {
        if let Some(reason) = &self.invalidated {
            return Some(Err(anyhow::anyhow!("{reason}")));
        }
        let Some(job) = &mut self.finishing else {
            return Some(Ok(None));
        };
        let result = match job.0.try_recv() {
            Ok(result) => result,
            Err(oneshot::error::TryRecvError::Empty) => return None,
            Err(oneshot::error::TryRecvError::Closed) => Err(anyhow::anyhow!(crate::i18n::text(
                "Потерян результат записи файлов"
            ))),
        };
        self.finishing = None;
        Some(match result {
            Ok(done) => {
                if let Some(t) = measuring {
                    t.finish_pickup += done.ended.elapsed().as_micros();
                    t.finish_dispatch += (done.started - done.submitted).as_micros();
                    t.finish_worker += (done.ended - done.started).as_micros();
                    if done.snapshot.finished {
                        t.final_passes += 1;
                        t.finish_recheck += (done.ended - done.released).as_micros();
                        if let Running::Shardis(task) = &self.handle
                            && let Some((verified, ready)) = task.finish_times()
                        {
                            t.finish_ready += (ready - verified).as_micros();
                            t.finish_submit += (done.submitted - ready).as_micros();
                        }
                    }
                }
                Ok(Some(done.snapshot))
            }
            Err(error) => {
                if let Some(t) = measuring {
                    t.finish_failures += 1;
                }
                self.invalidated = Some(format!("{error:#}"));
                Err(error)
            }
        })
    }

    pub(super) async fn drain_finish(&mut self) {
        if let Some(job) = &mut self.finishing {
            // Borrow until completion. If Stop is interrupted, the next
            // Stop or shutdown still owns the barrier and its diagnostic.
            let result = (&mut job.0)
                .await
                .context(crate::i18n::text("Потерян результат записи файлов"));
            if let Err(error) = result.and_then(|result| result) {
                self.invalidated = Some(format!("{error:#}"));
            }
            self.finishing = None;
            // Released files may postdate even the last Checking snapshot.
            // Force validation before saving anything on the Stop path.
            self.latest = None;
        }
    }
}

pub(super) fn covered(old: &Snapshot, new: &Snapshot) -> bool {
    old.phase == Phase::Live
        && !old.finished
        && new.phase != Phase::Checking
        && old.progress_bytes <= new.progress_bytes
        && old.file_progress.len() == new.file_progress.len()
        && old
            .file_progress
            .iter()
            .zip(&new.file_progress)
            .all(|(a, b)| a <= b)
}

// Use file IDs, not dense positions in Meta (v2 padding can leave gaps).
// A partial pass doesn't cover any files completed while it was running.
pub(super) fn needed(meta: &Meta, previous: Option<&Snapshot>, current: &Snapshot) -> bool {
    let previous = previous.filter(|s| s.phase != Phase::Checking);
    if current.finished {
        return !previous.is_some_and(|s| s.finished);
    }
    meta.files.iter().any(|file| {
        let i = file.id as usize;
        current.file_progress.get(i) == Some(&file.size)
            && previous.and_then(|s| s.file_progress.get(i)) != Some(&file.size)
    })
}

#[test]
fn partial_finishes_publish_only_the_monotonic_verified_subset() {
    use crate::metainfo::File;

    let meta = Meta {
        v1_layout: None,
        name: "test".into(),
        key: "test".into(),
        private: false,
        multi: true,
        trackers: vec![],
        files: [(0, 4), (2, 8), (3, 0)]
            .into_iter()
            .map(|(id, size)| File {
                id,
                size,
                name: format!("file-{id}"),
            })
            .collect(),
    };
    let mut first = Snapshot {
        phase: Phase::Live,
        finished: false,
        progress_bytes: 6,
        file_progress: vec![4, 8, 2, 0],
        download_bps: 0,
        upload_bps: 0,
        uploaded_bytes: 0,
        seeds: 0,
        peers: 0,
        discovered: 0,
        sources: None,
        peer_rows: None,
        totals: Default::default(),
    };
    let mut next = first.clone();
    assert!(needed(&meta, None, &first));
    next.file_progress[1] = 9; // padding
    assert!(!needed(&meta, Some(&first), &next));
    next.file_progress[2] = 8;
    next.progress_bytes = 12;
    assert!(needed(&meta, Some(&first), &next));
    assert!(covered(&first, &next));
    next.file_progress[0] = 3;
    assert!(!covered(&first, &next));
    next.file_progress[0] = 4;
    next.phase = Phase::Checking;
    assert!(!covered(&first, &next));
    first.phase = Phase::Checking;
    next.phase = Phase::Ready;
    assert!(!covered(&first, &next));
    next.finished = true;
    assert!(needed(&meta, Some(&first), &next));
    assert!(!needed(&meta, Some(&next), &next));
}
