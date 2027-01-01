//! Query allocations for the current overview only. Keep at most one
//! outstanding scan, including when the user rapidly changes selection.
use shardis::{
    files::{Space, estimate},
    metainfo::Meta,
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use stratum_core::Torrent;
use tokio::sync::oneshot::{self, error::TryRecvError};

#[derive(Default)]
pub(super) struct Capacity {
    selected: Option<(Torrent, Instant)>,
    pending: Option<oneshot::Receiver<Option<Space>>>,
    latest: Option<Space>,
}

impl Capacity {
    pub(super) fn summary(&mut self, t: &Torrent, meta: &Arc<Meta>) -> Option<String> {
        let changed = self.selected.as_ref().is_none_or(|(other, _)| t != other);
        if let Some(task) = &mut self.pending {
            match task.try_recv() {
                Err(TryRecvError::Empty) => {}
                result => {
                    self.latest = result.ok().flatten();
                    self.pending = None;
                }
            }
        }
        let stale = self
            .selected
            .as_ref()
            .is_some_and(|(_, at)| at.elapsed() >= Duration::from_secs(15));
        if self.pending.is_none() && (changed || stale) {
            let runtime = tokio::runtime::Handle::try_current().ok()?;
            if changed {
                self.latest = None;
            }
            self.selected = Some((t.clone(), Instant::now()));
            let (send, receive) = oneshot::channel();
            self.pending = Some(receive);
            let meta = meta.clone();
            let torrent = t.clone();
            runtime.spawn_blocking(move || {
                let _ = send.send(estimate(&torrent, &meta).ok());
            });
        } else if changed {
            return None;
        }
        let usage = self.latest?;
        let data = super::bytes(usage.data);
        let profile = super::bytes(usage.profile);
        let free = super::bytes(usage.data_free);
        Some(if usage.same_volume {
            crate::tr_format!(
                "Ещё нужно для данных {data}, для профиля {profile}. На общем диске свободно {free}",
                "Additional space needed for data {data}, profile {profile}. Free on shared drive {free}"
            )
        } else {
            let available = super::bytes(usage.profile_free);
            crate::tr_format!(
                "Данные · нужно ещё {data}, свободно {free}\nПрофиль · нужно ещё {profile}, свободно {available}",
                "Data · need {data} more, {free} free\nProfile · need {profile} more, {available} free"
            )
        })
    }
}
