//! Notifications are hints, not proof of deletion. Coalesce bursts and
//! recover lost events or detached drives on the next scheduled scan.
use super::Snapshot;
use notify::{EventKind, RecommendedWatcher, RecursiveMode, Watcher, event::ModifyKind};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Default)]
pub(super) struct Watch {
    active: Option<RecommendedWatcher>,
    roots: BTreeMap<PathBuf, bool>,
    dirty: Arc<AtomicBool>,
}

impl Watch {
    pub(super) fn changed(&self) -> bool {
        self.dirty.swap(false, Ordering::Relaxed)
    }

    pub(super) fn update(&mut self, data: &Snapshot) {
        let mut roots: BTreeMap<_, _> = data
            .folders
            .iter()
            .filter(|f| f.available)
            .map(|f| (f.path.clone(), f.recursive))
            .collect();
        // A retained download is watched after Del, but the parent directory
        // is not implicitly enrolled as a source of additional movies.
        for file in data
            .cards
            .iter()
            .flat_map(|c| &c.files)
            .filter(|f| f.available)
        {
            if let Some(dir) = file.path.parent()
                && !data
                    .folders
                    .iter()
                    .any(|f| f.available && f.recursive && dir.starts_with(&f.path))
            {
                roots.entry(dir.to_owned()).or_insert(false);
            }
        }
        if roots == self.roots {
            return;
        }
        self.active = None;
        self.roots.clear();
        if roots.is_empty() {
            return;
        }
        let dirty = self.dirty.clone();
        let Ok(mut watcher) = RecommendedWatcher::new(
            move |res: notify::Result<notify::Event>| {
                // Continuous writes in a download directory would otherwise
                // rescan the entire collection for every received block.
                // Pending copies have their own timer, completed downloads
                // are announced by the queue and edits by the periodic scan.
                if matches!(res, Ok(e) if !e.need_rescan() && matches!(e.kind,
                    EventKind::Access(_) | EventKind::Modify(ModifyKind::Data(_) | ModifyKind::Metadata(_) | ModifyKind::Any)))
                {
                    return;
                }
                dirty.store(true, Ordering::Relaxed);
            },
            notify::Config::default().with_follow_symlinks(false),
        ) else {
            return;
        };
        for (dir, recursive) in roots {
            let mode = if recursive {
                RecursiveMode::Recursive
            } else {
                RecursiveMode::NonRecursive
            };
            if watcher.watch(&dir, mode).is_ok() {
                self.roots.insert(dir, recursive);
            }
        }
        self.active = Some(watcher);
    }
}
