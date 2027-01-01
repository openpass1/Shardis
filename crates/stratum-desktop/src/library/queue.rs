//! The engine thread only compares cheap, immutable references. Walking all
//! files in a torrent and any disk access belong on the catalog thread.
use std::{path::PathBuf, sync::Arc};

use shardis::{
    engine::{Engine, Phase},
    files,
    metainfo::Meta,
};
use stratum_core::Entry;

use super::{Event, Port, QueueFile, Request, Sender, scan, text, worker};

#[derive(Clone)]
pub(super) struct Selection {
    entry: Entry,
    meta: Option<Arc<Meta>>,
    ready: bool,
}

impl PartialEq for Selection {
    fn eq(&self, rhs: &Self) -> bool {
        self.ready == rhs.ready
            && self.meta.as_ref().map(Arc::as_ptr) == rhs.meta.as_ref().map(Arc::as_ptr)
            && std::ptr::eq(self.entry.torrent(), rhs.entry.torrent())
    }
}

fn selection(engine: &Engine, entry: &Entry) -> Selection {
    let key = &entry.torrent().key;
    let meta = engine.meta.get(key).cloned();
    let ready = entry.complete()
        && entry.repair_file().is_none()
        && !engine.entry_needs_recheck(entry)
        && !engine.checking(key)
        && entry.run_id().is_none_or(|run| {
            engine
                .snapshot(run)
                .is_some_and(|s| s.phase != Phase::Checking)
        })
        && engine
            .audit(key)
            .is_none_or(|r| r.missing.is_empty() && r.mismatched.is_empty());
    Selection {
        entry: entry.clone(),
        meta,
        ready,
    }
}

pub(super) fn expand(items: &[Selection]) -> (Vec<QueueFile>, Vec<PathBuf>) {
    let mut result = Vec::new();
    let mut private_roots = Vec::new();
    for item in items {
        let torrent = item.entry.torrent();
        let Ok(dir) = files::output(torrent) else {
            continue;
        };
        let Some(meta) = &item.meta else {
            // Until the cached torrent can be read, privacy is unknown.
            private_roots.push(dir.to_owned());
            continue;
        };
        // A per-torrent directory is named by Meta::folder_name. It can
        // disappear along with the video (including on Shift+Del). Check
        // existence relative to its parent, never enumerate that parent.
        let root = if torrent.original.is_none() && dir.ends_with(meta.folder_name()) {
            dir.parent().unwrap_or(dir)
        } else {
            dir
        };
        for (index, file) in meta.files.iter().enumerate() {
            let name = torrent
                .original
                .as_ref()
                .and_then(|o| o.files.get(index))
                .unwrap_or(&file.name);
            if !scan::is_video(name.as_ref()) {
                continue;
            }
            let path = dir.join(name.replace('/', std::path::MAIN_SEPARATOR_STR));
            result.push(QueueFile {
                root: root.to_owned(),
                path,
                size: file.size,
                original: torrent.original.is_some(),
                private: meta.private,
                ready: item.ready && files::selected(&torrent.files, file.id),
            });
        }
    }
    (result, private_roots)
}

#[derive(Default)]
pub(crate) struct Feed {
    tx: Option<Sender<Request>>,
    last: Option<Vec<Selection>>,
    done: Option<tokio::sync::oneshot::Receiver<()>>,
}

impl Feed {
    pub(crate) fn start(port: Option<Port>, profile: PathBuf) -> Self {
        let Some(port) = port else {
            return Self::default();
        };
        let tx = port.input.clone();
        let events = port.events.clone();
        let runtime = tokio::runtime::Handle::current();
        let (end, done) = tokio::sync::oneshot::channel();
        let thread = std::thread::Builder::new()
            .name("library".into())
            .spawn(move || {
                worker::run(profile, port, runtime);
                let _ = end.send(());
            });
        if thread.is_err() {
            let _ = events.send(Event::Status(
                text(
                    "Не удалось запустить медиатеку",
                    "Could not start the media library",
                )
                .into(),
            ));
            return Self::default();
        }
        Self {
            tx: Some(tx),
            last: None,
            done: Some(done),
        }
    }

    pub(crate) fn refresh(&mut self, engine: &Engine) {
        let Some(tx) = &self.tx else { return };
        let current = engine
            .queue
            .entries()
            .iter()
            .map(|entry| selection(engine, entry))
            .collect::<Vec<_>>();
        if self.last.as_ref() != Some(&current) {
            let _ = tx.send(Request::Queue(current.clone()));
            self.last = Some(current);
        }
    }

    pub(crate) fn stop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Request::Stop);
        }
    }

    pub(crate) async fn finish(&mut self) {
        if let Some(done) = self.done.take() {
            // A disconnected network drive must not hold up client shutdown.
            let _ = tokio::time::timeout(std::time::Duration::from_secs(2), done).await;
        }
    }
}

impl Drop for Feed {
    fn drop(&mut self) {
        self.stop();
    }
}
