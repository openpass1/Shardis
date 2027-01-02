use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::{Path, PathBuf},
    time::{Duration, Instant, UNIX_EPOCH},
};

use crate::monitor::media::FileStats;
use anyhow::Result;
use rusqlite::params;

use super::{PendingCopy, Root, Stamp, Store, key};
use crate::library::{
    QueueFile,
    scan::{self, Status, Video},
};

#[derive(Clone, PartialEq, Eq)]
struct Record {
    // NULL in SQLite for a known incomplete video in a monitored folder.
    // Retain its identity across Del without creating a searchable card.
    card: Option<i64>,
    path: PathBuf,
    title: String,
    year: Option<i32>,
    stamp: Stamp,
    // A non-null root is also the persistent download association after Del.
    download_root: Option<PathBuf>,
    private: bool,
    available: bool,
}

impl Record {
    fn unavailable(&self, downloads: bool, private: bool) -> Self {
        let mut held = self.clone();
        held.available = false;
        if !downloads {
            held.download_root = None;
        }
        held.private |= private;
        held
    }

    fn group(&self) -> Option<(String, i32)> {
        let year = self.year?;
        let title = self.title.trim();
        (!title.is_empty()).then(|| (title.to_lowercase().replace('ё', "е"), year))
    }
}

type Index = BTreeMap<String, Record>;

// An incomplete selection wins over an overlapping completed selection.
// In particular, a preallocated file may already have the final length.
fn queue_paths(
    files: &[QueueFile],
    stats: &mut FileStats,
    downloads: bool,
    found: &Found,
) -> HashMap<String, QueueFile> {
    let mut result = HashMap::<String, QueueFile>::new();
    let mut checks = shardis::files::OriginalChecks::default();
    for file in files.iter().filter(|f| scan::is_video(&f.path)) {
        let name = key(&file.path);
        if !downloads && !found.covered(&name) {
            continue;
        }
        stats.videos += 1;
        let mut file = file.clone();
        if !file.ready {
            stats.pending += 1;
        } else if file.original {
            file.ready = file
                .proof
                .as_ref()
                .is_some_and(|stamp| stamp.matches(&file.path, &mut checks));
            if file.ready {
                stats.originals_verified += 1;
            } else {
                stats.originals_unverified += 1;
            }
        }
        result
            .entry(name)
            .and_modify(|q| {
                q.private |= file.private;
                q.ready &= file.ready && q.size == file.size;
            })
            .or_insert(file);
    }
    result
}

#[derive(Default)]
struct Found {
    files: BTreeMap<String, Video>,
    inaccessible: HashSet<PathBuf>,
    roots: Vec<Root>,
}

impl Found {
    fn covered(&self, name: &str) -> bool {
        self.roots.iter().any(|root| root.covers(name))
    }

    fn inaccessible(&self, name: &str) -> bool {
        Path::new(name)
            .ancestors()
            .any(|part| self.inaccessible.contains(part))
    }

    fn probe(&mut self, name: &str, path: &Path, root: &Path) {
        if self.files.contains_key(name) || self.inaccessible(name) {
            return;
        }
        let status = if root.is_absolute() && path.starts_with(root) {
            scan::probe_under(path, root)
        } else {
            scan::probe(path)
        };
        match status {
            Status::Present(file) => {
                self.files.insert(name.into(), file);
            }
            Status::Missing => (),
            Status::Inaccessible => {
                self.inaccessible.insert(PathBuf::from(name));
            }
        }
    }
}

impl Store {
    pub(in crate::library) fn pending(&self) -> bool {
        !self.waiting.is_empty()
    }

    fn index(&self) -> Result<Index> {
        let mut query = self.db.prepare("SELECT * FROM files")?;
        Ok(query
            .query_map([], |r| {
                Ok((
                    r.get("name")?,
                    Record {
                        card: r.get("card")?,
                        path: PathBuf::from(r.get::<_, String>("path")?),
                        title: r.get("title")?,
                        year: r.get("year")?,
                        stamp: Stamp::read(r)?,
                        download_root: r
                            .get::<_, Option<String>>("download_root")?
                            .map(PathBuf::from),
                        private: r.get("private")?,
                        available: r.get("available")?,
                    },
                ))
            })?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub(in crate::library) fn sync(&mut self, files: &[QueueFile]) -> Result<()> {
        self.file_stats = FileStats::default();
        let (downloads, _) = self.settings()?;
        let old = self.index()?;
        let folders = self.folders()?;
        if !downloads && folders.is_empty() {
            self.waiting.clear();
            return self.save(&old, Index::new(), vec![]);
        }
        let mut found = Found::default();
        let mut changes = vec![];
        for folder in folders {
            let scan = scan::walk(&folder.path, folder.recursive);
            // A single unreadable child has its own status. The folder
            // itself may still contain readable videos in other subtrees.
            let available = !scan.inaccessible.contains(&folder.path);
            if folder.available != available {
                changes.push((folder.id, available));
            }
            found.roots.push(Root::of(&folder));
            found
                .inaccessible
                .extend(scan.inaccessible.iter().map(|p| PathBuf::from(key(p))));
            for video in scan.files {
                if video.path.to_str().is_some() {
                    found.files.insert(key(&video.path), video);
                }
            }
        }
        let queue = queue_paths(files, &mut self.file_stats, downloads, &found);
        if downloads {
            for (name, q) in &queue {
                if q.ready {
                    found.probe(name, &q.path, &q.root);
                    match found.files.get(name) {
                        None if found.inaccessible(name) => self.file_stats.inaccessible += 1,
                        None => self.file_stats.missing += 1,
                        Some(f) if f.size != q.size => self.file_stats.size_mismatch += 1,
                        _ => (),
                    }
                }
            }
            // Del leaves a single monitored path. Never scan its parent or
            // turn an unavailable drive into a batch of confirmed deletions.
            for (name, record) in &old {
                if let Some(root) = &record.download_root
                    && !found.covered(name)
                    && queue.get(name).is_none_or(|q| !q.ready)
                {
                    found.probe(name, &record.path, root);
                }
            }
        }
        let next = self.reconcile(&old, found, &queue, downloads);
        self.save(&old, next, changes)
    }

    fn reconcile(
        &mut self,
        old: &Index,
        mut found: Found,
        queue: &HashMap<String, QueueFile>,
        downloads: bool,
    ) -> Index {
        let mut next = Index::new();
        let mut moved = HashMap::new();
        for (name, record) in old {
            if found.files.contains_key(name) {
                continue;
            }
            if found.inaccessible(name) {
                if found.covered(name) || (downloads && record.download_root.is_some()) {
                    let private =
                        self.restricted(name) || queue.get(name).is_some_and(|q| q.private);
                    next.insert(name.clone(), record.unavailable(downloads, private));
                }
            } else if let Some(identity) = &record.stamp.identity {
                moved.insert(identity, record);
            }
        }
        let mut waiting = HashMap::new();
        let now = Instant::now();
        let recent = UNIX_EPOCH.elapsed().unwrap_or_default().as_millis() as i64 - 10_000;
        for (name, file) in std::mem::take(&mut found.files) {
            let stamp = Stamp::of(&file);
            let same = old
                .get(&name)
                .filter(|r| r.stamp.same_file(&stamp))
                .or_else(|| stamp.identity.as_ref().and_then(|id| moved.remove(id)));
            // Touching a file's mtime alone must not undo a manual choice.
            // Pending downloads keep their exclusion even as they grow.
            let prior = same.filter(|r| r.card.is_none() || r.stamp.size == stamp.size);
            let task = queue.get(&name);
            let pending = self
                .waiting
                .get(&name)
                .filter(|p| p.stamp.same_file(&stamp));
            let private = self.restricted(&name)
                || pending.is_some_and(|p| p.private)
                || task.is_some_and(|q| q.private)
                || same.is_some_and(|r| r.private);
            if let Some(record) = same
                && record.card.is_some()
                && task.is_some_and(|q| !q.ready)
                && ((downloads && record.download_root.is_some()) || found.covered(&name))
            {
                // A recheck or repair can temporarily change the file size.
                // Retain the last confirmed stamp and the manual binding.
                let mut held = record.unavailable(downloads, private);
                held.path = file.path;
                next.insert(name, held);
                continue;
            }
            let download_root = if downloads {
                task.filter(|q| q.ready && q.size == file.size)
                    .map(|q| q.root.clone())
                    .or_else(|| prior.and_then(|r| r.download_root.clone()))
            } else {
                None
            };
            if download_root.is_none() && !found.covered(&name) {
                continue;
            }
            let blocked = match task {
                Some(q) => !q.ready || q.size != file.size,
                None => prior.is_some_and(|r| r.card.is_none()),
            };
            // Externally copied videos with a recent or changing timestamp
            // must have the same size, time and file ID at a second poll.
            if task.is_none()
                && prior.is_none()
                && (stamp.modified >= recent || self.waiting.contains_key(&name))
            {
                let since = pending
                    .filter(|p| p.stamp == stamp)
                    .map_or(now, |p| p.since);
                if now.duration_since(since) < Duration::from_secs(2) {
                    waiting.insert(
                        name,
                        PendingCopy {
                            stamp,
                            since,
                            private,
                        },
                    );
                    continue;
                }
            }
            next.insert(
                name,
                Record {
                    card: prior.and_then(|r| r.card),
                    path: file.path,
                    title: file.title,
                    year: file.year,
                    stamp,
                    download_root,
                    private,
                    available: !blocked,
                },
            );
        }
        self.waiting = waiting;
        next
    }

    // Apply just the diff. A no-op scan leaves both SQLite and the API
    // revision tokens unchanged. File moves and last-copy deletion are atomic.
    fn save(&mut self, old: &Index, next: Index, changes: Vec<(i64, bool)>) -> Result<()> {
        if changes.is_empty() && *old == next {
            return Ok(());
        }
        let tx = self.db.transaction()?;
        for (id, available) in changes {
            tx.execute(
                "UPDATE folders SET available=?1 WHERE id=?2",
                params![available, id],
            )?;
        }
        let mut touched = HashSet::<i64>::new();
        let mut groups = HashMap::new();
        for record in next.values() {
            if let (Some(id), Some(group)) = (record.card, record.group()) {
                groups.insert(group, id);
            }
        }
        let mut previous_titles = HashMap::new();
        for (name, record) in old {
            if record.available
                && let Some(id) = record.card
            {
                previous_titles
                    .entry(id)
                    .or_insert((&record.title, record.year));
            }
            if !next.contains_key(name) {
                tx.prepare_cached("DELETE FROM files WHERE name=?1")?
                    .execute([name])?;
                touched.extend(record.card);
            }
        }
        let mut renamed = Vec::new();
        for (name, mut record) in next {
            // The first available path supplies the lookup title in snapshot().
            if record.available
                && let Some(id) = record.card
                && let Some((title, year)) = previous_titles.remove(&id)
                && (year != record.year
                    || (title != &record.title && !scan::same_title(title, &record.title)))
            {
                renamed.push(id);
            }
            if let Some(previous) = old.get(&name) {
                if previous == &record {
                    continue;
                }
                touched.extend(previous.card);
            }
            if record.card.is_none() && record.available {
                let group = record.group();
                if let Some(id) = group.as_ref().and_then(|k| groups.get(k)) {
                    record.card = Some(*id);
                } else {
                    tx.prepare_cached("INSERT INTO movies DEFAULT VALUES")?
                        .execute([])?;
                    let id = tx.last_insert_rowid();
                    record.card = Some(id);
                    if let Some(group) = group {
                        groups.insert(group, id);
                    }
                }
            }
            touched.extend(record.card);
            tx.prepare_cached(
                "INSERT OR REPLACE INTO files
                 (name,path,card,title,year,size,modified,identity,download_root,private,available)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            )?
            .execute(params![
                name,
                record.path.to_string_lossy(),
                record.card,
                record.title,
                record.year,
                i64::try_from(record.stamp.size)?,
                record.stamp.modified,
                record.stamp.identity,
                record.download_root.as_deref().map(Path::to_string_lossy),
                record.private,
                record.available,
            ])?;
        }
        for id in renamed {
            super::automatic::clear_misses(&tx, id, None)?;
        }
        for id in touched {
            tx.prepare_cached(
                "DELETE FROM movies WHERE id=?1 AND NOT EXISTS (SELECT 1 FROM files WHERE card=?1)",
            )?
            .execute([id])?;
            tx.prepare_cached("UPDATE movies SET revision=revision+1 WHERE id=?1")?
                .execute([id])?;
        }
        tx.commit()?;
        Ok(())
    }
}
