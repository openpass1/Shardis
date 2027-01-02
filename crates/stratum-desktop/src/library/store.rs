//! The library worker owns this connection. The queue database is never opened here.
mod automatic;
mod covers;
mod enrich;
mod identities;
mod reconcile;
#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::{Path, PathBuf},
    time::Instant,
};

use anyhow::{Result, ensure};
use rusqlite::{Connection, Row, params};

use super::{Card, CopyFile, Folder, Provider, Snapshot, scan};

fn valid_poster_key(key: &str) -> bool {
    key.strip_prefix("user:").is_some_and(|digest| {
        digest.len() == 64
            && digest
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    }) || super::provider::poster_source(key).is_some()
}

fn read_poster(row: &Row<'_>) -> rusqlite::Result<Option<String>> {
    Ok(row
        .get::<_, Option<String>>("custom_poster")?
        .filter(|s| valid_poster_key(s)))
}

fn read_card(row: &Row<'_>) -> Result<Card> {
    let details: Option<String> = row.get("details")?;
    Ok(Card {
        id: row.get("id")?,
        revision: row.get("revision")?,
        movie: details.as_deref().map(identities::decode).transpose()?,
        manual: row.get("manual")?,
        custom_poster: read_poster(row)?,
        ..Card::default()
    })
}

fn attach_file(card: &mut Card, row: &Row<'_>) -> Result<()> {
    if card.files.is_empty() {
        card.title = row.get("title")?;
        card.year = row.get("year")?;
    }
    card.private |= row.get::<_, bool>("private")?;
    card.files.push(CopyFile {
        path: PathBuf::from(row.get::<_, String>("path")?),
        size: read_size(row)?,
        available: row.get("available")?,
    });
    Ok(())
}

pub(super) struct Store {
    db: Connection,
    pub(super) file_stats: crate::monitor::media::FileStats,
    // The queue knows a destination but cannot currently load its metadata.
    private_roots: HashSet<PathBuf>,
    // A copy in progress has no persistent card until its stamp settles.
    waiting: HashMap<String, PendingCopy>,
}

struct PendingCopy {
    stamp: Stamp,
    since: Instant,
    private: bool,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct Stamp {
    size: u64,
    modified: i64,
    identity: Option<String>,
}

impl Stamp {
    fn of(file: &scan::Video) -> Self {
        Self {
            size: file.size,
            modified: file.modified,
            identity: file.identity.clone(),
        }
    }

    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            size: read_size(row)?,
            modified: row.get("modified")?,
            identity: row.get("identity")?,
        })
    }

    fn same_file(&self, current: &Self) -> bool {
        match (&self.identity, &current.identity) {
            (Some(old), Some(new)) => old == new,
            _ => self.modified == current.modified && self.size == current.size,
        }
    }
}

fn read_size(row: &Row<'_>) -> rusqlite::Result<u64> {
    let index = row.as_ref().column_index("size")?;
    let value: i64 = row.get(index)?;
    value
        .try_into()
        .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
}

// Keep the original spelling for display and opening in Explorer. A key, on
// the other hand, must agree for a path from .torrent and a path from read_dir.
fn key(path: &Path) -> String {
    let path = path.components().collect::<PathBuf>();
    let name = path.to_string_lossy();
    if cfg!(windows) {
        let upper = name.to_uppercase();
        // Windows file pickers may use extended drive or UNC paths, while
        // the torrent selection contains the ordinary spelling.
        if let Some(unc) = upper.strip_prefix(r"\\?\UNC\") {
            format!(r"\\{unc}")
        } else if let Some(disk) = upper.strip_prefix(r"\\?\")
            && disk.as_bytes().get(1) == Some(&b':')
        {
            disk.to_owned()
        } else {
            upper
        }
    } else {
        name.into_owned()
    }
}

struct Root {
    path: PathBuf,
    recursive: bool,
}

impl Root {
    fn of(folder: &Folder) -> Self {
        Self {
            path: key(&folder.path).into(),
            recursive: folder.recursive,
        }
    }

    fn covers(&self, name: &str) -> bool {
        let path = Path::new(name);
        if self.recursive {
            path.starts_with(&self.path)
        } else {
            path.parent() == Some(&self.path)
        }
    }
}

impl Store {
    pub(super) fn open(profile: &Path) -> Result<Self> {
        let mut db = Connection::open(profile.join("catalog.sqlite"))?;
        db.execute_batch(
            "PRAGMA foreign_keys=ON;
             PRAGMA trusted_schema=OFF;
             PRAGMA secure_delete=ON;",
        )?;
        let version: i64 = db.pragma_query_value(None, "user_version", |r| r.get(0))?;
        ensure!(
            matches!(version, 0..=2),
            crate::tr_format!(
                "Неподдерживаемая версия медиатеки",
                "Unsupported media library version"
            )
        );
        if version == 0 {
            let tx = db.transaction()?;
            // Never reuse a card ID. A late provider response can outlive
            // deletion of the last copy, Clear or a fresh import at that path.
            tx.execute_batch(
                "CREATE TABLE settings (
                     id INTEGER PRIMARY KEY CHECK(id=1),
                     downloads INTEGER NOT NULL,
                     provider TEXT NOT NULL,
                     import_on_open INTEGER NOT NULL DEFAULT 0
                 ) STRICT;
                 CREATE TABLE folders (
                     id INTEGER PRIMARY KEY AUTOINCREMENT,
                     name TEXT NOT NULL UNIQUE,
                     path TEXT NOT NULL,
                     recursive INTEGER NOT NULL,
                     available INTEGER NOT NULL DEFAULT 0
                 ) STRICT;
                 CREATE TABLE movies (
                     id INTEGER PRIMARY KEY AUTOINCREMENT,
                     revision INTEGER NOT NULL DEFAULT 0,
                     external_id TEXT UNIQUE,
                     details TEXT,
                     manual INTEGER NOT NULL DEFAULT 0,
                     updated INTEGER,
                     custom_poster TEXT
                 ) STRICT;
                 CREATE TABLE files (
                     name TEXT PRIMARY KEY,
                     path TEXT NOT NULL,
                     card INTEGER REFERENCES movies(id),
                     title TEXT NOT NULL,
                     year INTEGER,
                     size INTEGER NOT NULL CHECK(size>0),
                     modified INTEGER NOT NULL,
                     identity TEXT,
                     download_root TEXT,
                     private INTEGER NOT NULL,
                     available INTEGER NOT NULL
                 ) STRICT;
                 CREATE INDEX by_card ON files(card);
                 PRAGMA user_version=2;",
            )?;
            tx.execute(
                "INSERT INTO settings (id, downloads, provider, import_on_open)
                 VALUES (1, 0, ?1, 1)",
                [serde_json::to_string(&Provider::Wikimedia)?],
            )?;
            tx.commit()?;
        } else if version == 1 {
            // Version 1 stored no distinction between the initial false
            // value and an explicit opt-out. Preserve both settings as-is.
            let tx = db.transaction()?;
            tx.execute_batch(
                "ALTER TABLE settings ADD COLUMN import_on_open INTEGER NOT NULL DEFAULT 0;
                 ALTER TABLE movies ADD COLUMN custom_poster TEXT;
                 PRAGMA user_version=2;",
            )?;
            tx.commit()?;
        }
        automatic::initialize(&mut db, version == 0)?;
        identities::initialize(&mut db)?;
        Ok(Self {
            db,
            private_roots: HashSet::new(),
            file_stats: Default::default(),
            waiting: HashMap::new(),
        })
    }

    pub(super) fn private_roots(&mut self, paths: &[PathBuf]) {
        self.private_roots = paths.iter().map(|p| PathBuf::from(key(p))).collect();
    }

    fn restricted(&self, name: &str) -> bool {
        !self.private_roots.is_empty()
            && Path::new(name)
                .ancestors()
                .any(|p| self.private_roots.contains(p))
    }

    fn settings(&self) -> Result<(bool, Provider)> {
        let (downloads, provider): (bool, String) = self.db.query_row(
            "SELECT downloads, COALESCE((SELECT provider FROM extended_provider), provider)
             FROM settings",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        Ok((downloads, serde_json::from_str(&provider)?))
    }

    // The worker opens this database at startup, even when the user never
    // visits the library. Only a visit may consume the one-time import.
    pub(super) fn opened(&mut self) -> Result<bool> {
        automatic::enable_default(&self.db)?;
        let changed = self.db.execute(
            "UPDATE settings SET downloads=1, import_on_open=0 WHERE import_on_open=1",
            [],
        )?;
        Ok(changed != 0)
    }

    pub(super) fn downloads(&mut self, enabled: bool) -> Result<()> {
        self.db.execute(
            "UPDATE settings SET downloads=?1, import_on_open=0",
            [enabled],
        )?;
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn source(&mut self, provider: Provider) -> Result<()> {
        let (automatic, wiki_posters) = self.automatic_settings()?;
        self.configure(provider, automatic, wiki_posters)
    }

    pub(super) fn add_folder(&mut self, path: &Path, recursive: bool) -> Result<()> {
        ensure!(
            path.is_absolute() && path.to_str().is_some(),
            crate::i18n::text("Папка не указана")
        );
        self.db.execute(
            "INSERT INTO folders (name, path, recursive) VALUES (?1, ?2, ?3)
             ON CONFLICT(name) DO UPDATE SET recursive=excluded.recursive",
            params![key(path), path.to_string_lossy(), recursive],
        )?;
        Ok(())
    }

    pub(super) fn detach_folder(&mut self, id: i64) -> Result<()> {
        self.db.execute("DELETE FROM folders WHERE id=?1", [id])?;
        Ok(())
    }

    fn folders(&self) -> Result<Vec<Folder>> {
        let mut query = self
            .db
            .prepare("SELECT id, path, recursive, available FROM folders ORDER BY id")?;
        Ok(query
            .query_map([], |row| {
                Ok(Folder {
                    id: row.get(0)?,
                    path: PathBuf::from(row.get::<_, String>(1)?),
                    recursive: row.get(2)?,
                    available: row.get(3)?,
                    count: 0,
                })
            })?
            .collect::<rusqlite::Result<_>>()?)
    }

    // Both lookups use indexed equality predicates. Metadata commits do not
    // need to decode every other film or recount the folders in the library.
    pub(super) fn card(&self, id: i64) -> Result<Option<Card>> {
        let mut movies = self.db.prepare_cached(
            "SELECT id, revision, details, manual, custom_poster FROM movies WHERE id=?1",
        )?;
        let mut rows = movies.query([id])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let mut card = read_card(row)?;
        let mut files = self.db.prepare_cached(
            "SELECT path, title, year, size, available, private
             FROM files WHERE card=?1 ORDER BY available DESC, name",
        )?;
        let mut rows = files.query([id])?;
        while let Some(row) = rows.next()? {
            attach_file(&mut card, row)?;
        }
        Ok(Some(card))
    }

    pub(super) fn snapshot(&self) -> Result<Snapshot> {
        let (downloads, provider) = self.settings()?;
        let (automatic, wiki_posters) = self.automatic_settings()?;
        let mut folders = self.folders()?;
        let roots: Vec<_> = folders.iter().map(Root::of).collect();
        let mut cards = BTreeMap::new();
        let mut movies = self
            .db
            .prepare("SELECT id, revision, details, manual, custom_poster FROM movies")?;
        let mut rows = movies.query([])?;
        while let Some(row) = rows.next()? {
            let card = read_card(row)?;
            cards.insert(card.id, card);
        }
        let mut files = self.db.prepare(
            "SELECT name, path, card, title, year, size, available, private
             FROM files WHERE card IS NOT NULL ORDER BY available DESC, name",
        )?;
        let mut rows = files.query([])?;
        while let Some(row) = rows.next()? {
            let id: i64 = row.get(2)?;
            let Some(card) = cards.get_mut(&id) else {
                continue;
            };
            attach_file(card, row)?;
            let name: String = row.get(0)?;
            for (root, folder) in roots.iter().zip(&mut folders) {
                if root.covers(&name) {
                    folder.count += 1;
                }
            }
        }
        Ok(Snapshot {
            cards: cards.into_values().rev().collect(),
            folders,
            downloads,
            provider,
            automatic,
            wiki_posters,
            ..Snapshot::default()
        })
    }

    pub(super) fn still_present(&self, id: i64) -> Result<bool> {
        let mut query = self.db.prepare(
            "SELECT path, size, modified, identity FROM files WHERE card=?1 AND available",
        )?;
        let mut rows = query.query([id])?;
        while let Some(row) = rows.next()? {
            let path: String = row.get(0)?;
            if let scan::Status::Present(file) = scan::probe(Path::new(&path))
                && Stamp::of(&file) == Stamp::read(row)?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) fn set_poster(&mut self, id: i64, revision: i64, key: &str) -> Result<bool> {
        if !valid_poster_key(key) || !self.still_present(id)? {
            return Ok(false);
        }
        let changed = self.db.execute(
            "UPDATE movies SET custom_poster=?1, revision=revision+1
             WHERE id=?2 AND revision=?3",
            params![key, id, revision],
        )?;
        Ok(changed != 0)
    }

    pub(super) fn reset_poster(&mut self, id: i64, revision: i64) -> Result<bool> {
        if !self.still_present(id)? {
            return Ok(false);
        }
        Ok(self.db.execute(
            "UPDATE movies SET custom_poster=NULL, revision=revision+1
             WHERE id=?1 AND revision=?2 AND custom_poster IS NOT NULL",
            params![id, revision],
        )? != 0)
    }

    pub(super) fn clear(&mut self) -> Result<()> {
        self.file_stats = Default::default();
        let tx = self.db.transaction()?;
        tx.execute_batch(
            "DELETE FROM files;
             DELETE FROM movies;
             DELETE FROM folders;",
        )?;
        tx.execute(
            "UPDATE settings SET downloads=0, import_on_open=0, provider=?1",
            [serde_json::to_string(&Provider::Local)?],
        )?;
        tx.commit()?;
        self.waiting.clear();
        Ok(())
    }
}
