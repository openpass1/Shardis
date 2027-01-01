//! One row per queue position. The serialized data contains durable intent,
//! never a worker handle or an in-flight stop. A single statement checkpoints
//! progress; priority changes and settings changes commit as one unit.

use std::{
    collections::{HashMap, HashSet},
    path::Path,
    time::Duration,
};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::{EngineKind, Entry, Error, Intent, Job, Settings, scheduler::State};

const SCHEMA: i64 = 1;
// Older clients ignore unknown JSON fields. Keep them out of profiles
// that could otherwise reopen an original as an ordinary download.
const WITH_ORIGINALS: i64 = 2;
const MAX_CHECKPOINT: usize = 4 * 1024 * 1024;
const MAX_TOTAL: usize = 32 * 1024 * 1024;
type Checkpoints = HashMap<String, Vec<u8>>;

pub(crate) struct Store(Connection);

impl Store {
    pub fn open(path: &Path) -> Result<(Self, State, Checkpoints), Error> {
        let mut db = Connection::open(path)?;
        // A second scheduler must not start transfers in this profile.
        db.busy_timeout(Duration::ZERO)?;
        db.pragma_update(None, "locking_mode", "EXCLUSIVE")?;
        db.pragma_update(None, "journal_mode", "WAL")?;
        db.pragma_update(None, "synchronous", "FULL")?;

        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: i64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
        match version {
            0 => {
                tx.execute_batch(
                    "CREATE TABLE profile (
                         id INTEGER PRIMARY KEY CHECK (id = 1),
                         session INTEGER NOT NULL,
                         settings TEXT NOT NULL
                     ) STRICT;
                     CREATE TABLE queue (
                         position INTEGER PRIMARY KEY,
                         job TEXT NOT NULL
                     ) STRICT;",
                )?;
                tx.execute(
                    "INSERT INTO profile VALUES (1, 0, ?1)",
                    [serde_json::to_string(&Settings::default())?],
                )?;
                tx.pragma_update(None, "user_version", SCHEMA)?;
            }
            SCHEMA | WITH_ORIGINALS => (),
            _ => return Err(Error::Schema(version)),
        }
        let (session, json): (i64, String) = tx.query_row(
            "UPDATE profile SET session = session + 1 WHERE id = 1 RETURNING session, settings",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let settings: Settings = serde_json::from_str(&json)?;
        settings.validate()?;

        let mut entries = Vec::new();
        let mut reset = Vec::new();
        {
            let mut keys = HashSet::new();
            let mut query = tx.prepare("SELECT position, job FROM queue ORDER BY position")?;
            let mut rows = query.query([])?;
            while let Some(row) = rows.next()? {
                if row.get::<_, i64>(0)? != entries.len() as i64 {
                    return Err(Error::Invalid("inconsistent queue positions"));
                }
                let mut job: Job = serde_json::from_str(&row.get::<_, String>(1)?)?;
                job.torrent.validate()?;
                if job.torrent.original.is_some() {
                    if job.repair_file.is_some()
                        || job.repair_downloaded.is_some()
                        || matches!(job.intent, Intent::RetryAt(_))
                    {
                        return Err(Error::Invalid("original cannot be repaired or retried"));
                    }
                    let stop = !settings.can_seed_originals() && job.intent == Intent::Enabled;
                    if stop || job.complete || job.downloaded != 0 {
                        if stop {
                            job.intent = Intent::Stopped;
                        }
                        job.clear_verification();
                        reset.push(entries.len());
                    }
                }
                // Older profiles kept only the scoped count while repairing.
                // Do not count those bytes twice or infer a whole-torrent total.
                if job.repair_file.is_some() {
                    // A scoped attempt cannot authorize seeding on restart,
                    // even if an inconsistent profile marked it complete.
                    job.complete = false;
                    if job.repair_downloaded.is_none() {
                        job.repair_downloaded = Some(std::mem::take(&mut job.downloaded));
                    }
                } else {
                    job.repair_downloaded = None;
                }
                if !keys.insert(job.torrent.key.clone()) {
                    return Err(Error::Duplicate);
                }
                if job.complete && matches!(job.intent, Intent::RetryAt(_)) {
                    return Err(Error::Invalid(
                        "completed task cannot wait for download retry",
                    ));
                }
                entries.push(Entry {
                    job,
                    run: None,
                    forced: false,
                });
            }
        }
        if (version == WITH_ORIGINALS) != entries.iter().any(Entry::is_original) {
            return Err(Error::Invalid("inconsistent read-only profile version"));
        }
        // Persist revoked intent as part of opening the session. Re-enabling
        // seeding later must not revive an Enabled row left on disk.
        for index in reset {
            tx.execute(
                "UPDATE queue SET job = ?1 WHERE position = ?2",
                params![serde_json::to_string(&entries[index].job)?, index as i64],
            )?;
        }
        let state = State {
            settings,
            entries,
            session,
            sequence: 0,
        };
        // Consume snapshots in the same commit that allocates the session.
        // A crash may leave proofs from finalized seeds, never a bitmap
        // for bytes that were still being downloaded when the writer died.
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS shardis_checkpoints (
                 key TEXT PRIMARY KEY,
                 session INTEGER NOT NULL,
                 data BLOB NOT NULL
             ) STRICT;",
        )?;
        let mut checkpoints = Checkpoints::new();
        if state.settings.engine == EngineKind::Shardis && session > 1 {
            // Look up known keys only. SQLite can check a BLOB's length
            // without materializing its contents in memory.
            let mut read = tx.prepare(
                "SELECT data FROM shardis_checkpoints
                 WHERE key = ?1 AND session = ?2 AND typeof(data) = 'blob' AND length(data) <= ?3",
            )?;
            let mut remaining = MAX_TOTAL;
            for entry in &state.entries {
                let imported;
                let key = if entry.is_original() {
                    imported = crate::Queue::import_checkpoint_key(&entry.torrent().key);
                    &imported
                } else {
                    &entry.torrent().key
                };
                let mut lookup = |key: &str| {
                    let args = params![key, session - 1, remaining.min(MAX_CHECKPOINT) as i64];
                    read.query_row(args, |r| r.get::<_, Vec<u8>>(0)).optional()
                };
                let mut data = lookup(key)?;
                // Never use a seed proof for a later download/repair with
                // the same hash. The adapter also checks the binding,
                // selection, file identities and individual revisions.
                if data.is_none()
                    && (entry.complete() || entry.is_original())
                    && !entry.needs_verification()
                    && entry.repair_file().is_none()
                {
                    data = lookup(&format!("seed/v1/{key}"))?;
                }
                if let Some(data) = data {
                    remaining -= data.len();
                    checkpoints.insert(key.clone(), data);
                }
            }
        }
        tx.execute("DELETE FROM shardis_checkpoints", [])?;
        tx.commit()?;
        Ok((Self(db), state, checkpoints))
    }

    pub fn save_seed_proof(&mut self, session: i64, key: &str, data: &[u8]) -> Result<bool, Error> {
        if data.is_empty() || data.len() > MAX_CHECKPOINT {
            return Ok(false);
        }
        // One atomic statement, bounded by the same budget as a clean
        // shutdown. A failed refresh never authorizes an unchecked file.
        let written = self.0.prepare_cached(
            "INSERT OR REPLACE INTO shardis_checkpoints (key, session, data)
             SELECT ?1, ?2, ?3
             WHERE (SELECT COALESCE(SUM(length(data)), 0) FROM shardis_checkpoints WHERE key <> ?1) <= ?4",
        )?.execute(params![format!("seed/v1/{key}"), session, data, (MAX_TOTAL - data.len()) as i64])?;
        Ok(written == 1)
    }

    pub fn save_shardis_checkpoints(
        &mut self,
        state: &State,
        checkpoints: &Checkpoints,
    ) -> Result<(), Error> {
        let tx = self.0.transaction()?;
        tx.execute("DELETE FROM shardis_checkpoints", [])?;
        if state.settings.engine == EngineKind::Shardis {
            let mut write = tx.prepare(
                "INSERT INTO shardis_checkpoints (key, session, data) VALUES (?1, ?2, ?3)",
            )?;
            let mut remaining = MAX_TOTAL;
            for entry in &state.entries {
                let imported;
                let key = if entry.is_original() {
                    imported = crate::Queue::import_checkpoint_key(&entry.torrent().key);
                    &imported
                } else {
                    &entry.torrent().key
                };
                if let Some(data) = checkpoints.get(key)
                    && data.len() <= remaining.min(MAX_CHECKPOINT)
                {
                    write.execute(params![key, state.session, data])?;
                    remaining -= data.len();
                }
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn save_progress(&mut self, index: usize, job: &Job) -> Result<(), Error> {
        self.0
            .prepare_cached("UPDATE queue SET job = ?1 WHERE position = ?2")?
            .execute(params![serde_json::to_string(job)?, index as i64])?;
        Ok(())
    }

    pub fn save(&mut self, old: &State, next: &State) -> Result<(), Error> {
        let mut changed = next
            .entries
            .iter()
            .enumerate()
            .filter(|(index, entry)| {
                old.entries
                    .get(*index)
                    .is_none_or(|old| old.job != entry.job)
            })
            .peekable();
        let shrink = next.entries.len() < old.entries.len();
        if !shrink && next.settings == old.settings && changed.peek().is_none() {
            return Ok(());
        }
        let tx = self.0.transaction()?;
        if next.entries.len() != old.entries.len() {
            let originals = next.entries.iter().any(Entry::is_original);
            if originals != old.entries.iter().any(Entry::is_original) {
                let version = if originals { WITH_ORIGINALS } else { SCHEMA };
                tx.pragma_update(None, "user_version", version)?;
            }
        }
        if next.settings != old.settings {
            tx.execute(
                "UPDATE profile SET settings = ?1 WHERE id = 1",
                [serde_json::to_string(&next.settings)?],
            )?;
        }
        if shrink {
            tx.execute(
                "DELETE FROM queue WHERE position >= ?1",
                [next.entries.len() as i64],
            )?;
        }
        {
            let mut write = tx.prepare_cached(
                "INSERT INTO queue (position, job) VALUES (?1, ?2)
                 ON CONFLICT(position) DO UPDATE SET job = excluded.job",
            )?;
            for (index, entry) in changed {
                write.execute(params![index as i64, serde_json::to_string(&entry.job)?])?;
            }
        }
        tx.commit()?;
        Ok(())
    }
}
