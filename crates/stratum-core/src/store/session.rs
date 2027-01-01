//! SQLite markers are an additional gate on old proofs. They never authorize
//! content on their own. Keep the existing profile schema readable by 1.0.1.
use super::*;
use crate::SessionOutcome;
use rusqlite::Transaction;

pub(crate) struct Recovery {
    pub outcome: SessionOutcome,
    pub writers: HashSet<String>,
    ready: HashSet<String>,
}

impl Recovery {
    pub(super) fn begin(tx: &Transaction<'_>, state: &State) -> Result<Self, Error> {
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS queue_session (
                id INTEGER PRIMARY KEY CHECK(id = 1),
                session INTEGER NOT NULL,
                outcome TEXT NOT NULL CHECK(outcome IN ('running','clean','failed'))
             ) STRICT;
             CREATE TABLE IF NOT EXISTS queue_task_state (
                key TEXT PRIMARY KEY,
                session INTEGER NOT NULL,
                writing INTEGER NOT NULL CHECK(writing IN (0,1)),
                map_ready INTEGER NOT NULL CHECK(map_ready IN (0,1) AND writing + map_ready <= 1)
             ) STRICT;",
        )?;
        let previous = state.session - 1;
        let outcome = tx
            .query_row(
                "SELECT outcome FROM queue_session WHERE id = 1 AND session = ?1",
                [previous],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        let mut recovery = Self {
            outcome: match outcome.as_deref() {
                Some("clean") => SessionOutcome::Clean,
                Some("failed") => SessionOutcome::Failed,
                Some(_) => SessionOutcome::Interrupted,
                None => SessionOutcome::Untracked,
            },
            writers: HashSet::new(),
            ready: HashSet::new(),
        };
        if recovery.outcome != SessionOutcome::Untracked {
            let mut query = tx.prepare(
                "SELECT key, writing, map_ready FROM queue_task_state WHERE session = ?1",
            )?;
            let mut rows = query.query([previous])?;
            while let Some(row) = rows.next()? {
                if row.get::<_, bool>(1)? {
                    recovery.writers.insert(row.get(0)?);
                } else if row.get::<_, bool>(2)? {
                    recovery.ready.insert(row.get(0)?);
                }
            }
        }
        tx.execute(
            "INSERT OR REPLACE INTO queue_session VALUES (1, ?1, 'running')",
            [state.session],
        )?;
        tx.execute("DELETE FROM queue_task_state", [])?;
        let mut add = tx.prepare("INSERT INTO queue_task_state VALUES (?1, ?2, 0, 0)")?;
        for entry in &state.entries {
            add.execute(params![entry.torrent().key, state.session])?;
        }
        Ok(recovery)
    }

    pub(super) fn eligible(&self, key: &str) -> bool {
        self.outcome == SessionOutcome::Untracked || self.ready.contains(key)
    }

    pub(super) fn clean_or_legacy(&self) -> bool {
        matches!(
            self.outcome,
            SessionOutcome::Clean | SessionOutcome::Untracked
        )
    }
}

/// A scheduler tick can launch a transfer without changing any durable job
/// fields. The marker must commit even then, before returning Effect::Start.
pub(super) fn start_writers(
    tx: &Transaction<'_>,
    old: &State,
    next: &State,
    writers: &[&str],
) -> Result<(), Error> {
    if old.entries.len() != next.entries.len() {
        let before: HashSet<_> = old.entries.iter().map(|e| &e.torrent().key).collect();
        let after: HashSet<_> = next.entries.iter().map(|e| &e.torrent().key).collect();
        for key in after.difference(&before) {
            tx.execute(
                "INSERT INTO queue_task_state VALUES (?1, ?2, 0, 0)",
                params![key, next.session],
            )?;
        }
        for key in before.difference(&after) {
            tx.execute("DELETE FROM queue_task_state WHERE key = ?1", [key])?;
            tx.execute(
                "DELETE FROM shardis_checkpoints WHERE key IN (?1, ?2)",
                params![format!("seed/v1/{key}"), format!("seed/v1/import/v1/{key}")],
            )?;
        }
    }
    for key in writers {
        set_task(tx, next.session, key, true, false)?;
    }
    Ok(())
}

pub(super) fn set_task(
    tx: &Transaction<'_>,
    session: i64,
    key: &str,
    writing: bool,
    ready: bool,
) -> Result<(), Error> {
    let count = tx.execute(
        "UPDATE queue_task_state SET writing = ?3, map_ready = ?4 WHERE key = ?1 AND session = ?2",
        params![key, session, writing, ready],
    )?;
    if count != 1 {
        return Err(Error::Invalid("missing session task"));
    }
    Ok(())
}

impl Store {
    pub fn ensure_open(&self) -> Result<(), Error> {
        if self.closed {
            return Err(Error::Invalid("session is closed"));
        }
        Ok(())
    }

    pub fn finish_session(
        &mut self,
        old: &State,
        next: &State,
        checkpoints: &Checkpoints,
        clean: bool,
    ) -> Result<HashSet<String>, Error> {
        let tx = self.db.transaction()?;
        write_changes(&tx, old, next)?;
        start_writers(&tx, old, next, &[])?;
        let mut saved = HashSet::new();
        if clean {
            tx.execute("DELETE FROM shardis_checkpoints", [])?;
            let mut write = tx.prepare(
                "INSERT INTO shardis_checkpoints (key, session, data) VALUES (?1, ?2, ?3)",
            )?;
            let mut remaining = MAX_TOTAL;
            for entry in &next.entries {
                let key = entry.checkpoint_key();
                let mut ready = false;
                if next.settings.engine == EngineKind::Shardis
                    && let Some(data) = checkpoints.get(&key)
                    && data.len() <= remaining.min(MAX_CHECKPOINT)
                    && entry.repair_file().is_none()
                {
                    write.execute(params![key, next.session, data])?;
                    remaining -= data.len();
                    saved.insert(key);
                    ready = true;
                }
                set_task(&tx, next.session, &entry.torrent().key, false, ready)?;
            }
        }
        let count = tx.execute(
            "UPDATE queue_session SET outcome = ?2 WHERE id = 1 AND session = ?1 AND outcome = 'running'",
            params![next.session, if clean { "clean" } else { "failed" }],
        )?;
        if count != 1 {
            return Err(Error::Invalid("session marker changed"));
        }
        tx.commit()?;
        self.closed = true;
        Ok(saved)
    }
}
