//! Durable automatic lookup decisions. These tables extend catalog v2
//! without changing any columns or records read by the earlier client.
use std::collections::HashMap;

use anyhow::Result;
use rusqlite::{Connection, Transaction, params};

use super::Store;
use crate::library::{AttemptReason, Provider};

pub(super) fn initialize(db: &mut Connection, new_catalog: bool) -> Result<()> {
    let tx = db.transaction()?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS automatic_settings (
             id INTEGER PRIMARY KEY CHECK(id=1),
             enabled INTEGER NOT NULL CHECK(enabled IN (0,1))
         ) STRICT;
         CREATE TABLE IF NOT EXISTS wiki_settings (
             id INTEGER PRIMARY KEY CHECK(id=1),
             wiki_posters INTEGER NOT NULL CHECK(wiki_posters IN (0,1))
         ) STRICT;
         CREATE TABLE IF NOT EXISTS automatic_attempts (
             card INTEGER NOT NULL REFERENCES movies(id) ON DELETE CASCADE,
             provider TEXT NOT NULL,
             poster_only INTEGER NOT NULL CHECK(poster_only IN (0,1)),
             wait_until INTEGER,
             reason TEXT NOT NULL,
             PRIMARY KEY (provider,card,poster_only)
         ) STRICT, WITHOUT ROWID;
         CREATE INDEX IF NOT EXISTS attempts_by_card ON automatic_attempts(card);",
    )?;
    // Older builds never sent titles at startup. Wait for the first visit
    // to the library after upgrading before enabling background lookups.
    if new_catalog {
        enable_default(&tx)?;
    }
    // The opt-in row also marks the introduction of the revised Wiki search.
    // Retry only permanent misses. Preserve any backoff, including HTTP 429.
    let first_upgrade = tx.execute(
        "INSERT OR IGNORE INTO wiki_settings(id,wiki_posters) VALUES(1,0)",
        [],
    )?;
    if first_upgrade != 0 && !new_catalog {
        tx.execute(
            "DELETE FROM automatic_attempts
             WHERE provider=?1 AND poster_only=0 AND wait_until IS NULL AND reason IN (?2,?3)
               AND EXISTS (SELECT 1 FROM movies
                           WHERE id=automatic_attempts.card AND manual=0
                             AND details IS NULL AND external_id IS NULL)
               AND NOT EXISTS (SELECT 1 FROM files
                               WHERE files.card=automatic_attempts.card AND private<>0)",
            params![
                Provider::Wikimedia.tag(),
                serde_json::to_string(&AttemptReason::Empty)?,
                serde_json::to_string(&AttemptReason::Uncertain)?,
            ],
        )?;
    }
    tx.commit()?;
    Ok(())
}

pub(super) fn enable_default(db: &Connection) -> Result<()> {
    db.execute(
        "INSERT OR IGNORE INTO automatic_settings (id,enabled) VALUES (1,1)",
        [],
    )?;
    Ok(())
}

// Keep the survivor's decisions on conflicts. Deleting the other movie
// also deletes its remaining rows, in the same transaction as the file move.
pub(super) fn merge(tx: &Transaction<'_>, keep: i64, drop: i64) -> Result<()> {
    tx.execute(
        "INSERT INTO automatic_attempts (card,provider,poster_only,wait_until,reason)
         SELECT ?1,provider,poster_only,wait_until,reason FROM automatic_attempts WHERE card=?2
         ON CONFLICT(provider,card,poster_only) DO NOTHING",
        params![keep, drop],
    )?;
    Ok(())
}

impl Store {
    pub(super) fn automatic_settings(&self) -> Result<(bool, bool)> {
        Ok(self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM automatic_settings WHERE id=1 AND enabled=1),
                    EXISTS(SELECT 1 FROM wiki_settings WHERE id=1 AND wiki_posters=1)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?)
    }

    pub(in crate::library) fn configure(
        &mut self,
        provider: Provider,
        automatic: bool,
        wiki_posters: bool,
    ) -> Result<()> {
        let tx = self.db.transaction()?;
        tx.execute(
            "UPDATE settings SET provider=?1 WHERE provider<>?1",
            [serde_json::to_string(&provider)?],
        )?;
        tx.execute(
            "INSERT INTO automatic_settings(id,enabled) VALUES(1,?1)
             ON CONFLICT(id) DO UPDATE SET enabled=excluded.enabled WHERE enabled<>excluded.enabled",
            [automatic],
        )?;
        tx.execute(
            "UPDATE wiki_settings SET wiki_posters=?1 WHERE wiki_posters<>?1",
            [wiki_posters],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub(in crate::library) fn reset_search_failures(&self, provider: Provider) -> Result<()> {
        self.db.execute(
            "DELETE FROM automatic_attempts WHERE provider=?1 AND poster_only=0 AND wait_until IS NOT NULL",
            [provider.tag()],
        )?;
        Ok(())
    }

    // Load only decisions that still suppress a request. A NULL deadline
    // lasts until explicit replacement or removal of the last file.
    pub(in crate::library) fn completed_attempts(
        &self,
        provider: Provider,
        now: i64,
    ) -> Result<HashMap<(i64, bool), AttemptReason>> {
        let mut query = self.db.prepare_cached(
            "SELECT card,poster_only,reason,wait_until IS NOT NULL FROM automatic_attempts
             WHERE provider=?1 AND (wait_until IS NULL OR wait_until>?2)",
        )?;
        let mut rows = query.query(params![provider.tag(), now])?;
        let mut result = HashMap::new();
        while let Some(row) = rows.next()? {
            let mut reason: AttemptReason = serde_json::from_str(&row.get::<_, String>(2)?)?;
            if reason == AttemptReason::Empty && row.get::<_, bool>(3)? {
                reason = AttemptReason::ItemError;
            }
            result.insert((row.get(0)?, row.get(1)?), reason);
        }
        Ok(result)
    }

    pub(in crate::library) fn remember_attempt(
        &mut self,
        id: i64,
        provider: Provider,
        poster_only: bool,
        wait_until: Option<i64>,
        reason: AttemptReason,
    ) -> Result<()> {
        // The previous v2 client understands Empty with a deadline as a
        // per-card pause. Plain empty search results never have a deadline.
        let stored_reason = if reason == AttemptReason::ItemError {
            debug_assert!(wait_until.is_some());
            AttemptReason::Empty
        } else {
            reason
        };
        // A late HTTP response must not recreate state for a deleted card.
        self.db
            .prepare_cached(
                "INSERT INTO automatic_attempts (card,provider,poster_only,wait_until,reason)
                 SELECT id,?2,?3,?4,?5 FROM movies WHERE id=?1
                 ON CONFLICT(provider,card,poster_only) DO UPDATE SET
                   wait_until=excluded.wait_until, reason=excluded.reason
                 WHERE wait_until IS NOT excluded.wait_until OR reason<>excluded.reason",
            )?
            .execute(params![
                id,
                provider.tag(),
                poster_only,
                wait_until,
                serde_json::to_string(&stored_reason)?
            ])?;
        Ok(())
    }
}
