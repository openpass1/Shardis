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
    pub(super) fn automatic_enabled(&self) -> Result<bool> {
        Ok(self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM automatic_settings WHERE id=1 AND enabled=1)",
            [],
            |r| r.get(0),
        )?)
    }

    pub(in crate::library) fn configure(
        &mut self,
        provider: Provider,
        automatic: bool,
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
            "SELECT card,poster_only,reason FROM automatic_attempts
             WHERE provider=?1 AND (wait_until IS NULL OR wait_until>?2)",
        )?;
        let mut rows = query.query(params![provider.tag(), now])?;
        let mut result = HashMap::new();
        while let Some(row) = rows.next()? {
            let reason: String = row.get(2)?;
            result.insert((row.get(0)?, row.get(1)?), serde_json::from_str(&reason)?);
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
                serde_json::to_string(&reason)?
            ])?;
        Ok(())
    }
}
