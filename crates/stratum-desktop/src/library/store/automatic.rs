//! Durable automatic lookup decisions. Older v2 clients can still read
//! the original settings, attempt columns and reasons.
use std::collections::HashMap;

use anyhow::Result;
use rusqlite::{Connection, Transaction, params};

use super::Store;
use crate::library::{AttemptReason, Movie, Provider};

// Bump only when the set of title/year queries changes. A client upgrade
// alone must not trigger another lookup for a known movie.
const TITLE_SEARCH_VERSION: i64 = 1;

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
         CREATE TABLE IF NOT EXISTS extended_provider (
             id INTEGER PRIMARY KEY CHECK(id=1),
             provider TEXT NOT NULL
         ) STRICT;
         CREATE TRIGGER IF NOT EXISTS reset_extended_provider
         AFTER UPDATE OF provider ON settings BEGIN DELETE FROM extended_provider; END;
         CREATE TABLE IF NOT EXISTS search_pauses (
             provider TEXT PRIMARY KEY,
             wait_until INTEGER NOT NULL
         ) STRICT, WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS title_search_version (
             id INTEGER PRIMARY KEY CHECK(id=1),
             version INTEGER NOT NULL
         ) STRICT;
         CREATE TABLE IF NOT EXISTS automatic_attempts (
             card INTEGER NOT NULL REFERENCES movies(id) ON DELETE CASCADE,
             provider TEXT NOT NULL,
             poster_only INTEGER NOT NULL CHECK(poster_only IN (0,1)),
             wait_until INTEGER,
             cache_until INTEGER,
             reason TEXT NOT NULL,
             PRIMARY KEY (provider,card,poster_only)
         ) STRICT, WITHOUT ROWID;
         CREATE INDEX IF NOT EXISTS attempts_by_card ON automatic_attempts(card);",
    )?;
    // Older v2 builds encoded a transient per-item error as Empty with a
    // wait_until. Keep that representation distinct from a cached miss.
    let has_ttl: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('automatic_attempts') WHERE name='cache_until')",
        [],
        |r| r.get(0),
    )?;
    if !has_ttl {
        tx.execute_batch("ALTER TABLE automatic_attempts ADD COLUMN cache_until INTEGER;")?;
        // A v2 outage used to be attached only to the requesting card.
        // Keep its deadline even if that file disappears after the upgrade.
        for source in [Provider::Tmdb, Provider::Kinopoisk, Provider::Wikimedia] {
            tx.execute(
                "INSERT INTO search_pauses(provider,wait_until)
                 SELECT ?1,max(wait_until) FROM automatic_attempts
                 WHERE provider=?2 AND poster_only=0 AND wait_until IS NOT NULL AND reason=?3
                 GROUP BY provider
                 ON CONFLICT(provider) DO UPDATE SET wait_until=excluded.wait_until
                 WHERE wait_until<excluded.wait_until",
                params![
                    serde_json::to_string(&source)?,
                    source.tag(),
                    serde_json::to_string(&AttemptReason::Unavailable)?
                ],
            )?;
        }
    }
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
    if (first_upgrade != 0 || !has_ttl) && !new_catalog {
        tx.execute(
            "DELETE FROM automatic_attempts
             WHERE (provider=?1 OR ?4) AND poster_only=0 AND wait_until IS NULL
               AND cache_until IS NULL AND reason IN (?2,?3)
               AND EXISTS (SELECT 1 FROM movies
                           WHERE id=automatic_attempts.card AND manual=0
                             AND ((details IS NULL AND external_id IS NULL) OR
                                  (?4 AND json_valid(details)
                                   AND trim(json_extract(details,'$.overview_ru'))=''
                                   AND trim(json_extract(details,'$.overview_en'))='')))
               AND NOT EXISTS (SELECT 1 FROM files
                               WHERE files.card=automatic_attempts.card AND private<>0)",
            params![
                Provider::Wikimedia.tag(),
                serde_json::to_string(&AttemptReason::Empty)?,
                serde_json::to_string(&AttemptReason::Uncertain)?,
                !has_ttl,
            ],
        )?;
    }
    let queries_changed = tx.execute(
        "INSERT INTO title_search_version(id,version) VALUES(1,?1)
         ON CONFLICT(id) DO UPDATE SET version=excluded.version WHERE version<excluded.version",
        [TITLE_SEARCH_VERSION],
    )?;
    if queries_changed != 0 && !new_catalog {
        tx.execute(
            "DELETE FROM automatic_attempts
             WHERE poster_only=0 AND wait_until IS NULL AND reason IN (?1,?2)
               AND EXISTS (SELECT 1 FROM movies WHERE id=automatic_attempts.card AND manual=0
                           AND details IS NULL AND external_id IS NULL)
               AND NOT EXISTS (SELECT 1 FROM files
                               WHERE files.card=automatic_attempts.card AND private<>0)",
            params![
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
        "INSERT INTO automatic_attempts (card,provider,poster_only,wait_until,cache_until,reason)
         SELECT ?1,provider,poster_only,wait_until,cache_until,reason FROM automatic_attempts WHERE card=?2
         ON CONFLICT(provider,card,poster_only) DO NOTHING",
        params![keep, drop],
    )?;
    Ok(())
}

// A direct ID can succeed even when a title search failed. Do not remove
// service backoff, per-item failures, saved metadata or poster decisions.
pub(super) fn new_ids(
    tx: &Transaction<'_>,
    card: i64,
    previous: Option<&Movie>,
    movie: &Movie,
) -> Result<()> {
    for source in [
        Provider::Kinopoisk,
        Provider::Tmdb,
        Provider::Poiskkino,
        Provider::Fanart,
    ] {
        if movie.direct_lookup(source) && !previous.is_some_and(|m| m.direct_lookup(source)) {
            clear_misses(tx, card, Some(source))?;
        }
    }
    Ok(())
}

pub(super) fn clear_misses(
    tx: &Transaction<'_>,
    card: i64,
    source: Option<Provider>,
) -> Result<()> {
    tx.execute(
        "DELETE FROM automatic_attempts WHERE card=?1 AND (?2 IS NULL OR provider=?2)
         AND poster_only=0 AND wait_until IS NULL AND reason IN (?3,?4)
         AND EXISTS (SELECT 1 FROM movies WHERE id=?1 AND manual=0
                     AND (?2 IS NOT NULL OR (details IS NULL AND external_id IS NULL)))
         AND NOT EXISTS (SELECT 1 FROM files WHERE card=?1 AND private<>0)",
        params![
            card,
            source.map(Provider::tag),
            serde_json::to_string(&AttemptReason::Empty)?,
            serde_json::to_string(&AttemptReason::Uncertain)?
        ],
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
        let extended = matches!(
            provider,
            Provider::Mixed | Provider::Poiskkino | Provider::Fanart
        );
        let legacy = if extended { Provider::Local } else { provider };
        tx.execute(
            "UPDATE settings SET provider=?1 WHERE provider<>?1",
            [serde_json::to_string(&legacy)?],
        )?;
        if extended {
            tx.execute(
                "INSERT INTO extended_provider(id,provider) VALUES(1,?1)
                 ON CONFLICT(id) DO UPDATE SET provider=excluded.provider WHERE provider<>excluded.provider",
                [serde_json::to_string(&provider)?],
            )?;
        } else {
            tx.execute("DELETE FROM extended_provider", [])?;
        }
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

    // A server's Retry-After also applies to the next card, even if the
    // original request succeeded or its card has since been deleted.
    pub(in crate::library) fn pause_search(
        &self,
        provider: Provider,
        wait_until: i64,
    ) -> Result<()> {
        if matches!(provider, Provider::Local | Provider::Mixed) {
            return Ok(());
        }
        self.db.execute(
            "INSERT INTO search_pauses(provider,wait_until) VALUES(?1,?2)
             ON CONFLICT(provider) DO UPDATE SET wait_until=excluded.wait_until
             WHERE wait_until<excluded.wait_until",
            params![serde_json::to_string(&provider)?, wait_until],
        )?;
        Ok(())
    }

    pub(in crate::library) fn search_pauses(&self, now: i64) -> Result<HashMap<Provider, i64>> {
        let mut query = self
            .db
            .prepare_cached("SELECT provider,wait_until FROM search_pauses WHERE wait_until>?1")?;
        let mut rows = query.query([now])?;
        let mut pauses = HashMap::new();
        while let Some(row) = rows.next()? {
            pauses.insert(
                serde_json::from_str(&row.get::<_, String>(0)?)?,
                row.get(1)?,
            );
        }
        Ok(pauses)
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
             WHERE provider=?1 AND (wait_until IS NULL OR wait_until>?2)
               AND (wait_until IS NOT NULL OR cache_until IS NULL OR cache_until>?2)",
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
        // per-card pause. Plain empty search results have a separate TTL.
        let (wait_until, cache_until) = match reason {
            AttemptReason::ItemError | AttemptReason::Unavailable => (wait_until, None),
            _ => (None, wait_until),
        };
        let stored_reason = if reason == AttemptReason::ItemError {
            debug_assert!(wait_until.is_some());
            AttemptReason::Empty
        } else {
            reason
        };
        // A late HTTP response must not recreate state for a deleted card.
        self.db
            .prepare_cached(
                "INSERT INTO automatic_attempts (card,provider,poster_only,wait_until,cache_until,reason)
                 SELECT id,?2,?3,?4,?5,?6 FROM movies WHERE id=?1
                 ON CONFLICT(provider,card,poster_only) DO UPDATE SET
                   wait_until=excluded.wait_until, cache_until=excluded.cache_until, reason=excluded.reason
                 WHERE wait_until IS NOT excluded.wait_until OR cache_until IS NOT excluded.cache_until
                   OR reason<>excluded.reason",
            )?
            .execute(params![
                id,
                provider.tag(),
                poster_only,
                wait_until,
                cache_until,
                serde_json::to_string(&stored_reason)?
            ])?;
        Ok(())
    }
}
