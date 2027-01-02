//! Indexed external movie IDs. Equal numbers from different catalogues
//! are unrelated. Older v2 clients can still write their original details.
use std::collections::BTreeSet;

use anyhow::Result;
use rusqlite::{Connection, Transaction, params};

use crate::library::{Movie, Provider, scan, valid_imdb, valid_number};

pub(super) fn initialize(db: &mut Connection) -> Result<()> {
    let tx = db.transaction()?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS movie_ids (
             source TEXT NOT NULL,
             value TEXT NOT NULL,
             card INTEGER NOT NULL REFERENCES movies(id) ON DELETE CASCADE,
             PRIMARY KEY (source,value,card)
         ) STRICT, WITHOUT ROWID;
         CREATE INDEX IF NOT EXISTS movie_ids_by_card ON movie_ids(card);
         CREATE TRIGGER IF NOT EXISTS invalidate_movie_ids
         AFTER UPDATE OF details ON movies BEGIN
             DELETE FROM movie_ids WHERE card=NEW.id;
         END;",
    )?;
    // Populate missing links once, including cards edited by an older build.
    // Do not merge any cards merely because the database was opened.
    // Avoid keeping a second copy of every plot in memory when upgrading
    // a large catalog. Only a bounded page is held while its IDs are indexed.
    let mut after = 0;
    loop {
        let missing = tx
            .prepare_cached(
                "SELECT id,details FROM movies WHERE id>?1 AND details IS NOT NULL AND NOT EXISTS
                 (SELECT 1 FROM movie_ids WHERE card=movies.id) ORDER BY id LIMIT 128",
            )?
            .query_map([after], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if missing.is_empty() {
            break;
        }
        for (id, details) in missing {
            index(&tx, id, &decode(&details)?)?;
            after = id;
        }
    }
    tx.commit()?;
    Ok(())
}

// A pre-Poiskkino client rejects unknown variants of Movie.provider, but
// ignores additional fields. Local keeps that client from querying a
// different service with a Poiskkino ID.
pub(super) fn encode(movie: &Movie) -> Result<String> {
    if movie.provider != Provider::Poiskkino {
        return Ok(serde_json::to_string(movie)?);
    }
    let mut value = serde_json::to_value(movie)?;
    value["provider"] = serde_json::to_value(Provider::Local)?;
    value["catalog_provider"] = serde_json::to_value(movie.provider)?;
    Ok(serde_json::to_string(&value)?)
}

pub(super) fn decode(details: &str) -> Result<Movie> {
    let mut movie: Movie = serde_json::from_str(details)?;
    if movie.provider == Provider::Local {
        let value: serde_json::Value = serde_json::from_str(details)?;
        if value["catalog_provider"] == serde_json::to_value(Provider::Poiskkino)? {
            movie.provider = Provider::Poiskkino;
        }
    }
    if !movie.poster_alternatives.is_empty() {
        super::covers::clean(&mut movie);
    }
    Ok(movie)
}

fn ids(movie: &Movie) -> [(&'static str, &str); 5] {
    [
        ("imdb", &movie.imdb),
        ("kinopoisk", movie.kinopoisk_id()),
        ("tmdb", movie.tmdb_id()),
        ("wikimedia", movie.wiki_id()),
        ("poiskkino", movie.poiskkino_id()),
    ]
}

fn valid(source: &str, value: &str) -> bool {
    match source {
        "imdb" => valid_imdb(value),
        "wikimedia" => value.strip_prefix('Q').is_some_and(valid_number),
        _ => valid_number(value),
    }
}

pub(super) fn index(tx: &Transaction<'_>, id: i64, movie: &Movie) -> Result<()> {
    let mut insert =
        tx.prepare_cached("INSERT INTO movie_ids(source,value,card) VALUES(?1,?2,?3)")?;
    for (source, value) in ids(movie) {
        if valid(source, value) {
            insert.execute(params![source, value, id])?;
        }
    }
    Ok(())
}

pub(super) fn matches(db: &Connection, id: i64, movie: &Movie) -> Result<BTreeSet<i64>> {
    let mut cards = BTreeSet::new();
    let mut query =
        db.prepare_cached("SELECT card FROM movie_ids WHERE source=?1 AND value=?2 AND card<>?3")?;
    for (source, value) in ids(movie) {
        if valid(source, value) {
            for other in query.query_map(params![source, value, id], |r| r.get::<_, i64>(0))? {
                cards.insert(other?);
            }
        }
    }
    Ok(cards)
}

fn titles(movie: &Movie) -> [&str; 3] {
    [&movie.title_ru, &movie.title_en, &movie.original]
}

// A provider's own ID may be repeated among its cross-references.
// Check both representations before the primary-ID accessors mask a conflict.
pub(super) fn consistent(movie: &Movie) -> bool {
    let alias = match movie.provider {
        Provider::Tmdb => &movie.tmdb_id,
        Provider::Kinopoisk => &movie.kp_id,
        Provider::Wikimedia => &movie.wiki_id,
        Provider::Poiskkino => &movie.poiskkino_id,
        _ => return true,
    };
    alias.is_empty() || alias == &movie.id
}

// A response to a direct lookup must echo an identifier that can actually
// be used at the requested service. A shared, unrelated ID is insufficient.
pub(super) fn direct(old: &Movie, response: &Movie) -> bool {
    let tmdb = valid_number(old.tmdb_id()) && old.tmdb_id() == response.tmdb_id();
    let imdb = valid_imdb(&old.imdb) && old.imdb == response.imdb;
    let matched = match response.provider {
        Provider::Kinopoisk => {
            valid_number(old.kinopoisk_id()) && old.kinopoisk_id() == response.kinopoisk_id()
        }
        Provider::Tmdb | Provider::Fanart => tmdb || imdb,
        Provider::Poiskkino => {
            tmdb || imdb
                || (valid_number(old.poiskkino_id())
                    && old.poiskkino_id() == response.poiskkino_id())
        }
        _ => false,
    };
    matched && compatible(old, response, false)
}

// A title is sufficient only for supplementing a single card after the
// worker confirmed one unique match. Joining files always needs an ID.
pub(super) fn compatible(left: &Movie, right: &Movie, allow_title: bool) -> bool {
    if !consistent(left) || !consistent(right) {
        return false;
    }
    let mut linked = false;
    for ((source, a), (_, b)) in ids(left).into_iter().zip(ids(right)) {
        if !a.is_empty() && !b.is_empty() {
            if a != b {
                return false;
            }
            linked |= valid(source, a);
        }
    }
    let mut parts = titles(left)
        .into_iter()
        .chain(titles(right))
        .flat_map(scan::part_numbers);
    if let Some(first) = parts.next()
        && parts.any(|part| part != first)
    {
        return false;
    }
    if linked {
        return left
            .year
            .zip(right.year)
            .is_none_or(|(a, b)| a.abs_diff(b) <= 1);
    }
    allow_title
        && left.year.is_some()
        && left.year == right.year
        && titles(left)
            .iter()
            .any(|a| titles(right).iter().any(|b| scan::same_title(a, b)))
}
