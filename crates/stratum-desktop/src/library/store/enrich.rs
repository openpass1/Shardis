//! Apply a user selection or fill gaps in a verified movie without
//! overwriting its original provider, local poster or existing full texts.
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::{Store, automatic, identities, read_poster};
use crate::library::{Movie, Provider, RatingSource, provider};

fn fill(field: &mut String, candidate: &str) {
    if field.trim().is_empty() && !candidate.trim().is_empty() {
        candidate.clone_into(field);
    }
}

fn labels(values: &mut Vec<String>, extra: &[String]) {
    for label in extra {
        let label = label.trim();
        if !label.is_empty()
            && !values
                .iter()
                .any(|old| old.trim().to_lowercase() == label.to_lowercase())
        {
            values.push(label.to_owned());
        }
    }
}

fn poster(movie: &mut Movie, extra: &Movie) {
    let source = extra.poster_provider.unwrap_or(extra.provider);
    if movie.poster_url.is_empty() && provider::allowed_poster(source, &extra.poster_url) {
        movie.poster_url.clone_from(&extra.poster_url);
        movie.poster_provider = (source != movie.provider).then_some(source);
    }
}

fn supplement(movie: &mut Movie, extra: &Movie) {
    poster(movie, extra);
    if extra.provider == Provider::Fanart {
        return;
    }
    if movie.provider != Provider::Kinopoisk {
        fill(&mut movie.kp_id, extra.kinopoisk_id());
    }
    if movie.provider != Provider::Tmdb {
        fill(&mut movie.tmdb_id, extra.tmdb_id());
    }
    if movie.provider != Provider::Poiskkino {
        fill(&mut movie.poiskkino_id, extra.poiskkino_id());
    }
    if movie.provider != Provider::Wikimedia {
        fill(&mut movie.wiki_id, extra.wiki_id());
    }
    fill(&mut movie.imdb, &extra.imdb);
    fill(&mut movie.title_ru, &extra.title_ru);
    fill(&mut movie.title_en, &extra.title_en);
    fill(&mut movie.original, &extra.original);
    fill(&mut movie.wiki_ru, &extra.wiki_ru);
    fill(&mut movie.wiki_en, &extra.wiki_en);
    fill(&mut movie.age_rating, &extra.age_rating);
    movie.runtime = movie.runtime.or(extra.runtime);
    movie.year = movie.year.or(extra.year);
    labels(&mut movie.genres, &extra.genres);
    labels(&mut movie.countries, &extra.countries);

    if !extra.overview_ru.trim().is_empty()
        && (movie.overview_ru.trim().is_empty() || (movie.short_ru && !extra.short_ru))
    {
        movie.overview_ru.clone_from(&extra.overview_ru);
        movie.short_ru = extra.short_ru;
        movie.source_ru = Some(extra.source_ru.unwrap_or(extra.provider));
    }
    if !extra.overview_en.trim().is_empty()
        && (movie.overview_en.trim().is_empty() || (movie.short_en && !extra.short_en))
    {
        movie.overview_en.clone_from(&extra.overview_en);
        movie.short_en = extra.short_en;
        movie.source_en = Some(extra.source_en.unwrap_or(extra.provider));
    }
    ratings(movie, extra, false);
}

fn ratings(movie: &mut Movie, extra: &Movie, refresh: bool) {
    for rating in &extra.ratings {
        if rating.source == RatingSource::Nfo
            || !(1..=100).contains(&rating.tenths)
            || rating.votes == Some(0)
        {
            continue;
        }
        if let Some(old) = movie.ratings.iter_mut().find(|r| r.source == rating.source) {
            // Keep each score and its votes as a pair, never average scores.
            if refresh || old.votes.is_none() && rating.votes.is_some() {
                old.clone_from(rating);
            }
        } else {
            movie.ratings.push(rating.clone());
        }
    }
}

struct Existing {
    revision: i64,
    manual: bool,
    private: bool,
    movie: Option<Movie>,
    poster: Option<String>,
}

fn existing(db: &Connection, id: i64) -> Result<Option<Existing>> {
    let row = db
        .query_row(
            "SELECT revision,manual,details,custom_poster,
                EXISTS(SELECT 1 FROM files WHERE card=movies.id AND private<>0)
         FROM movies WHERE id=?1",
            [id],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get::<_, Option<String>>(2)?,
                    read_poster(r)?,
                    r.get(4)?,
                ))
            },
        )
        .optional()?;
    let Some((revision, manual, details, poster, private)) = row else {
        return Ok(None);
    };
    Ok(Some(Existing {
        revision,
        manual,
        private,
        movie: details.as_deref().map(identities::decode).transpose()?,
        poster,
    }))
}

fn move_files(tx: &Transaction<'_>, keep: i64, drop: i64, poster: Option<&str>) -> Result<()> {
    if let Some(key) = poster {
        tx.execute(
            "UPDATE movies SET custom_poster=?1 WHERE id=?2",
            params![key, keep],
        )?;
    }
    tx.execute(
        "UPDATE files SET card=?1 WHERE card=?2",
        params![keep, drop],
    )?;
    automatic::merge(tx, keep, drop)?;
    tx.execute("DELETE FROM movies WHERE id=?1", [drop])?;
    Ok(())
}

impl Store {
    // Called immediately after saving, on the same worker connection. An
    // automatic match may have transferred all files to an existing card.
    pub(in crate::library) fn merged_id(&self, id: i64, incoming: &Movie) -> Result<i64> {
        let kept: bool = self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM movies WHERE id=?1)",
            [id],
            |r| r.get(0),
        )?;
        if !kept {
            let matches = identities::matches(&self.db, id, incoming)?;
            if matches.len() == 1
                && let Some(&survivor) = matches.first()
            {
                return Ok(survivor);
            }
        }
        Ok(id)
    }

    // Invoked only for an explicit ratings check. The response may contain
    // fields from an updated API record; they must not alter this binding.
    pub(in crate::library) fn refresh_ratings(
        &mut self,
        id: i64,
        revision: i64,
        incoming: &Movie,
    ) -> Result<bool> {
        if !matches!(
            incoming.provider,
            Provider::Tmdb | Provider::Kinopoisk | Provider::Poiskkino
        ) {
            return Ok(false);
        }
        self.update_verified(id, revision, incoming, |movie, _| {
            let previous = movie.ratings.clone();
            ratings(movie, incoming, true);
            movie.ratings != previous
        })
    }

    // The worker has decoded and cached the replacement by this point.
    // Compare against the original provider URL, including derived KP links.
    pub(in crate::library) fn replace_failed_cover(
        &mut self,
        id: i64,
        revision: i64,
        incoming: &Movie,
        failed_url: &str,
    ) -> Result<bool> {
        if incoming.provider != Provider::Fanart
            || failed_url.is_empty()
            || failed_url == incoming.poster_url
            || !provider::allowed_poster(Provider::Fanart, &incoming.poster_url)
        {
            return Ok(false);
        }
        self.update_verified(id, revision, incoming, |movie, custom| {
            if custom {
                return false;
            }
            provider::restore_poster(movie);
            if movie.poster_url.is_empty() {
                movie.poster_url = provider::linked_kp_url(movie).unwrap_or_default();
            }
            if movie.poster_url != failed_url || provider::poster_source(failed_url).is_none() {
                return false;
            }
            movie.cached_poster =
                std::mem::replace(&mut movie.poster_url, incoming.poster_url.clone());
            movie.poster_provider = Some(Provider::Fanart);
            true
        })
    }

    fn update_verified(
        &mut self,
        id: i64,
        revision: i64,
        incoming: &Movie,
        update: impl FnOnce(&mut Movie, bool) -> bool,
    ) -> Result<bool> {
        if self.settings()?.1 != Provider::Mixed || !self.automatic_settings()?.0 {
            return Ok(false);
        }
        let Some(current) = existing(&self.db, id)? else {
            return Ok(false);
        };
        let Some(mut movie) = current.movie else {
            return Ok(false);
        };
        if current.revision != revision
            || current.manual
            || current.private
            || movie.provider == Provider::Local
            || !identities::direct(&movie, incoming)
            || !self.still_present(id)?
        {
            return Ok(false);
        }
        if !update(&mut movie, current.poster.is_some()) {
            return Ok(false);
        }
        let tx = self.db.transaction()?;
        if tx.execute(
            "UPDATE movies SET details=?1,revision=revision+1,updated=unixepoch()
             WHERE id=?2 AND revision=?3 AND manual=0",
            params![identities::encode(&movie)?, id, revision],
        )? == 0
        {
            return Ok(false);
        }
        identities::index(&tx, id, &movie)?;
        tx.commit()?;
        Ok(true)
    }

    pub(in crate::library) fn enrich(
        &mut self,
        id: i64,
        revision: i64,
        incoming: &Movie,
    ) -> Result<bool> {
        self.save_movie(id, revision, incoming, false, true)
    }

    pub(in crate::library) fn apply(
        &mut self,
        id: i64,
        revision: i64,
        incoming: &Movie,
        manual: bool,
    ) -> Result<bool> {
        self.save_movie(id, revision, incoming, manual, false)
    }

    fn save_movie(
        &mut self,
        id: i64,
        revision: i64,
        incoming: &Movie,
        manual: bool,
        enrich: bool,
    ) -> Result<bool> {
        let source = incoming.provider;
        if matches!(source, Provider::Local | Provider::Mixed)
            || !identities::consistent(incoming)
            || (source != Provider::Fanart && incoming.id.is_empty())
            || (source == Provider::Fanart && !enrich)
        {
            return Ok(false);
        }
        let selected = self.settings()?.1;
        if !manual && selected != Provider::Mixed && selected != source {
            return Ok(false);
        }
        let Some(current) = existing(&self.db, id)? else {
            return Ok(false);
        };
        if current.revision != revision
            || (!manual && (current.manual || current.private))
            || !self.still_present(id)?
        {
            return Ok(false);
        }
        let previous = current.movie.as_ref();
        let mut movie = incoming.clone();
        if source == Provider::Fanart
            && !previous.is_some_and(|old| identities::direct(old, incoming))
        {
            return Ok(false);
        }
        if let Some(old) = previous {
            if enrich {
                if old.provider == Provider::Local || !identities::compatible(old, incoming, true) {
                    return Ok(false);
                }
                movie = old.clone();
                supplement(&mut movie, incoming);
                if &movie == old {
                    return Ok(false);
                }
            } else if identities::compatible(old, incoming, false) {
                supplement(&mut movie, old);
                if old.provider != source && incoming.poster_url.is_empty() {
                    // This is a replacement, not a request to contact the
                    // previously selected service for a missing image.
                    movie.cached_poster = if !movie.poster_url.is_empty() {
                        std::mem::take(&mut movie.poster_url)
                    } else {
                        provider::linked_kp_url(old).unwrap_or_else(|| old.cached_poster.clone())
                    };
                    movie.poster_provider = None;
                }
            } else if !manual {
                return Ok(false);
            }
        }

        let tx = self.db.transaction()?;
        let matches = identities::matches(&tx, id, &movie)?;
        // A bridge between multiple existing records needs manual review.
        if matches.len() > 1 {
            return Ok(false);
        }
        let mut keep = id;
        let mut before = current.movie;
        if let Some(other_id) = matches.first().copied() {
            let Some(other) = existing(&tx, other_id)? else {
                return Ok(false);
            };
            let Some(old) = other.movie.as_ref() else {
                return Ok(false);
            };
            // Never use an ID learned solely from a title/year match to
            // join two previously identified films with unrelated IDs.
            if !manual
                && before.as_ref().is_some_and(|known| {
                    !identities::compatible(known, incoming, false)
                        && !identities::compatible(known, old, false)
                })
            {
                return Ok(false);
            }
            let same_primary = old.provider == movie.provider && old.id == movie.id;
            // Do not collapse distinct hand-picked films on the strength
            // of a secondary reference returned by one provider.
            if !manual || !other.manual || same_primary {
                if !identities::compatible(old, &movie, false) || other.private != current.private {
                    return Ok(false);
                }
                if manual {
                    supplement(&mut movie, old);
                    move_files(
                        &tx,
                        id,
                        other_id,
                        current.poster.or(other.poster).as_deref(),
                    )?;
                } else {
                    keep = other_id;
                    move_files(&tx, keep, id, other.poster.or(current.poster).as_deref())?;
                    if other.manual {
                        tx.execute("UPDATE movies SET revision=revision+1 WHERE id=?1", [keep])?;
                        tx.commit()?;
                        return Ok(true);
                    }
                    let mut merged = old.clone();
                    supplement(&mut merged, &movie);
                    movie = merged;
                    before = other.movie;
                }
            }
        }
        let external_id = serde_json::to_string(&(movie.provider, &movie.id))?;
        tx.execute(
            "UPDATE movies SET revision=revision+1, external_id=?1, details=?2, manual=?3,
             updated=unixepoch() WHERE id=?4",
            params![external_id, identities::encode(&movie)?, manual, keep],
        )?;
        identities::index(&tx, keep, &movie)?;
        automatic::new_ids(&tx, keep, before.as_ref(), &movie)?;
        tx.commit()?;
        Ok(true)
    }
}
