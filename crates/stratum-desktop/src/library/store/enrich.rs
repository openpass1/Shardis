//! Apply a user selection or fill gaps in a verified movie without
//! overwriting its original provider, local poster or existing full texts.
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::{Store, automatic, covers, identities, read_poster};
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

fn supplement(movie: &mut Movie, extra: &Movie) {
    covers::supplement(movie, extra);
    if extra.provider == Provider::Fanart {
        covers::clean(movie);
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
    covers::clean(movie);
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

enum Save<'a> {
    Automatic,
    Enrich,
    Selection(Option<&'a str>),
}

impl Store {
    // Candidate lists can contain multiple films with the same title and
    // year. Joining two results requires a real shared external identifier.
    pub(in crate::library) fn same_movie(a: &Movie, b: &Movie) -> bool {
        !matches!(a.provider, Provider::Local | Provider::Mixed)
            && !matches!(b.provider, Provider::Local | Provider::Mixed)
            && a.year.zip(b.year).is_none_or(|(left, right)| left == right)
            && identities::compatible(a, b, false)
    }

    pub(in crate::library) fn compose(primary: &Movie, extra: &Movie) -> Option<Movie> {
        if primary.provider == Provider::Fanart || !Self::same_movie(primary, extra) {
            return None;
        }
        let mut movie = primary.clone();
        supplement(&mut movie, extra);
        Some(movie)
    }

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
        self.update_verified(id, revision, incoming, false, |movie, _| {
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
        self.update_verified(id, revision, incoming, true, |movie, custom| {
            !custom && covers::replace(movie, incoming, failed_url)
        })
    }

    fn update_verified(
        &mut self,
        id: i64,
        revision: i64,
        incoming: &Movie,
        cover: bool,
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
        // A parallel text or ratings result may advance the same film while
        // its image is decoding. Only posters may rebase, with unchanged URL
        // and a confirmed ID. All other updates require the exact revision.
        let matches = if cover {
            revision >= 0 && current.revision >= revision && Self::same_movie(&movie, incoming)
        } else {
            current.revision == revision && identities::direct(&movie, incoming)
        };
        if !matches
            || current.manual
            || current.private
            || movie.provider == Provider::Local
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
            params![identities::encode(&movie)?, id, current.revision],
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
        self.save_movie(id, revision, incoming, Save::Enrich)
    }

    pub(in crate::library) fn apply(
        &mut self,
        id: i64,
        revision: i64,
        incoming: &Movie,
        manual: bool,
    ) -> Result<bool> {
        if manual {
            self.apply_selected(id, revision, incoming, None)
        } else {
            self.save_movie(id, revision, incoming, Save::Automatic)
        }
    }

    pub(in crate::library) fn apply_selected(
        &mut self,
        id: i64,
        revision: i64,
        incoming: &Movie,
        decoded: Option<&str>,
    ) -> Result<bool> {
        self.save_movie(id, revision, incoming, Save::Selection(decoded))
    }

    fn save_movie(
        &mut self,
        id: i64,
        revision: i64,
        incoming: &Movie,
        action: Save<'_>,
    ) -> Result<bool> {
        let manual = matches!(action, Save::Selection(_));
        let enrich = matches!(action, Save::Enrich);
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
            } else if let Some(combined) = Self::compose(incoming, old) {
                movie = combined;
                if old.provider != source && incoming.poster_url.is_empty() {
                    // This is a replacement, not a request to contact the
                    // previously selected service for a missing image.
                    movie.cached_poster = if !movie.poster_url.is_empty() {
                        std::mem::take(&mut movie.poster_url)
                    } else {
                        provider::linked_kp_url(old).unwrap_or_else(|| old.cached_poster.clone())
                    };
                    movie.poster_provider = None;
                } else {
                    covers::preserve_primary(&mut movie, old);
                }
            } else if !manual {
                return Ok(false);
            }
        }

        if let Save::Selection(Some(decoded)) = action
            && current.poster.is_none()
        {
            covers::prefer_decoded(&mut movie, incoming, previous, decoded);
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
        covers::clean(&mut movie);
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
