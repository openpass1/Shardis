//! Candidate links are not cached images. Only a successful decode can
//! promote a backup over the stored poster for a verified movie.
use super::identities;
use crate::library::{Movie, Provider, provider, valid_number};

// Bound repeated responses without losing all the slots to one provider.
const MAX_PER_SOURCE: usize = 3;

fn usable(movie: &Movie, source: Provider, url: &str) -> bool {
    if !provider::allowed_poster(source, url) {
        return false;
    }
    match source {
        Provider::Tmdb => valid_number(movie.tmdb_id()),
        Provider::Kinopoisk => provider::kinopoisk_url(movie.kinopoisk_id(), url).is_some(),
        Provider::Poiskkino => valid_number(movie.poiskkino_id()),
        Provider::Wikimedia => movie.wiki_id().strip_prefix('Q').is_some_and(valid_number),
        Provider::Fanart => movie.direct_lookup(Provider::Fanart),
        Provider::Local | Provider::Mixed => false,
    }
}

pub(super) fn clean(movie: &mut Movie) {
    let candidates = std::mem::take(&mut movie.poster_alternatives);
    for (source, url) in candidates {
        if url != movie.poster_url
            && url != movie.cached_poster
            && !movie
                .poster_alternatives
                .iter()
                .any(|(_, other)| *other == url)
            && movie
                .poster_alternatives
                .iter()
                .filter(|(p, _)| *p == source)
                .count()
                < MAX_PER_SOURCE
            && usable(movie, source, &url)
        {
            movie.poster_alternatives.push((source, url));
        }
    }
}

pub(super) fn supplement(movie: &mut Movie, extra: &Movie) {
    // This check must precede copying any new IDs from the candidate.
    if !identities::compatible(movie, extra, false) {
        return;
    }
    if movie.cached_poster.is_empty()
        && !extra.cached_poster.is_empty()
        && provider::poster_source(&extra.cached_poster).is_some()
    {
        movie.cached_poster.clone_from(&extra.cached_poster);
    }
    let source = extra.poster_provider.unwrap_or(extra.provider);
    if usable(extra, source, &extra.poster_url) {
        if movie.poster_url.is_empty() {
            movie.poster_url.clone_from(&extra.poster_url);
            movie.poster_provider = (source != movie.provider).then_some(source);
        } else if movie.poster_url != extra.poster_url {
            movie
                .poster_alternatives
                .push((source, extra.poster_url.clone()));
        }
    }
    movie
        .poster_alternatives
        .extend(extra.poster_alternatives.iter().cloned());
}

pub(super) fn preserve_primary(movie: &mut Movie, previous: &Movie) {
    let source = previous.poster_provider.unwrap_or(previous.provider);
    if usable(previous, source, &previous.poster_url) {
        promote(movie, source, &previous.poster_url);
    }
}

fn promote(movie: &mut Movie, source: Provider, url: &str) {
    if movie.poster_url != url {
        let candidate = movie.poster_provider.unwrap_or(movie.provider);
        let url = std::mem::replace(&mut movie.poster_url, url.to_owned());
        movie.poster_provider = (source != movie.provider).then_some(source);
        if !url.is_empty() {
            movie.poster_alternatives.insert(0, (candidate, url));
        }
    }
}

// The worker supplies a successfully decoded cache key. It is not a new
// external URL: it must already belong to this selection or the same film.
pub(super) fn prefer_decoded(
    movie: &mut Movie,
    selected: &Movie,
    previous: Option<&Movie>,
    decoded: &str,
) {
    let owner = |film: &Movie| {
        std::iter::once((
            film.poster_provider.unwrap_or(film.provider),
            &film.poster_url,
        ))
        .chain(film.poster_alternatives.iter().map(|(p, url)| (*p, url)))
        .find_map(|(source, url)| {
            (url == decoded && usable(film, source, decoded)).then_some(source)
        })
    };
    let previous = previous.filter(|old| super::Store::same_movie(selected, old));
    let source = owner(selected).or_else(|| previous.and_then(owner));
    if let Some(source) = source
        && usable(movie, source, decoded)
    {
        promote(movie, source, decoded);
        return;
    }
    // The displayed URL of an older card can be derived from its saved ID.
    // Reconstruct it locally and accept only that exact cache key.
    let Some(old) = previous.filter(|film| film.poster_url.is_empty()) else {
        return;
    };
    if old.provider == Provider::Kinopoisk {
        let mut restored = old.clone();
        provider::restore_poster(&mut restored);
        if restored.poster_url == decoded && usable(movie, Provider::Kinopoisk, decoded) {
            promote(movie, Provider::Kinopoisk, decoded);
        }
    } else if (old.cached_poster == decoded
        || provider::linked_kp_url(old).as_deref() == Some(decoded))
        && provider::poster_source(decoded).is_some_and(|source| source != movie.provider)
    {
        // A linked preview can outlive consent. Keep it cache-only.
        let candidate = movie.poster_provider.take().unwrap_or(movie.provider);
        if !movie.poster_url.is_empty() {
            let url = std::mem::take(&mut movie.poster_url);
            movie.poster_alternatives.insert(0, (candidate, url));
        }
        decoded.clone_into(&mut movie.cached_poster);
    }
}

pub(super) fn replace(movie: &mut Movie, incoming: &Movie, failed_url: &str) -> bool {
    let source = incoming.poster_provider.unwrap_or(incoming.provider);
    let url = &incoming.poster_url;
    if failed_url == url || !usable(incoming, source, url) {
        return false;
    }
    let recorded = movie
        .poster_alternatives
        .iter()
        .any(|(p, u)| *p == source && u == url);
    let from_provider = incoming.provider == source
        && (identities::direct(movie, incoming)
            || (source == Provider::Wikimedia && movie.wiki_id() == incoming.wiki_id()));
    let linked =
        source == Provider::Kinopoisk && provider::linked_kp_url(movie).as_ref() == Some(url);
    if !recorded && !from_provider && !linked {
        return false;
    }
    if !failed_url.is_empty() {
        provider::restore_poster(movie);
        if movie.poster_url.is_empty() {
            movie.poster_url = provider::linked_kp_url(movie).unwrap_or_default();
        }
        if provider::poster_source(failed_url).is_none() {
            return false;
        }
    }
    if movie.poster_url != failed_url {
        return false;
    }
    if !failed_url.is_empty() {
        movie.cached_poster.clone_from(&movie.poster_url);
    }
    movie.poster_url.clone_from(url);
    movie.poster_provider = Some(source);
    // Recorded candidates can be clones of an older revision. Never put
    // retired alternatives from that snapshot back on the current card.
    if !recorded {
        movie
            .poster_alternatives
            .extend(incoming.poster_alternatives.iter().cloned());
    }
    clean(movie);
    true
}
