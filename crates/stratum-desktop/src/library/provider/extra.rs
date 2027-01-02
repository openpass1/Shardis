//! Optional providers. Routes, credential types and media hosts are fixed
//! locally. A title lookup must never be substituted for an ID lookup.
mod fanart;
mod poiskkino;
#[cfg(test)]
mod tests;

use super::{
    Client, Duration, HeaderValue, Instant, JSON_LIMIT, Movie, Provider, RequestBuilder,
    SearchError, Url, Value, fetch_json, invalid_key, invalid_response, keys, message, sleep_until,
    unavailable, valid_title,
};
use crate::library::{valid_imdb, valid_number};

const POISKKINO: &str = "https://api.poiskkino.dev/v1.5";
const FANART: &str = "https://webservice.fanart.tv/v3.2/movies";
const TEST_MOVIE: &str = "550";
const REQUEST_INTERVAL: Duration = Duration::from_millis(1100);

pub(super) fn allowed_poster(provider: Provider, url: &str) -> bool {
    match provider {
        Provider::Poiskkino => poiskkino::allowed(url),
        Provider::Fanart => fanart::allowed(url),
        _ => false,
    }
}

pub(super) fn fanart_fallback(url: &str) -> Option<String> {
    fanart::fallback(url)
}

// Services sometimes encode the same numeric identifier as a JSON string.
fn number(value: &Value) -> Option<String> {
    let n = match value {
        Value::String(s) => s.clone(),
        _ => value.as_u64()?.to_string(),
    };
    valid_number(&n).then_some(n)
}

#[derive(Clone, Copy)]
enum Target<'a> {
    Token,
    Title(&'a str),
    Poiskkino(&'a str),
    Imdb(&'a str),
    Tmdb(&'a str),
    Fanart(&'a str),
}

impl<'a> Target<'a> {
    fn lookup(provider: Provider, title: &'a str, known: Option<&'a Movie>) -> Option<Self> {
        match (provider, known) {
            (Provider::Poiskkino, None) => Some(Self::Title(title.trim())),
            (Provider::Poiskkino, Some(movie)) => {
                if valid_number(movie.poiskkino_id()) {
                    Some(Self::Poiskkino(movie.poiskkino_id()))
                } else if valid_imdb(&movie.imdb) {
                    Some(Self::Imdb(&movie.imdb))
                } else if valid_number(movie.tmdb_id()) {
                    Some(Self::Tmdb(movie.tmdb_id()))
                } else {
                    None
                }
            }
            (Provider::Fanart, Some(movie)) if valid_number(movie.tmdb_id()) => {
                Some(Self::Fanart(movie.tmdb_id()))
            }
            (Provider::Fanart, Some(movie)) if valid_imdb(&movie.imdb) => {
                Some(Self::Fanart(&movie.imdb))
            }
            _ => None,
        }
    }

    fn provider(self) -> Provider {
        match self {
            Self::Fanart(_) => Provider::Fanart,
            _ => Provider::Poiskkino,
        }
    }

    fn url(self) -> Result<Url, String> {
        let path = match self {
            Self::Token => format!("{POISKKINO}/token"),
            Self::Title(title) if valid_title(title) => format!("{POISKKINO}/movie/search"),
            Self::Poiskkino(id) if valid_number(id) => format!("{POISKKINO}/movie/{id}"),
            Self::Imdb(id) if valid_imdb(id) => format!("{POISKKINO}/movie"),
            Self::Tmdb(id) if valid_number(id) => format!("{POISKKINO}/movie"),
            Self::Fanart(id) if valid_number(id) || valid_imdb(id) => format!("{FANART}/{id}"),
            _ => return Err(invalid_response()),
        };
        let mut url = Url::parse(&path).map_err(|_| unavailable())?;
        // v1.5 /movie now uses cursors. Leave the first cursor unset and
        // never apply a free-text query to a known external ID.
        match self {
            Self::Title(title) => {
                url.query_pairs_mut()
                    .extend_pairs([("limit", "20"), ("query", title)]);
            }
            Self::Imdb(id) => {
                url.query_pairs_mut().append_pair("externalId.imdb", id);
            }
            Self::Tmdb(id) => {
                url.query_pairs_mut().append_pair("externalId.tmdb", id);
            }
            _ => {}
        }
        Ok(url)
    }

    fn request(self, http: &reqwest::Client, key: &str) -> Result<RequestBuilder, String> {
        if !keys::valid(key) {
            return Err(invalid_key());
        }
        let mut url = self.url()?;
        if let Self::Fanart(id) = self {
            // Fanart v3.2's project key is a query parameter in its SDK.
            // Client::new disables redirects. Never log the request or URL.
            url.query_pairs_mut()
                .append_pair("source", if valid_imdb(id) { "imdb" } else { "tmdb" })
                .append_pair("api_key", key);
            return Ok(http.get(url));
        }
        let mut value = HeaderValue::from_str(key).map_err(|_| invalid_key())?;
        value.set_sensitive(true);
        Ok(http.get(url).header("x-api-key", value))
    }
}

impl Client {
    async fn extra_get(
        &self,
        target: Target<'_>,
        key: &str,
        stage: &'static str,
    ) -> Result<Value, SearchError> {
        let request = target.request(&self.http, key)?;
        // Conservative shared start rate, including explicit key checks.
        // Provider-specific cooldowns are handled by fetch_json and the worker.
        {
            let mut next = self.next_extra.lock().await;
            sleep_until(*next).await;
            *next = Instant::now() + REQUEST_INTERVAL;
        }
        fetch_json(request, JSON_LIMIT, target.provider(), stage).await
    }

    pub(super) async fn extra_check(
        &self,
        provider: Provider,
        key: &str,
    ) -> Result<Option<String>, String> {
        let target = match provider {
            Provider::Poiskkino => Target::Token,
            Provider::Fanart => Target::Fanart(TEST_MOVIE),
            _ => return Err(unavailable()),
        };
        let result = self
            .extra_get(target, key, "check")
            .await
            .map_err(SearchError::into_message)?;
        match provider {
            Provider::Poiskkino if poiskkino::token_status(&result) => Ok(None),
            Provider::Fanart => {
                fanart::check(&result, |url| async move {
                    // Unauthenticated CDN request. Never pass the project key
                    // to the asset host or cache this sample in the library.
                    self.poster(Provider::Fanart, &url).await.ok()
                })
                .await
            }
            _ => Err(invalid_response()),
        }
    }

    pub(super) async fn extra_search(
        &self,
        provider: Provider,
        key: &str,
        title: &str,
        year: Option<i32>,
        titles: &[String],
        known: Option<&Movie>,
    ) -> Result<Vec<Movie>, SearchError> {
        let Some(target) = Target::lookup(provider, title, known) else {
            // Fanart only has ID routes. Never send titles for unknown films.
            return Ok(Vec::new());
        };
        let stage = if let Target::Title(query) = target {
            if !valid_title(query) || year.is_some_and(|year| !(1800..=2200).contains(&year)) {
                return Err(SearchError::Item(message(
                    "Проверьте название фильма и год",
                    "Check the film title and year",
                )));
            }
            "search"
        } else {
            "details"
        };
        let reply = self.extra_get(target, key, stage).await?;
        if reply.is_null() && stage == "details" {
            return Ok(Vec::new());
        }
        if let (Target::Fanart(_), Some(movie)) = (target, known) {
            return Ok(fanart::poster(&reply, movie, crate::i18n::english())
                .into_iter()
                .collect());
        }
        if let Some(movie) = known {
            return poiskkino::by_id(&reply, target, movie, |id| async move {
                self.extra_get(Target::Poiskkino(&id), key, "details").await
            })
            .await;
        }
        poiskkino::by_title(&reply, title, year, titles).map_err(SearchError::Item)
    }
}
