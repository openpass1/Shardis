//! Resolve a saved, provider-scoped ID without sending a filename or a
//! guessed title. A provider returning the wrong object is never a match.
use super::{Client, Movie, Operation, Provider, SearchError, Value, data, invalid_response};
use crate::library::{valid_imdb, valid_number};

fn find_result(reply: &Value) -> Result<Option<u64>, SearchError> {
    if reply.is_null() {
        return Ok(None);
    }
    let rows = reply["movie_results"]
        .as_array()
        .ok_or_else(invalid_response)?;
    let [item] = rows.as_slice() else {
        return Ok(None);
    };
    Ok(item["id"].as_u64().filter(|n| valid_number(&n.to_string())))
}

fn read_details(
    provider: Provider,
    id: u64,
    known: &Movie,
    item: &Value,
) -> Result<Vec<Movie>, SearchError> {
    if item.is_null() {
        return Ok(vec![]);
    }
    let matched_by_imdb = provider == Provider::Tmdb && !valid_number(known.tmdb_id());
    let expected = Movie {
        provider,
        id: id.to_string(),
        ..Default::default()
    };
    let movie = data::details(expected, item).map_err(|_| SearchError::Item(invalid_response()))?;
    if (matched_by_imdb && movie.imdb != known.imdb)
        || (!known.imdb.is_empty() && !movie.imdb.is_empty() && known.imdb != movie.imdb)
        || known
            .year
            .zip(movie.year)
            .is_some_and(|(a, b)| a.abs_diff(b) > 1)
    {
        return Ok(vec![]);
    }
    Ok(vec![movie])
}

impl Client {
    pub(super) async fn by_id(
        &self,
        provider: Provider,
        key: &str,
        known: &Movie,
    ) -> Result<Vec<Movie>, SearchError> {
        let invalid = || SearchError::Item(invalid_response());
        let id = match provider {
            Provider::Kinopoisk if valid_number(known.kinopoisk_id()) => {
                known.kinopoisk_id().parse().map_err(|_| invalid())?
            }
            Provider::Tmdb if valid_number(known.tmdb_id()) => {
                known.tmdb_id().parse().map_err(|_| invalid())?
            }
            Provider::Tmdb if valid_imdb(&known.imdb) => {
                let result = self
                    .get(provider, key, Operation::FindImdb(&known.imdb))
                    .await?;
                let Some(id) = find_result(&result)? else {
                    return Ok(vec![]);
                };
                id
            }
            _ => return Err(invalid()),
        };
        let item = self.get(provider, key, Operation::Details(id)).await?;
        read_details(provider, id, known, &item)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{api_url, fetch_json, tests::loopback};
    use super::*;
    use serde_json::json;
    use std::time::Duration;

    #[test]
    fn tmdb_find_requires_a_unique_movie_and_matching_imdb() {
        for id in ["tt123", "tt1234567?a", "tt0123456/../", "tt0000000.jpg"] {
            assert!(api_url(Provider::Tmdb, Operation::FindImdb(id)).is_err());
        }
        let imdb = "tt1234567";
        assert!(api_url(Provider::Kinopoisk, Operation::FindImdb(imdb)).is_err());
        assert_eq!(
            api_url(Provider::Tmdb, Operation::FindImdb(imdb))
                .unwrap()
                .as_str(),
            "https://api.themoviedb.org/3/find/tt1234567?external_source=imdb_id"
        );
        assert_eq!(
            find_result(&json!({"movie_results":[{"id":555}],"tv_results":[{"id":1}]})).unwrap(),
            Some(555)
        );
        assert!(
            find_result(&json!({"movie_results":[{"id":555},{"id":556}]}))
                .unwrap()
                .is_none()
        );
        let known = Movie {
            provider: Provider::Wikimedia,
            id: "Q42".into(),
            imdb: imdb.into(),
            ..Default::default()
        };
        let mut item = json!({"id":555,"original_title":"Autumn","imdb_id":imdb,
            "release_date":"1999-10-10","translations":{"translations":[]}});
        assert_eq!(
            read_details(Provider::Tmdb, 555, &known, &item).unwrap()[0].id,
            "555"
        );
        item["imdb_id"] = json!("tt2345678");
        assert!(
            read_details(Provider::Tmdb, 555, &known, &item)
                .unwrap()
                .is_empty()
        );
        item["imdb_id"] = Value::Null;
        assert!(
            read_details(Provider::Tmdb, 555, &known, &item)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn exact_kp_details_include_both_scores_and_reject_wrong_films() {
        let known = Movie {
            provider: Provider::Wikimedia,
            id: "Q42".into(),
            kp_id: "876".into(),
            imdb: "tt1234567".into(),
            year: Some(2022),
            ..Default::default()
        };
        let mut item = json!({"kinopoiskId":876,"nameRu":"Маяк","year":2022,"type":"FILM",
            "ratingKinopoisk":7.1,"ratingKinopoiskVoteCount":15,"ratingImdb":7.0,"ratingImdbVoteCount":23,
            "imdbId":"tt1234567"});
        let data = read_details(Provider::Kinopoisk, 876, &known, &item).unwrap();
        assert_eq!(data[0].ratings.len(), 2);
        assert_eq!(data[0].title_ru, "Маяк");
        assert!(read_details(Provider::Kinopoisk, 877, &known, &item).is_err());
        item["imdbId"] = json!("tt7654321");
        assert!(
            read_details(Provider::Kinopoisk, 876, &known, &item)
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn limited_responses_wait_but_missing_art_does_not_stop_a_provider() {
        for code in [
            "429 Too Many Requests",
            "503 Service Unavailable",
            "402 Payment Required",
        ] {
            let body =
                format!("HTTP/1.1 {code}\r\nRetry-After: 75\r\nContent-Length: 6\r\n\r\nsecret");
            let err = loopback(body.as_bytes(), async |r| {
                fetch_json(r, 512, Provider::Poiskkino, "details").await
            })
            .await
            .unwrap_err();
            assert!(matches!(err,SearchError::Paused {delay,..} if delay==Duration::from_secs(75)));
            assert!(!err.into_message().contains("secret"));
        }
        let body = b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
        assert!(
            loopback(body, async |r| fetch_json(
                r,
                512,
                Provider::Fanart,
                "details"
            )
            .await)
            .await
            .unwrap()
            .is_null()
        );
    }
}
