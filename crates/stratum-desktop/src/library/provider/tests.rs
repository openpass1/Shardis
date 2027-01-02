use super::*;
use crate::library::{Rating, RatingSource};
use serde_json::json;

#[test]
fn malformed_queries_do_not_disable_the_service_and_timeouts_respect_retry_headers() {
    let failure = |code, retry| http_failure(code, status(code).unwrap_err(), retry).1;
    for code in [StatusCode::BAD_REQUEST, StatusCode::UNPROCESSABLE_ENTITY] {
        assert!(matches!(failure(code, None), SearchError::Item(_)));
    }
    for code in [
        StatusCode::REQUEST_TIMEOUT,
        StatusCode::GATEWAY_TIMEOUT,
        StatusCode::BAD_GATEWAY,
        StatusCode::INTERNAL_SERVER_ERROR,
    ] {
        assert!(matches!(failure(code, None), SearchError::Transient(_)));
        let pause = Duration::from_secs(47);
        assert!(
            matches!(failure(code, Some(pause)), SearchError::Paused { delay, .. } if delay == pause)
        );
    }
    assert!(matches!(
        failure(StatusCode::UNAUTHORIZED, None),
        SearchError::Service(_)
    ));
    assert!(matches!(failure(StatusCode::TOO_MANY_REQUESTS, None),
        SearchError::Paused { delay, .. } if delay == Duration::from_secs(60)));
}

#[test]
fn secrets_stay_on_their_own_api_request() {
    let client = Client::new().unwrap();
    let title = "Кино & Crime? + #1";
    for (provider, host, header, value, query) in [
        (
            Provider::Tmdb,
            "api.themoviedb.org",
            "authorization",
            "Bearer test-token",
            "query",
        ),
        (
            Provider::Kinopoisk,
            "kinopoiskapiunofficial.tech",
            "x-api-key",
            "test-token",
            "keyword",
        ),
    ] {
        let request = client
            .request(provider, "test-token", Operation::Search(title, Some(1999)))
            .unwrap()
            .build()
            .unwrap();
        let url = request.url();
        assert_eq!(url.scheme(), "https");
        assert_eq!(url.host_str(), Some(host));
        assert!(!url.as_str().contains("test-token"));
        let params: std::collections::HashMap<_, _> = url.query_pairs().collect();
        assert_eq!(params[query], title);
        assert_eq!(request.headers()[header], value);
        assert!(request.headers()[header].is_sensitive());
        assert_eq!(
            request.headers().contains_key(AUTHORIZATION),
            provider == Provider::Tmdb
        );
        assert_eq!(
            request.headers().contains_key("x-api-key"),
            provider == Provider::Kinopoisk
        );
        if provider == Provider::Tmdb {
            assert_eq!(params["primary_release_year"], "1999");
        } else {
            assert_eq!(params["type"], "FILM");
            assert_eq!(params["yearFrom"], "1999");
            assert_eq!(params["yearTo"], "1999");
        }
        let probe = client
            .request(provider, "test-token", Operation::Check)
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(probe.url().host_str(), Some(host));
        assert!(probe.url().query().is_none());
        assert!(!probe.url().as_str().contains("test-token"));
    }
    let details = api_url(Provider::Tmdb, Operation::Details(550)).unwrap();
    assert_eq!(details.path(), "/3/movie/550");
    assert!(
        details
            .query_pairs()
            .any(|(k, v)| k == "append_to_response" && v == "translations,external_ids")
    );
}

#[tokio::test]
async fn invalid_input_fails_without_network_or_echoing_sensitive_data() {
    let client = Client::new().unwrap();
    for input in [
        r"C:\Users\Private\Film",
        "/home/user/film",
        "Film.MKV",
        r#""Title of Film.MOV""#,
        "Film.mp4 (1080p)",
        "Film.ts",
        "Film.torrent",
        "magnet:?xt=urn:btih:example",
        "0123456789012345678901234567890123456789",
        "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567",
        "tab\ttitle",
    ] {
        let err = client
            .search_for(Provider::Tmdb, "test-token", input, None, &[], None)
            .await
            .unwrap_err()
            .into_message();
        assert!(!err.contains(input));
        assert!(!err.contains("test-token"));
    }
    assert!(client.check(Provider::Local, "test-token").await.is_err());
    assert!(client.check(Provider::Tmdb, "").await.is_err());
    let err = client
        .check(Provider::Kinopoisk, "bad-token\n")
        .await
        .unwrap_err();
    assert!(!err.contains("bad-token"));
    assert_ne!(
        status(StatusCode::UNAUTHORIZED),
        status(StatusCode::PAYMENT_REQUIRED)
    );
    assert_ne!(
        status(StatusCode::TOO_MANY_REQUESTS),
        status(StatusCode::BAD_GATEWAY)
    );
    assert!(status(StatusCode::FOUND).is_err());
}

// No real key or external network access. The production client is HTTPS-only.
pub(super) async fn loopback<T>(response: &[u8], run: impl AsyncFnOnce(RequestBuilder) -> T) -> T {
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let server = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut lines = BufReader::new(&mut socket).lines();
        while lines
            .next_line()
            .await
            .unwrap()
            .is_some_and(|s| !s.is_empty())
        {}
        socket.write_all(response).await.unwrap();
        socket.shutdown().await.unwrap();
    };
    let reader = run(client.get(format!("http://{address}")));
    let (completed, result) = tokio::join!(timeout(Duration::from_secs(5), server), reader);
    completed.unwrap();
    result
}

#[tokio::test]
async fn bounded_response_checks_chunked_bodies_and_drops_server_messages() {
    async fn read(response: &str, limit: usize) -> Result<Value, String> {
        loopback(response.as_bytes(), async |request| {
            fetch_json(request, limit, Provider::Tmdb, "search")
                .await
                .map_err(SearchError::into_message)
        })
        .await
    }

    let chunked = "HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=UTF-8\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n{\r\n1\r\n}\r\n0\r\n\r\n";
    assert_eq!(read(chunked, 2).await.unwrap(), serde_json::json!({}));
    assert_eq!(read(chunked, 1).await.unwrap_err(), invalid_response());
    let bad_type = "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: 2\r\n\r\n{}";
    assert_eq!(read(bad_type, 2).await.unwrap_err(), invalid_response());
    let error = "HTTP/1.1 401 Unauthorized\r\nContent-Length: 6\r\n\r\nsecret";
    assert_eq!(read(error, 8).await.unwrap_err(), invalid_key());
    let redirect = "HTTP/1.1 302 Found\r\nLocation: https://st.kp.yandex.net/images/film_big/301.jpg\r\nContent-Length: 0\r\n\r\n";
    assert_eq!(read(redirect, 8).await.unwrap_err(), unavailable());
}

const PREVIEW: &str = "https://kinopoiskapiunofficial.tech/images/posters/kp_small/301.jpg";
const FULL: &str = "https://kinopoiskapiunofficial.tech/images/posters/kp/301.jpg";
const IPHONE: &str = "https://st.kp.yandex.net/images/film_iphone/iphone360_301.jpg";
const AVATAR: &str = "https://avatars.mds.yandex.net/get-kinopoisk-image/1773646/a12b-34cd/300x450";

pub(in crate::library) async fn simulated_kinopoisk(
    url: &str,
    data: Option<&[u8]>,
) -> Result<Vec<u8>, PosterError> {
    artwork::download(Provider::Kinopoisk, url, POSTER_LIMIT, async |target| {
        assert_eq!(target.as_str(), PREVIEW);
        match data {
            Some(body) => poster_response("200 OK\r\nContent-Type: image/jpeg", body).await,
            None => poster_response("403 Forbidden", b"SECRET-server-text").await,
        }
    })
    .await
}

#[tokio::test]
#[ignore = "set SHARDIS_TEST_POSTERS to a directory containing a real JPEG poster"]
async fn real_gallery_poster_through_simulated_redirects() {
    use crate::library::posters::Cache;
    let source = std::env::var_os("SHARDIS_TEST_POSTERS").expect("SHARDIS_TEST_POSTERS");
    let path = std::fs::read_dir(source)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "jpg"))
        .min_by_key(|p| p.metadata().unwrap().len())
        .expect("JPEG poster");
    let bytes = std::fs::read(path).unwrap();
    let result = artwork::download(
        Provider::Kinopoisk,
        PREVIEW,
        POSTER_LIMIT,
        async |url| match url.as_str() {
            PREVIEW => poster_response(&format!("302 Found\r\nLocation: {IPHONE}"), &[]).await,
            IPHONE => poster_response(&format!("302 Found\r\nLocation: {AVATAR}"), &[]).await,
            AVATAR => poster_response("200 OK\r\nContent-Type: image/jpeg", &bytes).await,
            _ => panic!("unexpected poster route"),
        },
    )
    .await
    .unwrap();
    assert_eq!(result, bytes);
    let profile = tempfile::tempdir().unwrap();
    let cache = Cache::new(profile.path());
    let path = cache.put(PREVIEW, &result).unwrap();
    assert_eq!(cache.get(PREVIEW), Some(path.clone()));
    assert!(image::open(path).unwrap().width() > 0);
}

pub(super) async fn poster_response(
    headers: &str,
    bytes: &[u8],
) -> Result<reqwest::Response, String> {
    let mut raw = format!(
        "HTTP/1.1 {headers}\r\nContent-Length: {}\r\n\r\n",
        bytes.len()
    )
    .into_bytes();
    raw.extend_from_slice(bytes);
    loopback(&raw, async |request| {
        request.send().await.map_err(|_| unavailable())
    })
    .await
}

#[tokio::test]
async fn poster_follows_checked_kinopoisk_redirects_and_accepts_only_matching_image_types() {
    for (mime, format) in [
        ("image/jpeg", image::ImageFormat::Jpeg),
        ("image/png", image::ImageFormat::Png),
        ("image/webp", image::ImageFormat::WebP),
    ] {
        let mut buffer = std::io::Cursor::new(Vec::new());
        image::RgbImage::new(4, 6)
            .write_to(&mut buffer, format)
            .unwrap();
        let bytes = buffer.get_ref().as_slice();
        let mut visited = Vec::new();
        let result =
            artwork::download(Provider::Kinopoisk, PREVIEW, POSTER_LIMIT, async |target| {
                visited.push(target.to_string());
                match target.as_str() {
                    PREVIEW => {
                        poster_response(&format!("301 Moved\r\nLocation: {IPHONE}"), &[]).await
                    }
                    IPHONE => {
                        poster_response(&format!("302 Found\r\nLocation: {AVATAR}"), &[]).await
                    }
                    AVATAR => {
                        poster_response(&format!("200 OK\r\nContent-Type: {mime}"), bytes).await
                    }
                    _ => panic!("unexpected poster destination"),
                }
            })
            .await
            .unwrap();
        assert_eq!(visited, [PREVIEW, IPHONE, AVATAR]);
        assert_eq!(result, bytes);
    }
    let result = artwork::download(Provider::Kinopoisk, FULL, POSTER_LIMIT, async |_| {
        poster_response("200 OK\r\nContent-Type: image/png", b"<html>").await
    })
    .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn missing_preview_retries_the_full_poster_for_the_same_film() {
    let mut visited = Vec::new();
    let mut buffer = std::io::Cursor::new(Vec::new());
    image::RgbImage::new(4, 6)
        .write_to(&mut buffer, image::ImageFormat::Jpeg)
        .unwrap();
    let jpeg = buffer.get_ref().as_slice();
    let bytes = artwork::download(Provider::Kinopoisk, PREVIEW, POSTER_LIMIT, async |url| {
        visited.push(url.to_string());
        match url.as_str() {
            PREVIEW => poster_response("404 Not Found", &[]).await,
            FULL => poster_response("200 OK\r\nContent-Type: image/jpeg", jpeg).await,
            _ => panic!("unexpected fallback"),
        }
    })
    .await
    .unwrap();
    assert_eq!(visited, [PREVIEW, FULL]);
    assert_eq!(bytes, jpeg);
}

#[tokio::test]
async fn preview_and_full_image_share_the_byte_limit() {
    let mut count = 0;
    let result = artwork::download(Provider::Kinopoisk, PREVIEW, 7, async |url| {
        count += 1;
        if url.as_str() == PREVIEW {
            // Invalid image data leaves only two bytes for the second response.
            poster_response("200 OK\r\nContent-Type: image/jpeg", b"bogus").await
        } else {
            poster_response("200 OK\r\nContent-Type: image/jpeg", b"\xff\xd8\xff").await
        }
    })
    .await;
    assert_eq!(count, 2);
    assert!(result.is_err());
}

#[tokio::test]
async fn poster_quota_is_not_retried() {
    for code in [StatusCode::TOO_MANY_REQUESTS, StatusCode::PAYMENT_REQUIRED] {
        let mut count = 0;
        let result = artwork::download(Provider::Kinopoisk, PREVIEW, POSTER_LIMIT, async |_| {
            count += 1;
            poster_response(&code.to_string(), &[]).await
        })
        .await;
        assert_eq!(count, 1);
        let err = result.unwrap_err();
        assert!(err.pause.is_some());
        assert_eq!(err.message, status(code).unwrap_err());
    }
}

#[tokio::test]
async fn redirects_refuse_unknown_paths_hosts_and_other_ids_before_sending() {
    for location in [
        "https://st.kp.yandex.net.example/images/film_big/301.jpg",
        "https://st.kp.yandex.net@external.example/images/film_big/301.jpg",
        "https://st.kp.yandex.net/images/film_big/302.jpg",
        "https://st.kp.yandex.net/images/film_big/301.jpg?next=https://example.com/",
        "https://avatars.mds.yandex.net:444/get-kinopoisk-image/1/abc/360",
        "https://avatars.mds.yandex.net/get-kinopoisk-image/1/%2e%2e/360",
        "https://kinopoiskapiunofficial.tech/api/v2.2/films/301",
        "http://st.kp.yandex.net/images/film_big/301.jpg",
        "https://image.tmdb.org/t/p/w342/image.jpg",
        PREVIEW,
    ] {
        let mut count = 0;
        let result = artwork::download(Provider::Kinopoisk, PREVIEW, POSTER_LIMIT, async |_| {
            count += 1;
            poster_response(&format!("302 Found\r\nLocation: {location}"), &[]).await
        })
        .await;
        assert!(result.is_err());
        assert_eq!(count, 1);
    }
    let mut count = 0;
    let result = artwork::download(Provider::Kinopoisk, PREVIEW, POSTER_LIMIT, async |_| {
        count += 1;
        let target = format!("https://avatars.mds.yandex.net/get-kinopoisk-image/{count}/abc/360");
        poster_response(&format!("307 Moved\r\nLocation: {target}"), &[]).await
    })
    .await;
    assert!(result.is_err());
    assert_eq!(count, 4);
    let result = artwork::download(
        Provider::Tmdb,
        &format!("{TMDB_POSTERS}abc.jpg"),
        POSTER_LIMIT,
        async |_| poster_response(&format!("302 Found\r\nLocation: {AVATAR}"), &[]).await,
    )
    .await;
    assert!(result.is_err());
}

#[test]
fn restore_only_empty_posters_of_identified_kp_movies() {
    let mut movie = Movie {
        provider: Provider::Kinopoisk,
        ..Default::default()
    };
    for id in ["", "0", "012", "+12", "1.0", "1234567890123", "../301"] {
        movie.id = id.to_owned();
        restore_poster(&mut movie);
        assert!(movie.poster_url.is_empty());
    }
    movie.id = "301".to_owned();
    movie.provider = Provider::Tmdb;
    restore_poster(&mut movie);
    assert!(movie.poster_url.is_empty());
    movie.provider = Provider::Kinopoisk;
    restore_poster(&mut movie);
    assert_eq!(movie.poster_url, PREVIEW);
    movie.poster_url = FULL.to_owned();
    restore_poster(&mut movie);
    assert_eq!(movie.poster_url, FULL);
}

#[test]
fn kinopoisk_checks_both_api_fields_and_preserves_a_valid_search_poster() {
    let mut details = json!({
        "kinopoiskId": 301, "type":"FILM", "year":1999, "nameRu":"Матрица",
        "posterUrlPreview": PREVIEW, "posterUrl": FULL,
    });
    let page = json!({"total":1,"totalPages":1,"items":[details]});
    let candidates = data::candidates(Provider::Kinopoisk, &page, "Матрица", Some(1999)).unwrap();
    let url = |v: &Value| data::details(candidates[0].clone(), v).unwrap().poster_url;
    assert_eq!(url(&details), PREVIEW);
    details["posterUrlPreview"] = json!(AVATAR);
    assert_eq!(url(&details), FULL);
    details["posterUrlPreview"] =
        json!("https://kinopoiskapiunofficial.tech/images/posters/kp_small/999.jpg");
    details["posterUrl"] = json!("http://kinopoiskapiunofficial.tech/images/posters/kp/301.jpg");
    assert_eq!(url(&details), FULL);
    details["posterUrl"] = json!("https://example.com/301.jpg");
    assert_eq!(url(&details), PREVIEW);
    details["posterUrl"] = json!(AVATAR);
    assert_eq!(url(&details), AVATAR);
    details["posterUrl"] = Value::Null;
    details["posterUrlPreview"] = Value::Null;
    let mut candidate = candidates[0].clone();
    candidate.poster_url.clear();
    assert_eq!(
        data::details(candidate, &details).unwrap().poster_url,
        PREVIEW
    );
}

#[test]
fn wrong_host_or_path_never_authorizes_a_poster() {
    let kp = format!("{KP_PREVIEWS}301.jpg");
    let tmdb = format!("{TMDB_POSTERS}abc123.jpg");
    assert!(allowed_poster(Provider::Kinopoisk, &kp));
    assert!(allowed_poster(Provider::Tmdb, &tmdb));
    assert!(!allowed_poster(Provider::Kinopoisk, &tmdb));
    assert!(!allowed_poster(Provider::Tmdb, &kp));
    for url in [
        "https://image.tmdb.org.example/t/p/w342/abc.jpg",
        "https://image.tmdb.org@elsewhere.example/t/p/w342/abc.jpg",
        "http://image.tmdb.org/t/p/w342/abc.jpg",
        "https://image.tmdb.org/t/p/w342/../file.jpg",
        "https://image.tmdb.org/t/p/w342/a.jpg?x=b.jpg",
        "https://kinopoiskapiunofficial.tech/images/posters/kp/abc.jpg",
    ] {
        assert!(!allowed_poster(Provider::Tmdb, url));
        assert!(!allowed_poster(Provider::Kinopoisk, url));
    }
}

#[test]
fn tmdb_uses_each_translation_separately_and_keeps_original_title() {
    let page = json!({"total_results":2, "total_pages":1, "results":[
        {"id":5, "title":"Другой фильм", "release_date":"1999-01-11"},
        {"id":550, "title":"Бойцовский клуб", "original_title":"Fight Club", "release_date":"1999-10-15"}
    ]});
    let candidates = data::candidates(Provider::Tmdb, &page, "Fight Club", Some(1999)).unwrap();
    assert_eq!(candidates.len(), 1);
    let mut details = json!({
        "id":550, "original_title":"Fight Club", "original_language":"en", "release_date":"1999-10-15",
        "external_ids":{"imdb_id":"tt0137523"}, "poster_path":"/abc123.jpg",
        "runtime":139, "genres":[{"name":"Drama"}],
        "production_countries":[{"name":"United States of America"},{"name":"Germany"}],
        "vote_average":8.417, "vote_count":1234,
        "overview":"Untagged fallback",
        "translations":{"id":550, "translations":[
            {"iso_639_1":"en","iso_3166_1":"US","data":{"title":"","overview":"American text"}},
            {"iso_639_1":"ru","iso_3166_1":"RU","data":{"title":"Бойцовский клуб","overview":"Описание"}},
            {"iso_639_1":"en","iso_3166_1":"GB","data":{"overview":"British text"}}
        ]}
    });
    let parse = |v: &Value| data::details(candidates[0].clone(), v);
    let movie = parse(&details).unwrap();
    assert_eq!(movie.tmdb_id, "550");
    assert_eq!(movie.overview_ru, "Описание");
    assert_eq!(movie.overview_en, "American text");
    assert_eq!(movie.original, "Fight Club");
    assert_eq!(movie.title_en, "Fight Club");
    assert_eq!(movie.runtime, Some(139));
    assert_eq!(movie.genres, ["Drama"]);
    assert_eq!(movie.countries, ["United States of America", "Germany"]);
    assert_eq!(
        movie.ratings,
        [Rating::new(RatingSource::Tmdb, 8.4, Some(1234)).unwrap()]
    );
    assert!(!movie.short_ru && !movie.short_en);
    assert_eq!(movie.imdb, "tt0137523");
    assert_eq!(movie.poster_url, format!("{TMDB_POSTERS}abc123.jpg"));
    assert_eq!(confident(&[movie], "Fight Club", Some(1999)), Some(0));
    details["translations"]["translations"][1]["data"]["overview"] = json!(" ");
    assert!(parse(&details).unwrap().overview_ru.is_empty());
    let ru = "История. ".repeat(2000);
    let en = "Story. ".repeat(3000);
    details["translations"]["translations"][0]["data"]["overview"] = json!(en);
    details["translations"]["translations"][1]["data"]["overview"] = json!(ru);
    let movie = parse(&details).unwrap();
    assert_eq!(movie.overview_ru, ru.trim());
    assert_eq!(movie.overview_en, en.trim());
    details["id"] = json!(1);
    assert!(parse(&details).is_err());
}

#[test]
fn kinopoisk_does_not_invent_an_english_plot_or_accept_series() {
    let mut details = json!({
        "kinopoiskId":301, "type":"FILM", "year":1999,
        "nameRu":"Матрица", "nameOriginal":"The Matrix", "nameEn":"The Matrix",
        "description":null, "shortDescription":"Краткое описание", "filmLength":136,
        "genres":[{"genre":"фантастика"}], "imdbId":"tt0133093",
        "countries":[{"country":"США"},{"country":"Австралия"}],
        "ratingKinopoisk":8.5, "ratingKinopoiskVoteCount":567,
        "ratingImdb":8.7, "ratingImdbVoteCount":890,
        "ratingAgeLimits":"age16", "ratingMpaa":"r",
        "posterUrlPreview":format!("{KP_PREVIEWS}301.jpg")
    });
    let page = json!({"total":1,"totalPages":1,"items":[details]});
    let candidates = data::candidates(Provider::Kinopoisk, &page, "Матрица", Some(1999)).unwrap();
    let movie = data::details(candidates[0].clone(), &details).unwrap();
    assert_eq!(movie.overview_ru, "Краткое описание");
    assert!(movie.short_ru && !movie.short_en);
    assert!(movie.overview_en.is_empty());
    assert_eq!(movie.title_en, "The Matrix");
    assert_eq!(movie.runtime, Some(136));
    assert_eq!(movie.genres, ["фантастика"]);
    assert_eq!(movie.countries, ["США", "Австралия"]);
    assert_eq!(
        movie.ratings,
        [
            Rating::new(RatingSource::Kinopoisk, 8.5, Some(567)).unwrap(),
            Rating::new(RatingSource::Imdb, 8.7, Some(890)).unwrap(),
        ]
    );
    assert_eq!(movie.age_rating, "16+ · MPAA R");
    assert_eq!(movie.poster_url, format!("{KP_PREVIEWS}301.jpg"));
    let full = "Сюжет. ".repeat(3000);
    details["description"] = json!(full);
    let movie = data::details(candidates[0].clone(), &details).unwrap();
    assert_eq!(movie.overview_ru, full.trim());
    assert!(!movie.short_ru);
    details["description"] = json!(" ");
    details["shortDescription"] = json!(null);
    let movie = data::details(candidates[0].clone(), &details).unwrap();
    assert!(movie.overview_ru.is_empty() && !movie.short_ru);
    details["type"] = json!("TV_SERIES");
    assert!(data::details(candidates[0].clone(), &details).is_err());
    let page = json!({"total":1,"totalPages":1,"items":[details]});
    assert!(
        data::candidates(Provider::Kinopoisk, &page, "Матрица", Some(1999))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn malformed_metadata_and_zero_votes_do_not_create_ratings() {
    let mut details = json!({
        "kinopoiskId":301, "type":"FILM", "nameRu":"Матрица",
        "countries":[{}, {"country":1}, {"country":" "}, {"country":"США "}, {"country":"США"}],
        "ratingAgeLimits":"bad", "ratingMpaa":"pg13",
        "ratingKinopoisk":8, "ratingKinopoiskVoteCount":0, "ratingImdb":7.5
    });
    let page = json!({"total":1,"totalPages":1,"items":[details]});
    let candidates = data::candidates(Provider::Kinopoisk, &page, "Матрица", None).unwrap();
    let parse = |v: &Value| data::details(candidates[0].clone(), v).unwrap();
    let movie = parse(&details);
    assert_eq!(movie.countries, ["США"]);
    assert_eq!(movie.age_rating, "MPAA PG-13");
    assert_eq!(
        movie.ratings,
        [Rating::new(RatingSource::Imdb, 7.5, None).unwrap()]
    );
    details["ratingAgeLimits"] = json!("age0");
    details["ratingMpaa"] = json!("unknown");
    details["ratingKinopoiskVoteCount"] = json!(-1);
    details["ratingImdb"] = json!(11);
    let movie = parse(&details);
    assert_eq!(movie.age_rating, "0+");
    assert!(movie.ratings.is_empty());
}

#[test]
fn an_incomplete_or_ambiguous_search_never_autolinks() {
    let one = json!({"id":1, "title":"Дюна", "release_date":"2021-09-10"});
    let two = json!({"id":2, "title":"Дюна", "release_date":"2021-12-10"});
    let mut page = json!({"total_results":2, "total_pages":1, "results":[one, two]});
    let get = |page: &Value, year| data::candidates(Provider::Tmdb, page, "Дюна", year).unwrap();
    let movies = get(&page, Some(2021));
    assert_eq!(movies.len(), 2);
    assert_eq!(confident(&movies, "Дюна", Some(2021)), None);
    page["results"] = json!([one]);
    page["total_pages"] = json!(2);
    assert_eq!(confident(&get(&page, Some(2021)), "Дюна", Some(2021)), None);
    page["total_pages"] = json!(1);
    page["total_results"] = json!(1);
    assert_eq!(confident(&get(&page, None), "Дюна", None), None);
    assert_eq!(confident(&get(&page, Some(1984)), "Дюна", Some(1984)), None);
    assert_eq!(
        confident(&get(&page, Some(2021)), "Дюна", Some(2021)),
        Some(0)
    );
}

#[test]
fn series_search_checks_all_aliases_before_requesting_details() {
    let titles = scan::lookup_titles("04 Снежный путь Часть II The Snow Trail Part 2");
    let year = Some(2018);
    let search = |items: Vec<Value>| {
        let page = json!({"total":items.len(),"totalPages":1,"items":items});
        data::candidates_for(Provider::Kinopoisk, &page, "The Snow Trail", year, &titles).unwrap()
    };
    let row =
        |id: u64, name: &str| json!({"kinopoiskId":id, "type":"FILM","year":2018,"nameRu":name});
    let base = row(10, "The Snow Trail");
    let first = row(11, "The Snow Trail: Part 1");
    let second = row(12, "Снежный путь. Часть 2");
    let candidates = search(vec![base.clone(), first.clone(), second.clone()]);
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].id, "12");
    assert_eq!(confident_titles(&candidates, &titles, year), Some(0));
    assert_eq!(confident_titles(&candidates, &titles, Some(2017)), None);
    assert_eq!(confident_titles(&candidates, &titles, None), None);
    assert_eq!(
        confident_titles(&search(vec![base, first]), &titles, year),
        None
    );

    // Two different IDs matching the two translations still need review.
    let other = row(13, "The Snow Trail: Part II");
    let both = search(vec![second.clone(), other]);
    assert_eq!(both.len(), 2);
    assert!(both.iter().all(|m| m.incomplete_search));
    assert!(matching::competing(&both, &titles, year));
    assert_eq!(confident_titles(&both, &titles, year), None);

    let mut conflicting = second;
    conflicting["nameOriginal"] = json!("The Snow Trail: Part I");
    let rows = search(vec![conflicting]);
    assert!(rows[0].incomplete_search);
    assert_eq!(confident_titles(&rows, &titles, year), None);

    // An unnumbered translation alone cannot identify a sequel.
    let names = scan::lookup_titles("Снежный путь Лавина The Snow Trail Part II Avalanche");
    let mut item = row(14, "Снежный путь Лавина");
    let page = json!({"total":1,"totalPages":1,"items":[item]});
    let mut rows =
        data::candidates_for(Provider::Kinopoisk, &page, &names[0], year, &names).unwrap();
    assert_eq!(confident_titles(&rows, &names, year), None);
    item["nameOriginal"] = json!("The Snow Trail: Part 2 Avalanche");
    let target = data::details(rows.remove(0), &item).unwrap();
    assert_eq!(confident_titles(&[target], &names, year), Some(0));
}

#[test]
fn year_groups_are_ranked_before_limiting_details_not_used_as_proof() {
    let titles = scan::lookup_titles("The Lantern");
    let year = Some(2026);
    let page = json!({"total_results":5, "total_pages":1, "results":[
        {"id":1, "title":"The Lantern", "release_date":"1972-10-12"},
        {"id":2, "title":"The Lantern", "release_date":"2011-06-14"},
        {"id":3, "title":"The Lantern", "release_date":"2025-08-03"},
        {"id":4, "title":"The Lantern", "release_date":""},
        {"id":5, "title":"Lantern", "release_date":"2026-05-01"}
    ]});
    let movies = data::candidates(Provider::Tmdb, &page, &titles[0], year).unwrap();
    assert_eq!(
        movies.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
        ["5", "4", "3"]
    );
    for (index, movie) in movies.iter().enumerate() {
        assert_eq!(matching::rank(movie, &titles, year).0, index as u8);
        assert_eq!(matching::rank(movie, &titles, None).0, 0);
        assert!(movie.incomplete_search);
    }
    assert_eq!(confident_titles(&movies, &titles, year), None);
}

#[test]
fn an_undated_contender_is_not_lost_before_trying_an_alias() {
    let titles = scan::lookup_titles("The Lantern");
    let year = Some(2026);
    let page = json!({"total_results":4, "total_pages":1, "results":[
        {"id":1, "title":"One", "release_date":"2026-10-12"},
        {"id":2, "title":"Two", "release_date":"2026-06-14"},
        {"id":3, "title":"Three", "release_date":"2026-08-03"},
        {"id":4, "title":"The Lantern", "release_date":""}
    ]});
    let movies = data::candidates_for(Provider::Tmdb, &page, &titles[0], year, &titles).unwrap();
    assert_eq!(movies.len(), 3);
    assert_eq!(movies[2].id, "4");
    assert!(matching::has_plausible_match(&movies, &titles, year));
    assert!(confident_titles(&movies, &titles, year).is_none());
}

#[test]
fn shortened_search_needs_the_full_title_and_one_verified_year() {
    let year = Some(2026);
    for (original, equivalent, short) in [
        ("The Lantern", "The Lantern", "Lantern"),
        (
            "Spirits The Possession of Winter Manor",
            "Spirits: The Possession of Winter Manor",
            "The Possession of Winter Manor",
        ),
    ] {
        let names = scan::lookup_titles(original);
        let film = |name: &str, year| Movie {
            original: name.to_owned(),
            year,
            ..Movie::default()
        };
        let mut movies = vec![film(short, year), film(equivalent, Some(1967))];
        assert!(!matching::has_plausible_match(&movies, &names, year));
        assert_eq!(confident_titles(&movies, &names, year), None);
        movies.push(film(equivalent, year));
        assert!(matching::has_plausible_match(&movies, &names, year));
        assert!(!matching::competing(&movies, &names, year));
        assert_eq!(confident_titles(&movies, &names, year), Some(2));
        movies.push(film(equivalent, None));
        assert!(matching::competing(&movies, &names, year));
        assert_eq!(confident_titles(&movies, &names, year), None);
    }
}
