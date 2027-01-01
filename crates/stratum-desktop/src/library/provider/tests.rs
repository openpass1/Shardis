use super::*;
use serde_json::json;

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
            .search(Provider::Tmdb, "test-token", input, None)
            .await
            .unwrap_err();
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

#[tokio::test]
async fn bounded_response_checks_chunked_bodies_and_drops_server_messages() {
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    // Test only the generic body reader. The production client is HTTPS-only,
    // and no credential is needed or sent to this loopback server.
    async fn read(response: &str, limit: usize) -> Result<Vec<u8>, String> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = reqwest::Client::builder()
            .no_proxy()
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
            socket.write_all(response.as_bytes()).await.unwrap();
            socket.shutdown().await.unwrap();
        };
        let reader = bounded(
            client.get(format!("http://{address}")),
            limit,
            "application/json",
        );
        let (completed, result) = tokio::join!(timeout(Duration::from_secs(5), server), reader);
        completed.unwrap();
        result
    }

    let chunked = "HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=UTF-8\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n{\r\n1\r\n}\r\n0\r\n\r\n";
    assert_eq!(read(chunked, 2).await.unwrap(), b"{}");
    assert_eq!(read(chunked, 1).await.unwrap_err(), invalid_response());
    let bad_type = "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: 2\r\n\r\n{}";
    assert_eq!(read(bad_type, 2).await.unwrap_err(), invalid_response());
    let error = "HTTP/1.1 401 Unauthorized\r\nContent-Length: 6\r\n\r\nsecret";
    assert_eq!(read(error, 8).await.unwrap_err(), invalid_key());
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
        "overview":"Untagged fallback",
        "translations":{"id":550, "translations":[
            {"iso_639_1":"en","iso_3166_1":"US","data":{"title":"","overview":"American text"}},
            {"iso_639_1":"ru","iso_3166_1":"RU","data":{"title":"Бойцовский клуб","overview":"Описание"}},
            {"iso_639_1":"en","iso_3166_1":"GB","data":{"overview":"British text"}}
        ]}
    });
    let parse = |v: &Value| data::details(candidates[0].clone(), v);
    let movie = parse(&details).unwrap();
    assert_eq!(movie.overview_ru, "Описание");
    assert_eq!(movie.overview_en, "American text");
    assert_eq!(movie.original, "Fight Club");
    assert_eq!(movie.title_en, "Fight Club");
    assert_eq!(movie.runtime, Some(139));
    assert_eq!(movie.genres, ["Drama"]);
    assert_eq!(movie.imdb, "tt0137523");
    assert_eq!(movie.poster_url, format!("{TMDB_POSTERS}abc123.jpg"));
    assert_eq!(confident(&[movie], "Fight Club", Some(1999)), Some(0));
    details["translations"]["translations"][1]["data"]["overview"] = json!(" ");
    assert!(parse(&details).unwrap().overview_ru.is_empty());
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
        "posterUrlPreview":format!("{KP_PREVIEWS}301.jpg")
    });
    let page = json!({"total":1,"totalPages":1,"items":[details]});
    let candidates = data::candidates(Provider::Kinopoisk, &page, "Матрица", Some(1999)).unwrap();
    let movie = data::details(candidates[0].clone(), &details).unwrap();
    assert_eq!(movie.overview_ru, "Краткое описание");
    assert!(movie.overview_en.is_empty());
    assert_eq!(movie.title_en, "The Matrix");
    assert_eq!(movie.runtime, Some(136));
    assert_eq!(movie.genres, ["фантастика"]);
    assert_eq!(movie.poster_url, format!("{KP_PREVIEWS}301.jpg"));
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
