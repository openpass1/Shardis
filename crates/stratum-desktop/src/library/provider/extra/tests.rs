//! Offline fixtures only. Request builders are inspected, never sent.
use super::*;
use crate::library::RatingSource;
use serde_json::json;

const POSTER: &str = "https://image.openmoviedb.com/kinopoisk-images/17/abcdef-abcd-32/orig";
const CDN_POSTER: &str =
    "https://cdnrrviubnyuntopbez5.svc.cdn.yandex.net/get-kinopoisk-image/17/abcdef-abcd-32/600x900";
const FANART_URL: &str = "https://assets.fanart.tv/fanart/movies/77/movieposter/harbour-21.jpg";

fn known() -> Movie {
    Movie {
        provider: Provider::Wikimedia,
        id: "Q42".into(),
        imdb: "tt1234567".into(),
        tmdb_id: "77".into(),
        year: Some(2018),
        ..Movie::default()
    }
}

fn film() -> Value {
    json!({
        "id": 321,
        "type": "movie",
        "name": "Порт",
        "enName": "Harbour",
        "year": 2018,
        "movieLength": 120,
        "description": "Полное описание",
        "shortDescription": "Краткое",
        "ageRating": 16,
        "externalId": {"imdb": "tt1234567", "tmdb": 77, "kpHD": "134"},
        "countries": [{"name": "Канада"}],
        "genres": [{"name": "драма"}, {"name": "драма"}],
        "rating": {"imdb": 7.5, "kp": 7.4, "tmdb": 6.9},
        "votes": {"imdb": 89, "kp": 34, "tmdb": 5},
        "poster": {"url": POSTER, "previewUrl": "https://example.invalid/small.jpg"}
    })
}

#[test]
fn providers_and_credentials_are_not_interchangeable() {
    let http = Client::new().unwrap().http;
    let token = "test+secret&ignored=1";
    let key = Target::Token
        .request(&http, token)
        .unwrap()
        .build()
        .unwrap();
    assert_eq!(key.url().as_str(), "https://api.poiskkino.dev/v1.5/token");
    assert!(key.headers()["x-api-key"].is_sensitive());
    assert!(!format!("{key:?}").contains(token));
    let image = Target::Fanart("tt1234567")
        .request(&http, token)
        .unwrap()
        .build()
        .unwrap();
    assert!(image.headers().get("x-api-key").is_none());
    assert_eq!(image.url().host_str(), Some("webservice.fanart.tv"));
    assert_eq!(image.url().path(), "/v3.2/movies/tt1234567");
    assert_eq!(image.url().query_pairs().count(), 2);
    assert!(
        image
            .url()
            .query_pairs()
            .any(|(k, v)| k == "api_key" && v == token)
    );
    for endpoint in [Target::Fanart("55"), Target::Token] {
        assert!(endpoint.request(&http, "").is_err());
        let err = endpoint.request(&http, "test-secret\n").unwrap_err();
        assert!(!err.contains("test-secret"));
    }
    assert!(poiskkino::token_status(
        &json!({"requestsUsed": 7, "requestsRemaining": 0})
    ));
    assert!(!poiskkino::token_status(
        &json!({"requestsUsed": 7, "error": "failed"})
    ));
    assert!(!poiskkino::token_status(&json!({})));
}

#[test]
fn exact_queries_cannot_send_titles_or_accept_untrusted_path_components() {
    for invalid in [
        "",
        "0",
        "03",
        "tt172",
        "rt1234567",
        "3?x",
        "tt0123456#foo",
        "3/4",
        "..",
        "12%2F34",
    ] {
        assert!(Target::Poiskkino(invalid).url().is_err());
        assert!(Target::Tmdb(invalid).url().is_err());
        assert!(Target::Fanart(invalid).url().is_err());
    }
    let movie = known();
    let target = Target::lookup(Provider::Poiskkino, "private title", Some(&movie)).unwrap();
    assert_eq!(
        target.url().unwrap().as_str(),
        "https://api.poiskkino.dev/v1.5/movie?externalId.imdb=tt1234567"
    );
    assert!(Target::Title("C:\\film.mkv").url().is_err());
    let url = Target::Title("Port & phare").url().unwrap();
    assert_eq!(url.query_pairs().count(), 2);
    assert_eq!(url.query_pairs().last().unwrap().1, "Port & phare");
    let kp_only = Movie {
        provider: Provider::Kinopoisk,
        id: "44".into(),
        ..Movie::default()
    };
    assert!(Target::lookup(Provider::Poiskkino, "film", Some(&kp_only)).is_none());
    assert!(Target::lookup(Provider::Fanart, "film", Some(&kp_only)).is_none());
    assert!(Target::lookup(Provider::Fanart, "film", None).is_none());
}

async fn no_details(_: String) -> Result<Value, SearchError> {
    panic!("Unexpected second request")
}

// Current v1.5 list responses carry cursor flags and can omit externalId.
fn summary() -> Value {
    let mut movie = film();
    let row = movie.as_object_mut().unwrap();
    row.remove("externalId");
    row.remove("enName");
    row.insert("isSeries".to_owned(), json!(false));
    row.insert(
        "names".to_owned(),
        json!([{"language":"EN", "name":"Harbour"}]),
    );
    row.insert(
        "poster".to_owned(),
        json!({
            "url": CDN_POSTER,
            "previewUrl": CDN_POSTER.replace("600x900", "300x450")
        }),
    );
    movie
}

fn page(rows: Value) -> Value {
    json!({"limit":10, "docs":rows, "next": null, "prev": null, "hasNext":false, "hasPrev":false})
}

#[tokio::test]
async fn cursor_search_needs_one_movie_and_verifies_missing_external_id() {
    let response = page(json!([
        {"id": 13, "type":"tv-series", "isSeries":true},
        summary()
    ]));
    for target in [Target::Imdb("tt1234567"), Target::Tmdb("77")] {
        let results = poiskkino::by_id(&response, target, &known(), |id| async move {
            assert_eq!(id, "321");
            Ok(film())
        })
        .await
        .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].imdb, "tt1234567");
        assert_eq!(results[0].tmdb_id, "77");
    }
    let direct = poiskkino::by_id(&film(), Target::Poiskkino("321"), &known(), no_details)
        .await
        .unwrap();
    assert_eq!(direct.len(), 1);
    assert!(
        poiskkino::by_id(&film(), Target::Poiskkino("322"), &known(), no_details)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn exact_filter_is_never_proof_of_identity_by_itself() {
    let response = page(json!([summary()]));
    let mut wrong_id = film();
    wrong_id["id"] = json!(322);
    let mut wrong_external = film();
    wrong_external["externalId"]["tmdb"] = json!(78);
    let mut wrong_year = film();
    wrong_year["year"] = json!(2021);
    let mut missing_requested = film();
    missing_requested["externalId"]["imdb"] = Value::Null;
    for details in [
        Value::Null,
        summary(),
        missing_requested,
        wrong_id,
        wrong_external,
        wrong_year,
    ] {
        let results = poiskkino::by_id(
            &response,
            Target::Imdb("tt1234567"),
            &known(),
            |_| async move { Ok(details) },
        )
        .await
        .unwrap();
        assert!(results.is_empty());
    }
    let error = poiskkino::by_id(&response, Target::Imdb("tt1234567"), &known(), |_| async {
        Err(SearchError::Paused {
            message: String::new(),
            delay: Duration::from_secs(8),
        })
    })
    .await
    .unwrap_err();
    assert!(matches!(error, SearchError::Paused { .. }));
}

#[tokio::test]
async fn partial_or_ambiguous_results_never_trigger_a_detail_request() {
    let mut second = summary();
    second["id"] = json!(322);
    let mut conflict = summary();
    conflict["externalId"] = json!({"imdb": "tt7654321"});
    let mut partial = page(json!([summary()]));
    partial["hasNext"] = json!(true);
    for data in [
        page(json!([])),
        page(json!([summary(), second])),
        page(json!([summary(), summary()])),
        page(json!([summary(), {"id": 456}])),
        page(json!([conflict])),
        partial,
    ] {
        let rows = poiskkino::by_id(&data, Target::Tmdb("77"), &known(), no_details)
            .await
            .unwrap();
        assert!(rows.is_empty());
    }
}

#[test]
fn cursor_title_matches_a_complete_page_and_keeps_a_safe_preview() {
    let read =
        |response: &Value| poiskkino::by_title(response, "Harbour", Some(2018), &[]).unwrap();
    let data = page(json!([summary()]));
    let results = read(&data);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].title_en, "Harbour");
    assert_eq!(results[0].poster_url, CDN_POSTER);
    assert_eq!(
        results[0].poster_alternatives,
        vec![(
            Provider::Poiskkino,
            CDN_POSTER.replace("600x900", "300x450")
        )]
    );
    assert!(!results[0].incomplete_search);
    for (field, value) in [
        ("hasNext", json!(true)),
        ("hasPrev", json!(true)),
        ("hasNext", Value::Null),
        ("prev", json!("cursor")),
        ("next", json!("cursor")),
        ("pages", json!(2)),
        ("total", json!(6)),
        ("page", json!(2)),
    ] {
        let mut partial = data.clone();
        partial[field] = value;
        assert!(read(&partial)[0].incomplete_search, "{field}");
    }
    assert!(read(&json!({"docs":[summary()]}))[0].incomplete_search);
}

#[test]
fn manual_candidates_sort_by_year_before_applying_the_limit() {
    let mut rows = vec![];
    for (i, year) in [Some(2001), Some(2005), Some(2008), None, Some(2018)]
        .into_iter()
        .enumerate()
    {
        let mut movie = film();
        movie["year"] = json!(year);
        movie["id"] = json!(i + 1);
        if year == Some(2018) {
            movie["enName"] = json!("Another title");
        }
        rows.push(movie);
    }
    let result = poiskkino::by_title(&page(json!(rows)), "Harbour", Some(2018), &[]).unwrap();
    assert_eq!(
        result.iter().map(|m| m.year).collect::<Vec<_>>(),
        [Some(2018), None, Some(2008)]
    );
    assert!(result.iter().all(|m| m.incomplete_search));
}

#[tokio::test]
async fn verified_poiskkino_result_has_separate_ids_and_scores() {
    let mut movie = known();
    async fn read(old: &Movie, item: Value) -> Vec<Movie> {
        let doc = json!({"docs":[item], "total":1, "pages":1});
        poiskkino::by_id(&doc, Target::Imdb("tt1234567"), old, no_details)
            .await
            .unwrap()
    }
    let items = read(&movie, film()).await;
    assert_eq!(items.len(), 1);
    let item = &items[0];
    assert_eq!(item.poiskkino_id(), "321");
    assert!(item.kinopoisk_id().is_empty());
    assert_eq!(item.tmdb_id(), "77");
    assert_eq!(item.overview_ru, "Полное описание");
    assert!(!item.short_ru && item.overview_en.is_empty());
    assert_eq!(item.poster_url, POSTER);
    assert_eq!(item.poster_provider, Some(Provider::Poiskkino));
    assert_eq!(item.genres, ["драма"]);
    assert_eq!(item.ratings.len(), 3);
    let imdb = item
        .ratings
        .iter()
        .find(|r| r.source == RatingSource::Imdb)
        .unwrap();
    assert_eq!((imdb.tenths, imdb.votes), (75, Some(89)));
    let mut other = film();
    other["externalId"]["imdb"] = json!("tt9999999");
    assert!(read(&movie, other).await.is_empty());
    movie.tmdb_id = "88".into();
    assert!(read(&movie, film()).await.is_empty());
}

#[test]
fn poiskkino_never_infers_uniqueness_from_truncated_search_results() {
    let options = |rows: Value, pages: usize| {
        let data = json!({"total": rows.as_array().unwrap().len(),"pages":pages,"docs":rows});
        poiskkino::by_title(&data, "Harbour", Some(2018), &["Harbour".into()]).unwrap()
    };
    let mut other = film();
    other["type"] = json!("tv-series");
    let one = options(json!([other, film()]), 1);
    assert_eq!(one.len(), 1);
    assert!(!one[0].incomplete_search);
    assert!(options(json!([film()]), 2)[0].incomplete_search);
    assert!(options(json!([film(), {"type":"movie"}]), 1)[0].incomplete_search);
    let mut short = film();
    short["description"] = Value::Null;
    short["votes"]["kp"] = json!(0);
    short["poster"]["url"] = json!("https://example.invalid/no.png");
    let result = options(json!([short]), 1);
    assert!(result[0].short_ru && result[0].poster_url.is_empty());
    assert_eq!(result[0].ratings.len(), 2);
}

#[test]
fn fanart_uses_verified_ids_and_prefers_localized_full_posters() {
    let mut response = json!({
        "tmdb_id":"77", "imdb_id":"tt1234567",
        "moviebackground":[{"url":FANART_URL}],
        "movieposter":[
            {"url":"https://assets.fanart.tv/fanart/english.jpg","lang":"en","likes":"35"},
            {"url":"https://assets.fanart.tv/fanart/movies/78/movieposter/other.jpg","lang":"ru","likes":300},
            {"url":FANART_URL.replace("/fanart/", "/bigpreview/"),"lang":"ru","likes":"2","width":"1000","height":"1426"},
            {"url":"https://assets.fanart.tv/fanart/wide.jpg","lang":"ru","width":1500,"height":920}
        ]
    });
    let poster = fanart::poster(&response, &known(), false).unwrap();
    assert_eq!(poster.poster_url, FANART_URL);
    assert_eq!(poster.poster_provider, Some(Provider::Fanart));
    assert_eq!(
        poster.poster_alternatives,
        vec![(
            Provider::Fanart,
            "https://assets.fanart.tv/fanart/english.jpg".to_owned()
        )]
    );
    assert!(
        fanart::poster(&response, &known(), true)
            .unwrap()
            .poster_url
            .ends_with("/english.jpg")
    );
    response["imdb_id"] = json!("tt7654321");
    assert!(fanart::poster(&response, &known(), false).is_none());
    response["imdb_id"] = json!("tt1234567");
    response["tmdb_id"] = json!("88");
    assert!(fanart::poster(&response, &known(), false).is_none());
    response["tmdb_id"] = json!(77);
    response["movieposter"] = json!([]);
    assert!(fanart::poster(&response, &known(), false).is_none());
}

#[test]
fn poster_routes_allow_only_the_expected_hosts_and_shapes() {
    assert!(allowed_poster(Provider::Poiskkino, POSTER));
    assert!(allowed_poster(Provider::Poiskkino, CDN_POSTER));
    assert!(!allowed_poster(
        Provider::Poiskkino,
        &CDN_POSTER.replace("cdnrrviubnyuntopbez5", "other")
    ));
    assert!(allowed_poster(Provider::Fanart, FANART_URL));
    assert!(!allowed_poster(Provider::Fanart, POSTER));
    assert!(!allowed_poster(Provider::Poiskkino, FANART_URL));
    for original in [POSTER, CDN_POSTER, FANART_URL] {
        for url in [
            original.replace("https:", "http:"),
            original.replace("https://", "https://name@"),
            original.replace("https://", "https://example.invalid/"),
            original
                .replace("/movies/", "/%2e%2e/movies/")
                .replace("/17/", "/../17/"),
            format!("{original}?api_key=x"),
            format!("{original}#fragment"),
        ] {
            assert!(!allowed_poster(Provider::Poiskkino, &url));
            assert!(!allowed_poster(Provider::Fanart, &url));
        }
    }
}

#[test]
fn fanart_fallback_is_bounded_and_only_rewrites_validated_assets() {
    let big = FANART_URL.replace("/fanart/", "/bigpreview/");
    let small = FANART_URL.replace("/fanart/", "/preview/");
    assert_eq!(fanart_fallback(FANART_URL).as_deref(), Some(big.as_str()));
    assert_eq!(fanart_fallback(&big).as_deref(), Some(small.as_str()));
    assert!(fanart_fallback(&small).is_none());
    assert!(fanart_fallback(POSTER).is_none());
    assert!(fanart_fallback(&format!("{FANART_URL}?test=true")).is_none());
    assert!(fanart_fallback(&FANART_URL.replace("movieposter", "moviebackground")).is_none());
}

#[test]
fn fanart_keeps_only_two_distinct_alternatives() {
    let reply = json!({"tmdb_id":77, "movieposter":[
        {"url":FANART_URL,"lang":"ru","likes":12},
        {"url":FANART_URL.replace("/fanart/", "/preview/"),"lang":"ru","likes":11},
        {"url":"https://assets.fanart.tv/fanart/en.jpg","lang":"en","likes":100},
        {"url":"https://assets.fanart.tv/fanart/blank.jpg","lang":"00","likes":1},
        {"url":"https://assets.fanart.tv/fanart/local.jpg","lang":"ru","likes":10}
    ]});
    let poster = fanart::poster(&reply, &known(), false).unwrap();
    assert_eq!(poster.poster_url, FANART_URL);
    assert_eq!(poster.poster_alternatives.len(), 2);
    assert!(poster.poster_alternatives[0].1.ends_with("local.jpg"));
    assert!(poster.poster_alternatives[1].1.ends_with("blank.jpg"));
}

#[tokio::test]
async fn fanart_key_check_reports_api_image_and_decoder_separately() {
    async fn no_image(_: String) -> Option<Vec<u8>> {
        panic!("No asset should be downloaded")
    }
    let sample = FANART_URL.replace("/77/", "/550/");
    let mut reply = json!({"tmdb_id":77, "movieposter":[{"url":sample}]});
    assert!(fanart::check(&reply, no_image).await.is_err());
    reply["tmdb_id"] = json!(550);
    let denied = fanart::check(&reply, |url| async move {
        assert_eq!(url, sample);
        assert!(!url.contains('?'));
        None
    })
    .await
    .unwrap()
    .unwrap();
    let corrupt = fanart::check(&reply, |_| async { Some(vec![0xff, 0xd8, 0xff, 0]) })
        .await
        .unwrap()
        .unwrap();
    assert_ne!(denied, corrupt);
    let success = fanart::check(&reply, |_| async {
        let mut bytes = std::io::Cursor::new(Vec::new());
        image::RgbImage::new(4, 6)
            .write_to(&mut bytes, image::ImageFormat::Png)
            .unwrap();
        Some(bytes.into_inner())
    })
    .await
    .unwrap();
    assert!(success.is_none());
    reply["movieposter"] = json!([{"url":"https://bad.example/p.jpg"}]);
    let missing = fanart::check(&reply, no_image).await.unwrap().unwrap();
    assert_ne!(missing, denied);
}
