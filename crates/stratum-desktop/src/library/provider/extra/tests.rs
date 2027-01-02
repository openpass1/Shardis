//! Offline fixtures only. Request builders are inspected, never sent.
use super::*;
use crate::library::RatingSource;
use serde_json::json;

const POSTER: &str = "https://image.openmoviedb.com/kinopoisk-images/17/abcdef-abcd-32/orig";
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
        "https://api.poiskkino.dev/v1.5/movie?page=1&limit=20&externalId.imdb=tt1234567"
    );
    assert!(Target::Title("C:\\film.mkv").url().is_err());
    let url = Target::Title("Port & phare").url().unwrap();
    assert_eq!(url.query_pairs().count(), 3);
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

#[test]
fn verified_poiskkino_result_has_separate_ids_and_scores() {
    let mut movie = known();
    let read = |old: &Movie, item: Value| {
        let doc = json!({"docs":[item], "total":1, "pages":1});
        poiskkino::results(&doc, Target::Imdb("tt1234567"), None, &[], Some(old)).unwrap()
    };
    let items = read(&movie, film());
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
    assert!(read(&movie, other).is_empty());
    movie.tmdb_id = "88".into();
    assert!(read(&movie, film()).is_empty());
}

#[test]
fn poiskkino_never_infers_uniqueness_from_truncated_search_results() {
    let options = |rows: Value, pages: usize| {
        let data = json!({"total": rows.as_array().unwrap().len(),"pages":pages,"docs":rows});
        poiskkino::results(
            &data,
            Target::Title("Harbour"),
            Some(2018),
            &["Harbour".into()],
            None,
        )
        .unwrap()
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
    assert!(allowed_poster(Provider::Fanart, FANART_URL));
    assert!(!allowed_poster(Provider::Fanart, POSTER));
    assert!(!allowed_poster(Provider::Poiskkino, FANART_URL));
    for original in [POSTER, FANART_URL] {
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
