use super::*;
use serde_json::json;

const THUMB: &str =
    "https://upload.wikimedia.org/wikipedia/commons/thumb/a/ab/Example.jpg/330px-Example.jpg";

fn statement(value: Value) -> Value {
    json!({"rank":"normal", "mainsnak":{"snaktype":"value","datavalue":{"value":value}}})
}

fn entity(id: &str, year: i32) -> Value {
    json!({
        "id":id,
        "labels":{"en":{"language":"en","value":"Solaris"}, "ru":{"language":"ru","value":"Солярис"}},
        "sitelinks":{"enwiki":{"title":"Solaris (1972 film)"},"ruwiki":{"title":"Солярис (фильм, 1972)"}},
        "claims":{
            "P31":[statement(json!({"id":"Q11424"}))],
            "P577":[statement(json!({"time":format!("+{year}-03-01T00:00:00Z"),"precision":11}))],
            "P1476":[statement(json!({"language":"ru","text":"Солярис"}))],
            "P345":[statement(json!("tt0069293"))],
            "P2603":[statement(json!("43911"))],
            "P3383":[statement(json!("Example.jpg"))],
            "P18":[statement(json!("Landscape.png"))],
        }
    })
}

fn results(entities: Value, complete: bool) -> Vec<Candidate> {
    let ids = entities
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    let reply: Reply = serde_json::from_value(json!({"entities":entities})).unwrap();
    let mut coverage = if complete {
        data::Coverage::Full
    } else {
        data::Coverage::Partial
    };
    let items = data::collect_candidates(reply, &ids, &mut coverage).unwrap();
    data::finish(items, coverage, "Солярис", Some(1972))
}

#[test]
fn manual_results_prioritize_requested_year_before_limiting_the_list() {
    let mut unknown = entity("Q2", 1972);
    unknown["claims"]["P577"] = json!([]);
    let mut other = entity("Q3", 1972);
    other["claims"]["P1476"] = json!([]);
    other["labels"]["ru"]["value"] = json!("Другая картина");
    other["labels"]["en"]["value"] = json!("Other film");
    let items = results(
        json!({
            "Q1":entity("Q1", 2001),
            "Q2":unknown,
            "Q3":other,
            "Q4":entity("Q4", 1972)
        }),
        false,
    );
    let ids = items
        .iter()
        .map(|c| c.movie.id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(ids, ["Q4", "Q3", "Q2"]);
    assert!(items.iter().all(|c| c.movie.incomplete_search));
}

#[test]
fn a_noisy_page_allows_punctuation_only_with_full_title_verified_id_and_year() {
    let mut film = entity("Q1", 1972);
    film["claims"]["P2603"] = json!([]);
    film["claims"]["P345"] = json!([]);
    film["claims"]["P4947"] = json!([statement(json!("123456"))]);
    film["labels"]["en"]["value"] = json!("Solaris: A Return");
    let mut items = results(json!({"Q1":film}), true);
    let coverage = data::Coverage::Relevant;
    let query = "Solaris A Return";
    assert_eq!(
        data::confirmed(&items, coverage, query, Some(1972)),
        Some(0)
    );
    for (title, year) in [
        (query, None),
        (query, Some(2001)),
        ("Solyaris", Some(1972)),
        ("A Return", Some(1972)),
    ] {
        assert_eq!(data::confirmed(&items, coverage, title, year), None);
    }
    assert_eq!(
        data::confirmed(&items, data::Coverage::Partial, query, Some(1972)),
        None
    );
    items[0].movie.tmdb_id.clear();
    assert_eq!(data::confirmed(&items, coverage, query, Some(1972)), None);
}

#[test]
fn noisy_search_checks_all_contenders_before_auto_selection() {
    let mut rows = (1..=18)
        .map(|id| {
            json!({"id":format!("Q{id}"),"label":"Solaris",
        "match":{"text":"Солярис"},"description":"album by a band"})
        })
        .collect::<Vec<_>>();
    for (id, year) in [(19, 2002), (20, 1972)] {
        rows.push(json!({"id":format!("Q{id}"),"label":"Solaris",
            "match":{"text":"Солярис"},"description":format!("{year} science fiction film")}));
    }
    let page = serde_json::from_value(json!({"search":rows,"search-continue":20})).unwrap();
    let (ids, coverage) = data::select_ids(&page, "Солярис", Some(1972)).unwrap();
    assert_eq!(ids[0], "Q20");
    let select = |first: Value, second: Value| {
        let mut batch = json!({"Q20":first, "Q19":second});
        for id in &ids[2..] {
            batch[id] = json!({"id":id, "claims":{"P31":[statement(json!({"id":"Q482994"}))]}});
        }
        let reply = serde_json::from_value(json!({"entities":batch})).unwrap();
        let mut coverage = coverage;
        let items = data::collect_candidates(reply, &ids, &mut coverage).unwrap();
        data::finish(items, coverage, "Солярис", Some(1972))
    };
    let single = select(entity("Q20", 1972), entity("Q19", 2002));
    assert_eq!(single.len(), 1);
    assert!(!single[0].movie.incomplete_search);
    let duplicate = select(entity("Q20", 1972), entity("Q19", 1972));
    assert_eq!(duplicate.len(), 2);
    assert!(duplicate.iter().all(|c| c.movie.incomplete_search));
    let mut anonymous = entity("Q20", 1972);
    anonymous["claims"]["P2603"] = json!([]);
    anonymous["claims"]["P345"] = json!([]);
    assert!(
        select(anonymous, entity("Q19", 2002))[0]
            .movie
            .incomplete_search
    );

    // More exact film candidates than we can fully verify in two requests.
    let page = serde_json::from_value(json!({"search":(1..=13).map(|n| json!({
        "id":format!("Q{n}"), "label":"Solaris", "description":"1972 film"
    })).collect::<Vec<_>>()}))
    .unwrap();
    assert!(data::select_ids(&page, "Solaris", Some(1972)).unwrap().1 == data::Coverage::Partial);
}

#[tokio::test]
async fn checks_only_remaining_contenders_before_approving_a_noisy_result() {
    async fn lookup(count: usize, scenario: &str) -> (usize, Vec<Candidate>) {
        let rows: Vec<_> = (1..=count)
            .map(|n| {
                json!({
                    "id":format!("Q{n}"), "label":"Solaris", "description":"science fiction film"
                })
            })
            .collect();
        let page = serde_json::from_value(json!({"search":rows,"search-continue":20})).unwrap();
        let (ids, coverage) = data::select_ids(&page, "Solaris", Some(2026)).unwrap();
        let mut calls = 0;
        let choices = check_candidates(
            &ids,
            coverage,
            &mut None,
            "Solaris",
            Some(2026),
            |url, budget| {
                calls += 1;
                let attempt = calls;
                async move {
                    assert!(attempt <= 2);
                    assert_eq!(
                        budget,
                        if attempt == 1 {
                            ENTITIES_LIMIT
                        } else {
                            ENTITIES_LIMIT - 4000
                        }
                    );
                    let params: BTreeMap<_, _> = url.query_pairs().collect();
                    let requested: Vec<_> = params["ids"].split('|').collect();
                    assert!((1..=6).contains(&requested.len()));
                    if attempt == 2 && scenario == "failed" {
                        return Err(Error::Service(unavailable()));
                    }
                    let mut entities = json!({});
                    for id in requested {
                        let year = match (id, scenario) {
                            ("Q1", "wrong_year") => 2001,
                            ("Q1", _) | ("Q2", "early_duplicate") | ("Q7", "duplicate") => 2026,
                            _ => 1972,
                        };
                        let mut row = entity(id, year);
                        match (id, scenario) {
                            ("Q7", "missing") => continue,
                            ("Q7", "untitled") => {
                                row["claims"]["P1476"] = json!([]);
                                row["labels"] = json!({});
                                row["sitelinks"] = json!({});
                            }
                            ("Q7", "unknown_year") => row["claims"]["P577"] = json!([]),
                            ("Q1", "no_id") => {
                                row["claims"]["P345"] = json!([]);
                                row["claims"]["P2603"] = json!([]);
                            }
                            _ => (),
                        }
                        entities[id] = row;
                    }
                    let mut reply: Reply =
                        serde_json::from_value(json!({"entities":entities})).unwrap();
                    reply.bytes_read = if scenario == "limit" {
                        ENTITIES_LIMIT
                    } else {
                        4000
                    };
                    Ok(reply)
                }
            },
        )
        .await
        .unwrap();
        (calls, choices)
    }
    for (count, expected_calls) in [(6, 1), (7, 2), (12, 2)] {
        let (calls, choices) = lookup(count, "unique").await;
        assert_eq!(calls, expected_calls);
        assert_eq!(choices.len(), 1);
        assert_eq!(choices[0].movie.id, "Q1");
        assert!(!choices[0].movie.incomplete_search);
    }
    for (count, scenario, expected_calls) in [
        (7, "duplicate", 2),
        (7, "unknown_year", 2),
        (7, "missing", 2),
        (7, "untitled", 2),
        (7, "failed", 2),
        (7, "no_id", 1),
        (7, "wrong_year", 1),
        (7, "early_duplicate", 1),
        (7, "limit", 1),
        (13, "unique", 1),
    ] {
        let (calls, choices) = lookup(count, scenario).await;
        assert_eq!(calls, expected_calls, "{scenario}");
        assert!(!choices.is_empty());
        assert!(
            choices.iter().all(|c| c.movie.incomplete_search),
            "{scenario}"
        );
    }
}

#[test]
fn title_fallback_requires_the_same_known_release_year_and_a_film_suffix() {
    let mut film = entity("Q1", 1972);
    film["labels"] = json!({});
    film["claims"]["P1476"] = json!([]);
    let found = results(json!({"Q1":film}), true);
    assert_eq!(found[0].movie.title_ru, "Солярис");
    assert_eq!(found[0].movie.title_en, "Solaris");
    assert!(!found[0].movie.incomplete_search);
    film["sitelinks"]["ruwiki"]["title"] = json!("Солярис (фильм, 2002)");
    film["sitelinks"]["enwiki"]["title"] = json!("Solaris (1972 novel)");
    assert!(results(json!({"Q1":film}), true).is_empty());
    film["sitelinks"]["enwiki"]["title"] = json!("Solaris (1972 film)");
    film["claims"]["P577"] = json!([]);
    assert!(results(json!({"Q1":film}), true).is_empty());
}

#[test]
fn duration_units_and_large_references() {
    for (unit, amount, expected) in [
        ("Q7727", "+164", Some(164)),
        ("Q11574", "+9840", Some(164)),
        ("Q25235", "+2.5", Some(150)),
        ("Q999", "+164", None),
        ("Q7727", "-10", None),
    ] {
        let mut item = entity("Q1", 1972);
        item["claims"]["P2047"] = json!([statement(json!({
            "unit":format!("http://www.wikidata.org/entity/{unit}"),"amount":amount
        }))]);
        let found = results(json!({"Q1":item}), true);
        assert_eq!(found[0].movie.runtime, expected);
    }
    let mut item = entity("Q1", 1972);
    item["claims"]["P31"][0]["references"] = json!([{"unrelated":"x".repeat(JSON_LIMIT + 50)}]);
    let body = serde_json::to_vec(&json!({"entities":{"Q1":item}})).unwrap();
    assert!(body.len() > JSON_LIMIT && body.len() < ENTITIES_LIMIT);
    let reply: Reply = serde_json::from_slice(&body).unwrap();
    assert_eq!(reply.entities.unwrap().len(), 1);
}

#[test]
fn requests_use_fixed_hosts_and_encode_titles() {
    assert!(api("https://other.invalid", "query").is_err());
    let url = search_url("Солярис & #1", false).unwrap();
    assert_eq!(url.host_str(), Some("www.wikidata.org"));
    assert_eq!(url.path(), "/w/api.php");
    let params: BTreeMap<_, _> = url.query_pairs().collect();
    assert_eq!(params["search"], "Солярис & #1");
    assert_eq!(params["language"], "ru");
    assert!(!params.contains_key("token"));
    let items = results(json!({"Q1":entity("Q1", 1972)}), true);
    for (english, host) in [(true, "en.wikipedia.org"), (false, "ru.wikipedia.org")] {
        let query = article_query(&items, english).unwrap().unwrap();
        assert_eq!(query.host_str(), Some(host));
        let params: BTreeMap<_, _> = query.query_pairs().collect();
        assert!(params["prop"].split('|').any(|p| p == "pageimages"));
        assert_eq!(params["pilicense"], "free");
        assert_eq!(params["piprop"], "name");
        let article = items[0].article(english);
        assert!(
            query
                .query_pairs()
                .any(|(k, v)| k == "titles" && v == article)
        );
        let link = Url::parse(&article_url(article, english).unwrap()).unwrap();
        assert_eq!(link.host_str(), Some(host));
        assert!(link.path().starts_with("/wiki/"));
    }
    for name in ["", "..", "Bad|Name", "https://other.invalid", "a#b", "a\nb"] {
        assert!(article_url(name, false).is_none());
    }
    assert_eq!(
        images::query(&items).unwrap().unwrap().host_str(),
        Some("commons.wikimedia.org")
    );
}

#[tokio::test]
async fn invalid_input_and_cooldown_stop_before_network_access() {
    let client = Client::new().unwrap();
    client.next_wiki.lock().await.pace.hold(
        Instant::now(),
        pace::Reason::Rate,
        Some(Duration::from_secs(60)),
        &mut media::WikiRequest::default(),
    );
    for bad in ["Private.mkv", r"C:\Private\Movie", "magnet:?xt=private"] {
        let error = search(&client, bad, None).await.unwrap_err();
        assert!(matches!(error, Error::Item(_)));
        assert!(!error.into_message().contains(bad));
    }
    let error = search(&client, "Private query", Some(2000))
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::Paused{delay,..} if delay > Duration::from_secs(55) && delay <= Duration::from_secs(60))
    );
    assert_eq!(error.into_message(), limited());
}

#[test]
fn selects_movies_only_and_requires_unambiguous_complete_results() {
    let mut series = entity("Q2", 1972);
    series["claims"]["P31"][0] = statement(json!({"id":"Q5398426"}));
    let input = json!({"Q1":entity("Q1",1972), "Q2":series, "Q3":entity("Q3",2002)});
    let found = results(input.clone(), true);
    assert_eq!(found.len(), 1);
    let m = &found[0].movie;
    assert!(!m.incomplete_search);
    assert_eq!(m.id, "Q1");
    assert_eq!(m.year, Some(1972));
    assert_eq!(m.title_en, "Solaris");
    assert_eq!(m.original, "Солярис");
    assert_eq!(m.kp_id, "43911");
    assert_eq!(m.imdb, "tt0069293");
    assert_eq!(found[0].images, ["Example.jpg", "Landscape.png"]);
    assert!(
        results(input, false)
            .iter()
            .all(|c| c.movie.incomplete_search)
    );
    let duplicates = results(json!({"Q1":entity("Q1",1972),"Q2":entity("Q2",1972)}), true);
    assert_eq!(duplicates.len(), 2);
    assert!(duplicates.iter().all(|c| c.movie.incomplete_search));
}

#[test]
fn ignores_deprecated_claims_conflicting_ids_and_wrong_languages() {
    let mut item = entity("Q1", 1972);
    item["claims"]["P2603"][0]["rank"] = json!("deprecated");
    item["claims"]["P345"]
        .as_array_mut()
        .unwrap()
        .push(statement(json!("tt1234567")));
    item["claims"]["P577"][0]["mainsnak"]["datavalue"]["value"]["precision"] = json!(8);
    item["labels"]["ru"]["language"] = json!("en");
    let found = results(json!({"Q1":item}), true);
    let m = &found[0].movie;
    assert!(m.kp_id.is_empty() && m.imdb.is_empty() && m.title_ru.is_empty());
    assert_eq!(m.year, None);
    assert!(m.incomplete_search);
}

#[test]
fn tmdb_id_requires_one_unambiguous_active_movie_identifier() {
    let mut deprecated = statement(json!("999"));
    deprecated["rank"] = json!("deprecated");
    let good = statement(json!("123456"));
    for (claims, expected) in [
        (json!([good, good, deprecated]), "123456"),
        (json!([good, statement(json!("987"))]), ""),
        (json!([deprecated]), ""),
        (json!([statement(json!("0"))]), ""),
        (json!([statement(json!("000123"))]), ""),
        (json!([statement(json!("1234567890123"))]), ""),
        (json!([statement(json!("tv/123"))]), ""),
        (json!([statement(json!(123))]), ""),
        (json!([]), ""),
    ] {
        let mut item = entity("Q1", 1972);
        item["claims"]["P4947"] = claims;
        item["claims"]["P4983"] = json!([statement(json!("345"))]);
        let found = results(json!({"Q1":item}), true);
        assert_eq!(found[0].movie.tmdb_id, expected);
    }
}

#[test]
fn keeps_article_language_and_id_together() {
    let mut items = results(json!({"Q1":entity("Q1", 1972)}), true);
    let mut page = json!({"ns":0, "title":"Solaris (1972 film)", "pagelanguage":"en",
        "pageprops":{"wikibase_item":"Q1"}, "extract":"English introduction."});
    data::apply_excerpts(&mut items, &json!({"pages":[page]}), true);
    assert_eq!(items[0].movie.overview_en, "English introduction.");
    page["title"] = json!("Солярис (фильм, 1972)");
    data::apply_excerpts(&mut items, &json!({"pages":[page]}), false);
    assert!(items[0].movie.overview_ru.is_empty());
    page["pagelanguage"] = json!("ru");
    page["pageprops"]["wikibase_item"] = json!("Q2");
    data::apply_excerpts(&mut items, &json!({"pages":[page]}), false);
    assert!(items[0].movie.overview_ru.is_empty());
    page["pageprops"]["wikibase_item"] = json!("Q1");
    page["extract"] = json!("Вступление на русском.");
    data::apply_excerpts(&mut items, &json!({"pages":[page]}), false);
    assert_eq!(items[0].movie.overview_ru, "Вступление на русском.");
}

#[test]
fn keeps_the_full_introduction_but_never_requests_the_rest_of_the_article() {
    let mut items = results(json!({"Q1":entity("Q1", 1972)}), true);
    for (english, lang) in [(true, "en"), (false, "ru")] {
        let url = article_query(&items, english).unwrap().unwrap();
        let params: BTreeMap<_, _> = url.query_pairs().collect();
        assert_eq!(params["exintro"], "1");
        assert_eq!(params["explaintext"], "1");
        assert!(!params.contains_key("exchars") && !params.contains_key("exsentences"));
        let extract = format!("{}End / Конец", "Introduction. Введение.\n\n".repeat(900));
        let query = json!({"pages":[{
            "ns":0, "title":items[0].article(english), "pagelanguage":lang,
            "pageprops":{"wikibase_item":"Q1"}, "extract":extract
        }]});
        assert!(serde_json::to_vec(&query).unwrap().len() < JSON_LIMIT);
        data::apply_excerpts(&mut items, &query, english);
        let movie = &items[0].movie;
        let actual = if english {
            &movie.overview_en
        } else {
            &movie.overview_ru
        };
        assert_eq!(actual, &extract);
    }
}

#[test]
fn translates_genres_and_countries_with_one_optional_batch() {
    let mut first = entity("Q1", 1972);
    let mut second = entity("Q2", 1972);
    let q = |id: &str| statement(json!({"id":id}));
    first["claims"]["P136"] = json!([q("Q10"), q("Q10"), q("Q20"), q("Q99")]);
    first["claims"]["P136"][3]["rank"] = json!("deprecated");
    first["claims"]["P495"] = json!([q("Q30"), q("Q40"), q("Q5|Q6")]);
    second["claims"]["P136"] = json!([q("Q10")]);
    let entities = json!({"Q1":first, "Q2":second});
    let reply: Reply = serde_json::from_value(json!({"entities":{
        "Q10":{"id":"Q10", "labels":{"ru":{"language":"ru","value":"драма"},
            "en":{"language":"en","value":"drama"}}},
        "Q20":{"id":"Q20", "labels":{"ru":{"language":"fr","value":"incorrect"},
            "en":{"language":"en","value":"science fiction"}}},
        "Q30":{"id":"Q30", "labels":{"ru":{"language":"ru","value":"СССР"}}},
        "Q40":{"id":"Q41", "labels":{"en":{"language":"en","value":"wrong entity"}}}
    }}))
    .unwrap();
    let mut labels = data::Labels::default();
    for (english, genre) in [(false, "драма"), (true, "drama")] {
        let mut items = results(entities.clone(), true);
        let query = labels.query(&items).unwrap();
        let params: BTreeMap<_, _> = query.query_pairs().collect();
        assert_eq!(query.host_str(), Some("www.wikidata.org"));
        // The second film can reuse only verified labels. Q40 came back
        // with a different entity ID and must still be requested.
        assert_eq!(
            params["ids"],
            if english { "Q40" } else { "Q10|Q20|Q30|Q40" }
        );
        assert_eq!(params["props"], "labels");
        assert_eq!(params["languages"], "ru|en");
        let before = items[0].movie.clone();
        labels.remember(&items, &Reply::default());
        assert_eq!(before, items[0].movie);
        labels.remember(&items, &reply);
        labels.apply(&mut items, english);
        assert!(labels.query(&items[1..]).is_none());
        assert_eq!(items[0].movie.genres, [genre, "science fiction"]);
        assert_eq!(items[0].movie.countries, ["СССР"]);
        assert_eq!(items[1].movie.genres, [genre]);
        assert!(items[1].movie.countries.is_empty());
    }
    let none = results(json!({"Q1":entity("Q1",1972)}), true);
    assert!(labels.query(&none).is_none());
}

#[test]
fn accepts_only_named_commons_thumbnails_with_explicit_free_licensing() {
    let mut items = results(json!({"Q1":entity("Q1",1972)}), true);
    let mut info = json!({"thumburl":THUMB, "extmetadata":{
        "LicenseShortName":{"value":"CC0"},
        "LicenseUrl":{"value":"https://creativecommons.org/publicdomain/zero/1.0/"},
        "AttributionRequired":{"value":"False"}
    }});
    let pages =
        |item: &Value| json!({"pages":[{"ns":6, "title":"File:Example.jpg", "imageinfo":[item]}]});
    for (key, value) in [
        ("LicenseShortName", "CC BY-SA 4.0"),
        ("LicenseUrl", "https://other.invalid"),
        ("NonFree", "true"),
        ("AttributionRequired", "True"),
        ("Restrictions", "trademark"),
        ("DeletionReason", "copyright"),
    ] {
        let mut bad = info.clone();
        bad["extmetadata"][key] = json!({"value":value});
        images::apply(&mut items, &pages(&bad));
        assert!(items[0].movie.poster_url.is_empty(), "{key}");
    }
    images::apply(&mut items, &pages(&info));
    assert_eq!(items[0].movie.poster_url, THUMB);
    items[0].movie.poster_url.clear();
    info["thumburl"] = json!(THUMB.replace("Example", "Other"));
    images::apply(&mut items, &pages(&info));
    assert!(items[0].movie.poster_url.is_empty());
}

#[test]
fn restricted_poster_can_fall_back_to_public_domain_image() {
    let mut items = results(json!({"Q1":entity("Q1",1972)}), true);
    let backup = THUMB.replace("Example.jpg", "Landscape.png");
    let mut query = json!({"pages":[
        {"ns":6, "title":"File:Example.jpg", "imageinfo":[{"thumburl":THUMB}]},
        {"ns":6, "title":"File:Landscape.png", "imageinfo":[{
            "thumburl":backup, "extmetadata":{
                "LicenseShortName":{"value":"Public domain"},
                "Copyrighted":{"value":"False"},
                "AttributionRequired":{"value":"False"}
            }
        }]}
    ]});
    images::apply(&mut items, &query);
    assert_eq!(items[0].movie.poster_url, backup);
    items[0].movie.poster_url.clear();
    query["pages"][1]["imageinfo"][0]["extmetadata"]["NonFree"] = json!({"value":true});
    images::apply(&mut items, &query);
    assert!(items[0].movie.poster_url.is_empty());
}

#[test]
fn rejects_non_commons_and_unexpected_thumbnail_routes() {
    assert!(allowed_poster(THUMB));
    assert!(allowed_poster(&THUMB.replace("Example", "%D0%AF_Example")));
    for url in [
        THUMB.replace("https:", "http:"),
        THUMB.replace("commons", "en"),
        THUMB.replace("wikimedia.org", "wikimedia.org.other.invalid"),
        THUMB.replace("Example", "..%2fother"),
        THUMB.replace("Example", "%252fother"),
        THUMB.replace("330px-", "330px-other-"),
        THUMB.replace("jpg", "svg"),
        THUMB.replace("jpg", "s%76g"),
        format!("{THUMB}?width=1"),
        format!("{THUMB}#fragment"),
    ] {
        assert!(!allowed_poster(&url), "{url}");
    }
}

fn commons_info(url: &str) -> Value {
    json!({"thumburl":url,"extmetadata":{
        "LicenseShortName":{"value":"Public domain"},
        "Copyrighted":{"value":"False"},
        "AttributionRequired":{"value":"False"}
    }})
}

#[test]
fn page_image_requires_matched_article_film_title_poster_marker_and_commons_rights() {
    let mut film = entity("Q1", 1972);
    film["claims"]["P3383"] = json!([]);
    film["claims"]["P18"] = json!([]);
    let mut items = results(json!({"Q1":film}), true);
    let name = "Solaris_1972_theatrical_poster.jpg";
    let page = |qid: &str, file: &str| {
        json!({"pages":[{
            "ns":0, "title":"Solaris (1972 film)", "pagelanguage":"en",
            "pageprops":{"wikibase_item":qid}, "pageimage":file,
            "thumbnail":{"source":"https://other.invalid/private.jpg"}
        }]})
    };
    data::apply_excerpts(&mut items, &page("Q2", name), true);
    for bad in [
        "Actor.jpg",
        "Solaris_1972.jpg",
        "Solaris_2002_poster.jpg",
        "Other_film_poster.jpg",
        "Actor_showing_Solaris_poster.jpg",
        "Poster_Solaris_1972.jpg|File:Other.jpg",
    ] {
        data::apply_excerpts(&mut items, &page("Q1", bad), true);
    }
    assert!(items[0].images.is_empty());
    assert!(items[0].unverified_page_image);
    assert!(images::query(&items).unwrap().is_none());
    data::apply_excerpts(&mut items, &page("Q1", name), true);
    assert_eq!(items[0].images, [name]);
    assert!(items[0].movie.poster_url.is_empty());
    let url = THUMB.replace("Example.jpg", name);
    let mut query = json!({"pages":[{"ns":6, "title":"File:Solaris 1972 theatrical poster.jpg",
        "imageinfo":[commons_info(&url)]}]});
    query["pages"][0]["imageinfo"][0]["extmetadata"]["AttributionRequired"]["value"] =
        json!("True");
    images::apply(&mut items, &query);
    assert!(items[0].movie.poster_url.is_empty());
    query["pages"][0]["imageinfo"][0] = commons_info(&url);
    images::apply(&mut items, &query);
    assert_eq!(items[0].movie.poster_url, url);
}

#[test]
fn poster_claims_come_first_and_alternates_fit_in_one_bounded_request() {
    let mut film = entity("Q1", 1972);
    let posters = ["Example.jpg", "Example.jpg", "Second.jpg", "Third.jpg"];
    film["claims"]["P3383"] = json!(posters.map(|file| statement(json!(file))));
    let mut items = results(json!({"Q1":film}), true);
    let page = json!({"pages":[{
        "ns":0, "title":"Солярис (фильм, 1972)", "pagelanguage":"ru",
        "pageprops":{"wikibase_item":"Q1"}, "pageimage":"Постер фильма Солярис.jpg"
    }]});
    data::apply_excerpts(&mut items, &page, false);
    data::apply_excerpts(&mut items, &page, false);
    assert_eq!(
        items[0].images,
        [
            "Example.jpg",
            "Second.jpg",
            "Постер_фильма_Солярис.jpg",
            "Landscape.png"
        ]
    );
    let url = THUMB.replace("Example", "Second");
    let query = json!({"pages":[
        {"ns":6,"title":"File:Example.jpg","imageinfo":[{"thumburl":THUMB}]},
        {"ns":6,"title":"File:Second.jpg","imageinfo":[commons_info(&url)]},
        {"ns":6,"title":"File:Landscape.png","imageinfo":[commons_info(&THUMB.replace("Example.jpg","Landscape.png"))]}
    ]});
    images::apply(&mut items, &query);
    assert_eq!(items[0].movie.poster_url, url);
    items[0].images = (0..6)
        .map(|i| format!("{}{}.jpg", "Я".repeat(120), i))
        .collect();
    let url = images::query(&items).unwrap().unwrap();
    assert!(url.as_str().len() <= 2048);
    let params: BTreeMap<_, _> = url.query_pairs().collect();
    assert!(params["titles"].contains(&items[0].images[0]));
    assert!(!params["titles"].contains(&items[0].images[5]));
}

#[test]
fn accepts_only_rasterized_svg_thumbnails_and_bounded_small_originals() {
    let mut film = entity("Q1", 1972);
    film["claims"]["P3383"] = json!([statement(json!("Poster.svg"))]);
    let mut items = results(json!({"Q1":film}), true);
    let svg = THUMB.replace("Example.jpg", "Poster.svg");
    let preview = format!("{svg}.png");
    assert!(!allowed_poster(&svg));
    assert!(!allowed_poster(&format!("{svg}.jpg")));
    assert!(!allowed_poster(
        "https://upload.wikimedia.org/wikipedia/commons/a/ab/Poster.svg"
    ));
    assert!(!allowed_poster(
        "https://upload.wikimedia.org/wikipedia/commons/a/ab/Poster.%73vg"
    ));
    let query =
        json!({"pages":[{"ns":6,"title":"File:Poster.svg","imageinfo":[commons_info(&preview)]}]});
    images::apply(&mut items, &query);
    assert_eq!(items[0].movie.poster_url, preview);

    let mut items = results(json!({"Q1":entity("Q1",1972)}), true);
    let original = "https://upload.wikimedia.org/wikipedia/commons/a/ab/Example.jpg";
    let mut info = commons_info(original);
    info["url"] = json!(original);
    info["mime"] = json!("image/jpeg");
    info["width"] = json!(250);
    info["height"] = json!(380);
    info["size"] = json!(57000);
    let pages =
        |item: &Value| json!({"pages":[{"ns":6,"title":"File:Example.jpg","imageinfo":[item]}]});
    for (field, value) in [
        ("width", json!(331)),
        ("height", json!(2049)),
        ("size", json!(0)),
        ("mime", json!("image/svg+xml")),
        ("size", json!(super::super::POSTER_LIMIT + 1)),
        ("url", json!(original.replace("Example", "Other"))),
    ] {
        let mut bad = info.clone();
        bad[field] = value;
        images::apply(&mut items, &pages(&bad));
        assert!(items[0].movie.poster_url.is_empty(), "{field}");
    }
    images::apply(&mut items, &pages(&info));
    assert_eq!(items[0].movie.poster_url, original);
}

// A synthetic API that asks us to stop after *every* successful reply.
// A real send during the pause would be rejected by the same pace gate.
async fn interrupted(
    client: &Client,
    url: Url,
    budget: usize,
    step: usize,
    empty: bool,
) -> Result<Reply, Error> {
    let mut state = client.next_wiki.lock().await;
    let now = Instant::now();
    state.pace.due(now)?;
    let (stage, request) = Attempt::classify(&url)?;
    let params: BTreeMap<_, _> = url.query_pairs().collect();
    let data = if empty {
        assert_eq!(request, "search");
        assert_eq!(params["language"], if step == 0 { "en" } else { "ru" });
        json!({"search":[]})
    } else {
        match step {
            0 => {
                assert_eq!(request, "search");
                let rows = (1..=7)
                    .map(|id| json!({"id":format!("Q{id}"),"label":"Solaris","description":"film"}))
                    .collect::<Vec<_>>();
                json!({"search":rows})
            }
            1 | 2 => {
                assert_eq!(request, "entities");
                if step == 1 {
                    assert_eq!(params["ids"], "Q1|Q2|Q3|Q4|Q5|Q6");
                    assert_eq!(budget, ENTITIES_LIMIT);
                } else {
                    assert_eq!(params["ids"], "Q7");
                    assert!(budget < ENTITIES_LIMIT);
                }
                let mut entities = json!({});
                for id in params["ids"].split('|') {
                    let mut film = entity(id, if id == "Q1" { 1972 } else { 2001 });
                    film["claims"]["P136"] = json!([statement(json!({"id":"Q20"}))]);
                    entities[id] = film;
                }
                json!({"entities":entities})
            }
            3 | 4 => {
                assert_eq!(request, "article");
                let english = (step == 3) == crate::i18n::english();
                assert_eq!(stage, if english { "wiki_en" } else { "wiki_ru" });
                json!({"query":{"pages":[{"ns":0,"title":params["titles"],"pagelanguage":language(english),
                      "pageprops":{"wikibase_item":"Q1"},"extract":format!("Article {step}")}]}})
            }
            5 | 6 => {
                assert_eq!((stage, request), ("commons", "images"));
                assert!(params["titles"].contains("File:Example.jpg"));
                let mut info = commons_info(THUMB);
                if step == 6 {
                    info["extmetadata"]["AttributionRequired"]["value"] = json!("True");
                }
                json!({"query":{"pages":[{"ns":6,"title":"File:Example.jpg","imageinfo":[info]}]}})
            }
            _ => panic!("unexpected optional request"),
        }
    };
    let mut attempt = Attempt::start(stage, state.pace.started(now, request));
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert("retry-after", "5".parse().unwrap());
    attempt.headers(
        &mut state.pace,
        StatusCode::OK,
        &headers,
        now,
        SystemTime::now(),
    );
    attempt.finish(&mut state.pace, Ok(serde_json::to_vec(&data).unwrap()), now)
}

#[tokio::test]
async fn paused_requests_resume_each_stage_once_through_commons() {
    let client = Client::new().unwrap();
    let year = Some(1972);
    for step in 0..=5 {
        // Simulate expiration without sleeping or making a real HTTP call.
        client.next_wiki.lock().await.pace = pace::Pace::default();
        let result = search_with(&client, "Solaris", year, |url, budget| {
            interrupted(&client, url, budget, step, false)
        })
        .await;
        assert!(paused(&client).await.is_some());
        assert_eq!(has_resume(&client, "Solaris", year).await, step < 5);
        assert!(!has_resume(&client, "Solaris", Some(2001)).await);
        assert!(!has_resume(&client, "Another title", year).await);
        if step < 2 {
            assert!(matches!(result, Err(Error::Paused { .. })));
            continue;
        }
        let movies = result.unwrap();
        assert_eq!(movies.len(), 1);
        let film = &movies[0];
        assert!(!film.incomplete_search);
        assert_eq!(film.id, "Q1");
        let (preferred, fallback) = if crate::i18n::english() {
            (&film.overview_en, &film.overview_ru)
        } else {
            (&film.overview_ru, &film.overview_en)
        };
        assert_eq!(preferred, if step >= 3 { "Article 3" } else { "" });
        assert_eq!(fallback, if step >= 4 { "Article 4" } else { "" });
        assert_eq!(film.poster_url, if step == 5 { THUMB } else { "" });
    }
}

#[tokio::test]
async fn timeout_after_busy_keeps_the_verified_batch_and_budget_for_retry() {
    let client = Client::new().unwrap();
    let year = Some(1972);
    for step in [0, 1] {
        client.next_wiki.lock().await.pace = pace::Pace::default();
        let result = search_with(&client, "Solaris", year, |url, budget| {
            interrupted(&client, url, budget, step, false)
        })
        .await;
        assert!(matches!(result, Err(Error::Paused { .. })));
    }
    client.next_wiki.lock().await.pace = pace::Pace::default();
    let result = search_with(&client, "Solaris", year, |url, budget| async move {
        let params: BTreeMap<_, _> = url.query_pairs().collect();
        assert_eq!(params["ids"], "Q7");
        assert!(budget < ENTITIES_LIMIT);
        Err(wiki_timeout())
    })
    .await;
    assert!(matches!(result, Err(Error::Transient(_))));
    assert!(paused(&client).await.is_none());
    assert!(has_resume(&client, "Solaris", year).await);
    let result = search_with(&client, "Solaris", year, |url, budget| {
        interrupted(&client, url, budget, 2, false)
    })
    .await
    .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].id, "Q1");
    assert!(!result[0].incomplete_search);
}

#[tokio::test]
async fn partial_timeout_retains_text_and_retries_only_the_failed_stage_once() {
    let preferred = if crate::i18n::english() {
        "wiki_en"
    } else {
        "wiki_ru"
    };
    let other = if preferred == "wiki_en" {
        "wiki_ru"
    } else {
        "wiki_en"
    };
    for failed in [other, "commons"] {
        for recover in [true, false] {
            let client = Client::new().unwrap();
            let year = Some(1972);
            let progress = resume::Progress {
                items: results(json!({"Q1":entity("Q1",1972)}), true),
                ..resume::Progress::default()
            };
            client
                .next_wiki
                .lock()
                .await
                .resume
                .save("Solaris", year, Instant::now(), progress);
            for retry in [false, true] {
                let mut calls = Vec::new();
                let movies = search_with(&client,"Solaris",year,|url,_| {
                    let (stage,_) = Attempt::classify(&url).unwrap();
                    calls.push(stage);
                    if stage == failed && (!retry || !recover) {
                        return std::future::ready(Err(wiki_timeout()));
                    }
                    let page = if stage == "commons" {
                        json!({"ns":6,"title":"File:Example.jpg","imageinfo":[commons_info(THUMB)]})
                    } else {
                        let params: BTreeMap<_,_> = url.query_pairs().collect();
                        json!({"ns":0,"title":params["titles"],"pagelanguage":language(stage=="wiki_en"),
                            "pageprops":{"wikibase_item":"Q1"},"extract":stage})
                    };
                    std::future::ready(Ok(Reply{query:json!({"pages":[page]}),..Reply::default()}))
                }).await.unwrap();
                if retry {
                    assert_eq!(calls, [failed]);
                } else {
                    assert_eq!(calls, [preferred, other, "commons"]);
                }
                assert!(paused(&client).await.is_none());
                assert_eq!(has_resume(&client, "Solaris", year).await, !retry);
                let film = &movies[0];
                let (first, second) = if preferred == "wiki_en" {
                    (&film.overview_en, &film.overview_ru)
                } else {
                    (&film.overview_ru, &film.overview_en)
                };
                assert_eq!(first, preferred);
                assert_eq!(
                    second,
                    if failed != other || retry && recover {
                        other
                    } else {
                        ""
                    }
                );
                assert_eq!(
                    film.poster_url,
                    if failed != "commons" || retry && recover {
                        THUMB
                    } else {
                        ""
                    }
                );
            }
        }
    }
}

#[tokio::test]
async fn the_lookup_deadline_does_not_start_optional_requests_or_lose_their_progress() {
    let client = Client::new().unwrap();
    let mut progress = resume::Progress {
        items: results(json!({"Q1":entity("Q1",1972)}), true),
        ..resume::Progress::default()
    };
    progress.articles[0] = resume::Step::Done;
    progress.items[0].movie.overview_ru = "Вступление".into();
    enrich(&client, &mut progress, Instant::now(), |_| async {
        panic!("expired deadline must not start another request")
    })
    .await
    .unwrap();
    assert!(progress.articles[1] == resume::Step::Retry);
    assert!(progress.commons == resume::Step::Retry);
    assert!(progress.retry_pending());
    assert_eq!(progress.items[0].movie.overview_ru, "Вступление");
}

#[tokio::test]
async fn no_commons_retry_without_candidates_or_after_a_restricted_result() {
    let client = Client::new().unwrap();
    for restricted in [false, true] {
        let mut film = entity("Q1", 1972);
        if !restricted {
            film["claims"]["P3383"] = json!([]);
            film["claims"]["P18"] = json!([]);
        }
        let mut progress = resume::Progress {
            items: results(json!({"Q1":film}), true),
            articles: [resume::Step::Done; 2],
            ..resume::Progress::default()
        };
        let step = if restricted {
            6 // One Commons reply excludes this file, even with Retry-After.
        } else {
            progress.articles[usize::from(!crate::i18n::english())] = resume::Step::Pending;
            4 // Final article adds no image. There is no work left.
        };
        {
            let mut state = client.next_wiki.lock().await;
            state.pace = pace::Pace::default();
            state
                .resume
                .save("Solaris", Some(1972), Instant::now(), progress);
        }
        let movies = search_with(&client, "Solaris", Some(1972), |url, budget| {
            interrupted(&client, url, budget, step, false)
        })
        .await
        .unwrap();
        assert!(movies[0].poster_url.is_empty());
        assert!(paused(&client).await.is_some());
        assert!(!has_resume(&client, "Solaris", Some(1972)).await);
    }
}

#[tokio::test]
async fn an_empty_first_locale_resumes_in_the_other_locale_and_finishes_after_it() {
    let client = Client::new().unwrap();
    for step in 0..=1 {
        client.next_wiki.lock().await.pace = pace::Pace::default();
        let result = search_with(&client, "Solaris", None, |url, budget| {
            interrupted(&client, url, budget, step, true)
        })
        .await;
        if step == 0 {
            assert!(matches!(result, Err(Error::Paused { .. })));
            assert!(has_resume(&client, "Solaris", None).await);
        } else {
            assert!(result.unwrap().is_empty());
            assert!(!has_resume(&client, "Solaris", None).await);
        }
    }
}
