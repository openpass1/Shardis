use super::*;
use serde_json::json;

const TITLE: &str = "Paper Comet";
const YEAR: Option<i32> = Some(2026);

fn kp(id: u64, title: &str) -> Value {
    json!({"kinopoiskId": id, "type": "FILM", "year": 2026, "nameRu": title})
}

fn enriched(page: &Value, extra: &[Value]) -> Vec<Movie> {
    let rows = candidates(Provider::Kinopoisk, page, TITLE, YEAR).unwrap();
    assert_eq!(rows.len(), extra.len());
    rows.into_iter()
        .zip(extra)
        .map(|(row, item)| details(row, item).unwrap())
        .collect()
}

#[test]
fn original_title_from_kinopoisk_details_can_confirm_a_complete_search() {
    let mut row = kp(1, "Бумажная комета");
    let page = json!({"total": 1, "totalPages": 1, "items": [row]});
    assert_eq!(
        confident(&enriched(&page, std::slice::from_ref(&row)), TITLE, YEAR),
        None
    );
    row["nameOriginal"] = json!(TITLE);
    let result = enriched(&page, &[row]);
    assert_eq!(confident(&result, TITLE, YEAR), Some(0));
    assert_eq!(confident(&result, TITLE, Some(2025)), None);
    assert_eq!(confident(&result, "Paper Comet 2", YEAR), None);
    assert_eq!(confident(&result, TITLE, None), None);
}

#[test]
fn tmdb_external_identity_must_belong_to_the_selected_movie() {
    let mut row = json!({
        "id": 123, "title": TITLE, "release_date": "2026-03-19",
        "translations": {"id": 123, "translations": []},
        "imdb_id": null, "external_ids": {"id": 456, "imdb_id": "tt1234567"}
    });
    let film = summary(Provider::Tmdb, &row).unwrap();
    assert!(details(film.clone(), &row).is_err());
    row["external_ids"]["id"] = json!(123);
    assert_eq!(details(film.clone(), &row).unwrap().imdb, "tt1234567");
    row["imdb_id"] = json!("tt7654321");
    assert!(details(film, &row).is_err());
}

#[test]
fn tmdb_translation_and_missing_release_date_can_be_confirmed_together() {
    let page = json!({"total_results": 2, "total_pages": 1, "results": [
        {"id": 1, "title": "Бумажная комета", "release_date": ""},
        {"id": 2, "title": "Другой фильм", "release_date": "2026-03-19"}
    ]});
    let rows = candidates(Provider::Tmdb, &page, TITLE, YEAR).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(confident(&rows, TITLE, YEAR), None);
    let lookup = |other: &str| {
        rows.iter()
            .map(|row| {
                let id = row.id.parse::<u64>().unwrap();
                let translated = if id == 1 { TITLE } else { other };
                details(
                    row.clone(),
                    &json!({
                        "id": id, "title": translated, "release_date": "2026-03-19",
                        "translations": {"id": id, "translations": [{
                            "iso_639_1": "en", "iso_3166_1": "US", "data": {"title": translated}
                        }]}
                    }),
                )
                .unwrap()
            })
            .collect::<Vec<_>>()
    };
    let movies = lookup("Other film");
    let i = confident(&movies, TITLE, YEAR).unwrap();
    assert_eq!(movies[i].id, "1");
    assert_eq!(confident(&lookup(TITLE), TITLE, YEAR), None);
}

#[test]
fn details_cannot_fix_ambiguous_truncated_or_malformed_searches() {
    let one = kp(1, "Бумажная комета");
    let two = kp(2, "Другой фильм");
    let found = kp(1, TITLE);
    let mut unknown = kp(2, TITLE);
    unknown["year"] = Value::Null;
    for (page, details) in [
        (
            json!({"total": 2, "totalPages": 2, "items": [one]}),
            vec![found.clone()],
        ),
        (
            json!({"total": 2, "totalPages": 1, "items": [one, {}]}),
            vec![found.clone()],
        ),
        (
            json!({"total": 2, "totalPages": 1, "items": [found, unknown]}),
            vec![found.clone(), two.clone()],
        ),
        (
            json!({"total": 2, "totalPages": 1, "items": [found, kp(1, "Другой фильм")]}),
            vec![found.clone(), kp(1, "Другой фильм")],
        ),
        (
            json!({"total": 4, "totalPages": 1, "items": [one, two, kp(3, "А"), kp(4, "Б")]}),
            vec![found.clone(), two.clone(), kp(3, "А")],
        ),
    ] {
        let rows = enriched(&page, &details);
        assert_eq!(confident(&rows, TITLE, YEAR), None);
    }
}

#[test]
fn known_year_conflicts_and_invalid_years_prevent_automatic_matching() {
    let mut row = kp(1, TITLE);
    for date in [json!(2025), json!("not a date"), json!(0)] {
        row["year"] = date;
        let page = json!({"total": 1, "totalPages": 1, "items": [row]});
        let result = enriched(&page, &[kp(1, TITLE)]);
        assert_eq!(confident(&result, TITLE, YEAR), None);
    }
    let page = json!({"total": 1, "totalPages": 1, "items": [kp(1, TITLE)]});
    row["year"] = Value::Null;
    let result = enriched(&page, &[row]);
    assert_eq!(confident(&result, TITLE, YEAR), None);
}
