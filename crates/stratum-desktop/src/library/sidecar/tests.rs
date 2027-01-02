use super::*;
use crate::library::{Provider, Rating, RatingSource};
use std::io::Cursor;

fn video(dir: &Path, name: &str) -> Card {
    let path = dir.join(name);
    fs::write(&path, b"video").unwrap();
    Card {
        files: vec![CopyFile {
            path,
            size: 5,
            available: true,
        }],
        ..Default::default()
    }
}

fn image(format: ImageFormat) -> Vec<u8> {
    let mut buffer = Cursor::new(Vec::new());
    image::RgbImage::new(4, 6)
        .write_to(&mut buffer, format)
        .unwrap();
    buffer.into_inner()
}

#[test]
fn kodi_fields_only_with_localized_outline_fallback() {
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
    <movie>
        <title>Солярис</title><title lang="en-US">Solaris</title>
        <originaltitle>Солярис</originaltitle>
        <outline>Кратко</outline><plot>Психолог на станции</plot>
        <outline xml:lang="en">A &amp; B</outline>
        <genre>Драма / Фантастика</genre><genre>Драма</genre>
        <country>СССР / France</country><country>France</country>
        <mpaa>PG-13</mpaa>
        <runtime>167</runtime><year>1972</year>
        <actor><title>Ignored</title></actor>
        <thumb>https://example.invalid/poster.jpg</thumb>
        <path>\\server\movies</path><id>tt1234567</id>
    </movie>"#;
    let movie = nfo::parse(xml.as_bytes()).unwrap();
    assert_eq!(movie.provider, Provider::Local);
    assert_eq!(movie.title_ru, "Солярис");
    assert_eq!(movie.title_en, "Solaris");
    assert_eq!(movie.original, "Солярис");
    assert_eq!(movie.overview_ru, "Психолог на станции");
    assert_eq!(movie.overview_en, "A & B");
    assert!(!movie.short_ru && movie.short_en);
    assert_eq!(movie.year, Some(1972));
    assert_eq!(movie.runtime, Some(167));
    assert_eq!(movie.genres, ["Драма", "Фантастика"]);
    assert_eq!(movie.countries, ["СССР", "France"]);
    assert_eq!(movie.age_rating, "PG-13");
    assert!(movie.poster_url.is_empty() && movie.id.is_empty() && movie.imdb.is_empty());
}

#[test]
fn plots_survive_to_the_file_limit_and_outlines_are_marked_per_language() {
    let prefix = r#"<movie><outline>Краткий текст</outline><plot lang="en">"#;
    let suffix = "The final sentence.</plot></movie>";
    let padding = "a".repeat(NFO_LIMIT as usize - prefix.len() - suffix.len());
    let xml = format!("{prefix}{padding}{suffix}");
    assert_eq!(xml.len() as u64, NFO_LIMIT);
    let movie = nfo::parse(xml.as_bytes()).unwrap();
    assert_eq!(movie.overview_en, format!("{padding}The final sentence."));
    assert_eq!(movie.overview_ru, "Краткий текст");
    assert!(movie.short_ru && !movie.short_en);
    assert!(nfo::parse(format!("{xml} ").as_bytes()).is_none());

    let plot = format!("{}Конец.", "Текст. ".repeat(6000));
    let xml = format!("<movie><plot>{plot}</plot><outline>Пересказ</outline></movie>");
    let movie = nfo::parse(xml.as_bytes()).unwrap();
    assert_eq!(movie.overview_ru, plot);
    assert!(!movie.short_ru && !movie.short_en);
}

#[test]
fn nested_ratings_use_their_own_scale_and_do_not_repeat_legacy_values() {
    let xml = r#"<movie>
        <rating>7.6</rating><votes>12</votes>
        <ratings>
            <rating name="IMDb" max="10" default="true"><value>7.6</value><votes>12</votes></rating>
            <rating name="themoviedb" max="100"><value>83</value><votes>5,678</votes></rating>
            <rating name="kinopoisk" max="5"><value>4.5</value></rating>
            <rating name="tmdb"><value>9</value></rating>
            <rating name="other" max="20"><value>12</value></rating>
        </ratings>
    </movie>"#;
    let movie = nfo::parse(xml.as_bytes()).unwrap();
    assert_eq!(
        movie.ratings,
        [
            Rating::new(RatingSource::Imdb, 7.6, Some(12)).unwrap(),
            Rating::new(RatingSource::Tmdb, 8.3, Some(5678)).unwrap(),
            Rating::new(RatingSource::Kinopoisk, 9.0, None).unwrap(),
            Rating::new(RatingSource::Nfo, 6.0, None).unwrap(),
        ]
    );
}

#[test]
fn invalid_scales_values_or_votes_leave_valid_legacy_data_available() {
    let xml = r#"<movie>
        <rating max="5">3.5</rating><votes>1 234</votes>
        <ratings>
            <rating name="imdb" max="0"><value>5</value></rating>
            <rating name="imdb" max="NaN"><value>7</value></rating>
            <rating name="imdb" max="5"><value>6</value></rating>
            <rating name="tmdb"><value>NaN</value></rating>
            <rating name="tmdb"><value>9</value><votes>0</votes></rating>
            <rating name="tmdb"><value>9</value><votes>1,2</votes></rating>
        </ratings>
    </movie>"#;
    let movie = nfo::parse(xml.as_bytes()).unwrap();
    assert_eq!(
        movie.ratings,
        [Rating::new(RatingSource::Nfo, 7.0, Some(1234)).unwrap()]
    );
    let movie = nfo::parse(b"<movie><title>Film</title><rating>7</rating><votes>0</votes></movie>")
        .unwrap();
    assert!(movie.ratings.is_empty());
}

#[test]
fn unsupported_explicit_languages_do_not_displace_ru_or_en() {
    let xml = r#"<movie>
        <title xml:lang="uk">Назва</title><title lang="ru_RU">Название</title>
        <plot lang="de">Deutsch</plot><plot xml:lang="en-GB">English</plot>
        <plot lang="bg">Текст</plot>
    </movie>"#;
    let movie = nfo::parse(xml.as_bytes()).unwrap();
    assert_eq!(movie.title_ru, "Название");
    assert_eq!(movie.overview_en, "English");
    assert!(movie.overview_ru.is_empty());
}

#[test]
fn rejects_unsafe_or_unbounded_xml_and_non_movie_metadata() {
    for xml in [
        r#"<!DOCTYPE movie SYSTEM "https://example.invalid/x"><movie><title>X</title></movie>"#,
        r#"<!DOCTYPE movie [<!ENTITY x "x">]><movie><title>&x;</title></movie>"#,
        r#"<?xml-stylesheet href="file:///test"?><movie><title>X</title></movie>"#,
        "<movie><title>X</title><script>hidden</script></movie>",
        "<movie><title>&lt;script&gt;hidden&lt;/script&gt;</title></movie>",
        "<movie><title>https://example.invalid/</title></movie>",
        r"<movie><plot>\\server\share</plot></movie>",
        "<movie><title><b>Nested title</b></title></movie>",
        "<episodedetails><title>X</title></episodedetails>",
        "<movie><title>X</title>",
    ] {
        assert!(nfo::parse(xml.as_bytes()).is_none(), "{xml}");
    }
    let many = format!("<movie><title>X</title>{}</movie>", "<x/>".repeat(4096));
    assert!(nfo::parse(many.as_bytes()).is_none());
    let large = format!(
        "<movie><title>{}</title></movie>",
        "x".repeat(NFO_LIMIT as usize)
    );
    assert!(nfo::parse(large.as_bytes()).is_none());
}

#[test]
fn only_matching_basenames_and_explicit_artwork_take_priority() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let card = video(dir, "Дюна.2021.mkv");
    let unrelated = video(dir, "Другой.mp4");
    fs::write(
        dir.join("Дюна.2021.NFO"),
        "<movie><title>Дюна</title></movie>",
    )
    .unwrap();
    fs::write(
        dir.join("movie.nfo"),
        "<movie><title>Shared</title></movie>",
    )
    .unwrap();
    fs::write(dir.join("poster.jpg"), image(ImageFormat::Jpeg)).unwrap();
    fs::write(dir.join("Дюна.2021.jpeg"), image(ImageFormat::Jpeg)).unwrap();
    let art = dir.join("Дюна.2021-poster.WEBP");
    let webp = image(ImageFormat::WebP);
    fs::write(&art, &webp).unwrap();
    let mut index = Index::default();
    index.refresh(&[card.clone(), unrelated.clone()]);
    assert!(index.get(&unrelated).is_none());
    let data = index.get(&card).unwrap();
    assert_eq!(data.movie.as_ref().unwrap().title_ru, "Дюна");
    let poster = data.poster.as_ref().unwrap();
    assert!(poster.key().starts_with("local:"));
    assert!(!poster.key().contains("Дюна"));
    assert_eq!(poster.read().unwrap(), webp);
    let key = poster.key().to_owned();

    let png = image(ImageFormat::Png);
    fs::write(&art, &png).unwrap();
    assert!(poster.read().is_none());
    index.refresh(std::slice::from_ref(&card));
    let poster = index.get(&card).unwrap().poster.as_ref().unwrap();
    assert_ne!(poster.key(), key);
    assert_eq!(poster.read().unwrap(), png);
    fs::remove_file(art).unwrap();
    index.refresh(std::slice::from_ref(&card));
    let poster = index.get(&card).unwrap().poster.as_ref().unwrap();
    assert_eq!(poster.read().unwrap(), image(ImageFormat::Jpeg));
}

#[test]
fn shared_kodi_names_require_a_single_video_and_lose_to_exact_names() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let card = video(dir, "Arrival.mkv");
    let mut index = Index::default();
    let cards = std::slice::from_ref(&card);
    fs::write(
        dir.join("movie.nfo"),
        b"<movie><title>Shared</title></movie>",
    )
    .unwrap();
    fs::write(dir.join("poster.png"), image(ImageFormat::Png)).unwrap();
    index.refresh(cards);
    let data = index.get(&card).unwrap();
    assert_eq!(data.movie.as_ref().unwrap().title_en, "Shared");
    assert_eq!(
        data.poster.as_ref().unwrap().read().unwrap(),
        image(ImageFormat::Png)
    );

    // Not in cards and normally excluded by the film scanner.
    video(dir, "Show.S01E01.mkv");
    index.refresh(cards);
    assert!(index.get(&card).is_none());
    fs::remove_file(dir.join("Show.S01E01.mkv")).unwrap();
    fs::write(
        dir.join("Arrival.nfo"),
        b"<movie><title>Exact</title></movie>",
    )
    .unwrap();
    fs::write(dir.join("Arrival.jpg"), image(ImageFormat::Jpeg)).unwrap();
    // Simulate directory writes that land in the same timestamp tick.
    index.directories.get_mut(dir).unwrap().stamp = files::directory(dir).unwrap();
    index.refresh(cards);
    let data = index.get(&card).unwrap();
    assert_eq!(data.movie.as_ref().unwrap().title_en, "Exact");
    assert_eq!(
        data.poster.as_ref().unwrap().read().unwrap(),
        image(ImageFormat::Jpeg)
    );
}

#[test]
fn manual_scan_discovers_new_names_even_if_the_directory_timestamp_is_unchanged() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let card = video(dir, "Harbor.mkv");
    let cards = std::slice::from_ref(&card);
    let mut index = Index::default();
    index.refresh(cards);
    assert!(index.get(&card).is_none());
    fs::write(
        dir.join("Harbor.nfo"),
        b"<movie><title>Harbor</title></movie>",
    )
    .unwrap();
    index.directories.get_mut(dir).unwrap().stamp = files::directory(dir).unwrap();
    index.invalidate_names();
    index.refresh(cards);
    let data = index.get(&card).unwrap();
    assert_eq!(data.movie.as_ref().unwrap().title_en, "Harbor");
}

#[test]
fn in_place_edits_unavailable_files_and_dropped_sources() {
    let root = tempfile::tempdir().unwrap();
    let mut card = video(root.path(), "Heat.mkv");
    let nfo = root.path().join("Heat.nfo");
    fs::write(&nfo, b"broken XML").unwrap();
    let mut index = Index::default();
    index.refresh(std::slice::from_ref(&card));
    assert!(index.get(&card).is_none());
    fs::write(&nfo, b"<movie><title>Heat</title></movie>").unwrap();
    index.refresh(std::slice::from_ref(&card));
    fs::write(&nfo, b"<movie><title>Heat (1995)</title></movie>").unwrap();
    assert_eq!(
        index.get(&card).unwrap().movie.as_ref().unwrap().title_en,
        "Heat"
    );
    index.refresh(std::slice::from_ref(&card));
    assert_eq!(
        index.get(&card).unwrap().movie.as_ref().unwrap().title_en,
        "Heat (1995)"
    );
    card.files[0].available = false;
    assert!(index.get(&card).is_none());
    card.files[0].available = true;
    index.refresh(&[]);
    assert!(index.get(&card).is_none());
    assert!(nfo.exists());
}

#[test]
fn manual_artwork_has_the_same_local_path_and_byte_limits() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("Any chosen cover.jpg");
    let jpeg = image(ImageFormat::Jpeg);
    fs::write(&path, &jpeg).unwrap();
    assert_eq!(read_image(&path).unwrap(), jpeg);
    let other = root.path().join("linked.jpg");
    fs::hard_link(&path, &other).unwrap();
    assert!(read_image(&other).is_none());
    fs::remove_file(other).unwrap();
    fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(POSTER_LIMIT + 1)
        .unwrap();
    assert!(read_image(&path).is_none());
    fs::write(&path, b"<svg></svg>").unwrap();
    assert!(read_image(&path).is_none());
    assert!(read_image(Path::new("relative.jpg")).is_none());
    assert!(read_image(Path::new("//host/share/art.jpg")).is_none());
}

#[test]
fn refuses_hard_links_large_files_and_disguised_artwork() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let card = video(dir, "Film.mkv");
    fs::write(dir.join("other"), b"<movie><title>X</title></movie>").unwrap();
    fs::hard_link(dir.join("other"), dir.join("Film.nfo")).unwrap();
    fs::File::create(dir.join("Film-poster.jpg"))
        .unwrap()
        .set_len(POSTER_LIMIT + 1)
        .unwrap();
    fs::write(dir.join("Film.png"), b"<svg></svg>").unwrap();
    let mut index = Index::default();
    index.refresh(std::slice::from_ref(&card));
    let data = index.get(&card).unwrap();
    assert!(data.movie.is_none());
    assert!(data.poster.as_ref().unwrap().read().is_none());
    assert!(files::directory(Path::new("//server/share")).is_none());
    assert!(files::directory(&dir.join("../")).is_none());
}

#[cfg(unix)]
#[test]
fn refuses_symbolic_links_in_ancestors_and_siblings() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("movies");
    fs::create_dir(&dir).unwrap();
    let mut card = video(&dir, "Film.mkv");
    fs::write(
        root.path().join("secret"),
        b"<movie><title>X</title></movie>",
    )
    .unwrap();
    symlink(root.path().join("secret"), dir.join("Film.nfo")).unwrap();
    let mut index = Index::default();
    index.refresh(std::slice::from_ref(&card));
    assert!(index.get(&card).is_none());
    let link = root.path().join("alias");
    symlink(&dir, &link).unwrap();
    fs::write(dir.join("Film.jpg"), image(ImageFormat::Jpeg)).unwrap();
    card.files[0].path = link.join("Film.mkv");
    index.refresh(std::slice::from_ref(&card));
    assert!(index.get(&card).is_none());
}
