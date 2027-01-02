use super::*;
use std::io::Cursor;

pub(super) fn png() -> Result<Vec<u8>> {
    let mut buffer = Cursor::new(Vec::new());
    image::RgbImage::new(40, 60).write_to(&mut buffer, image::ImageFormat::Png)?;
    Ok(buffer.into_inner())
}

pub(super) fn arrival(provider: Provider) -> Movie {
    Movie {
        provider,
        id: if provider == Provider::Tmdb {
            "329865"
        } else {
            "Q123"
        }
        .into(),
        imdb: "tt2543164".into(),
        year: Some(2016),
        title_en: "Arrival".into(),
        overview_ru: "Появление кораблей".into(),
        overview_en: "A first encounter".into(),
        ..Movie::default()
    }
}

fn apply_single(worker: &mut Worker, movie: Movie) -> Result<()> {
    let card = &worker.data.cards[0];
    worker.request(Request::Metadata {
        posters: vec![],
        provider: movie.provider,
        targets: vec![(card.id, card.revision)],
        single: true,
    })?;
    let Some(Job::Search(query)) = worker.jobs.pop_front() else {
        anyhow::bail!("missing search job");
    };
    assert_eq!(query.title, "Arrival");
    worker.receive(Response::Search(query, Ok(vec![movie])))
}

#[tokio::test]
async fn first_open_shows_ready_files_and_sidecars_without_requesting_a_key() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let (mut worker, rx) = setup(root)?;
    let video = download(root, "Arrival.2016.mkv", false)?;
    worker.queue.push(video.clone());
    let mut pending = download(root, "Moon.2009.mkv", false)?;
    pending.ready = false;
    worker.queue.push(pending);
    fs::write(
        root.join("Arrival.2016.nfo"),
        "<movie><title>Прибытие</title><plot>Описание с диска</plot></movie>",
    )?;
    let poster = root.join("Arrival.2016-poster.png");
    fs::write(&poster, png()?)?;
    worker.sync()?;
    assert!(worker.data.cards.is_empty());
    worker.dispatch(Request::Opened);
    assert_eq!(worker.data.provider, Provider::Wikimedia);
    assert!(worker.data.downloads && !worker.data.kp_key && !worker.data.tmdb_key);
    assert_eq!(worker.data.cards.len(), 1);
    let card = &worker.data.cards[0];
    let movie = card.movie.as_ref().unwrap();
    assert_eq!(movie.overview_ru, "Описание с диска");
    assert!(movie.poster_url.starts_with("local:"));
    assert!(
        rx.try_iter().any(
            |e| matches!(e, Event::Poster(key,path,_) if key==movie.poster_url && path.exists())
        )
    );
    assert!(!card.eligible(false, Provider::Wikimedia));
    assert!(worker.store.snapshot()?.cards[0].movie.is_none());
    worker.queue[1].ready = true;
    worker.sync()?;
    assert_eq!(worker.data.cards.len(), 2);
    worker.dispatch(Request::Queue(Vec::new()));
    assert_eq!(worker.data.cards.len(), 2);
    fs::remove_file(video.path)?;
    worker.sync()?;
    assert_eq!(worker.data.cards.len(), 1);
    assert!(worker.client.is_none() && worker.jobs.is_empty());
    assert!(poster.exists());
    Ok(())
}

#[tokio::test]
async fn explicit_single_lookup_does_not_replace_a_local_plot_with_a_short_summary() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    worker
        .queue
        .push(download(dir.path(), "Arrival.2016.mkv", false)?);
    fs::write(
        dir.path().join("Arrival.2016.nfo"),
        "<movie><title>Прибытие</title><plot>Подробный сюжет</plot></movie>",
    )?;
    worker.request(Request::Opened)?;
    worker.request(source(Provider::Kinopoisk))?;
    let mut film = arrival(Provider::Kinopoisk);
    film.id = "718811".into();
    film.overview_en.clear();
    film.short_ru = true;
    apply_single(&mut worker, film.clone())?;
    assert_eq!(
        worker.data.cards[0].movie.as_ref().unwrap().overview_ru,
        "Подробный сюжет"
    );
    assert!(worker.store.snapshot()?.cards[0].movie.is_none());
    film.short_ru = false;
    apply_single(&mut worker, film)?;
    assert_eq!(
        worker.data.cards[0].movie.as_ref().unwrap().provider,
        Provider::Kinopoisk
    );
    Ok(())
}

#[tokio::test]
async fn wiki_can_be_enriched_but_a_weaker_or_conflicting_match_is_not_saved() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    worker
        .queue
        .push(download(dir.path(), "Arrival.2016.mkv", false)?);
    worker.request(Request::Opened)?;
    let wiki = arrival(Provider::Wikimedia);
    let mut empty = wiki.clone();
    empty.overview_ru.clear();
    empty.overview_en.clear();
    apply_single(&mut worker, empty)?;
    assert_eq!(worker.matched, 0);
    assert!(worker.data.cards[0].movie.is_none());
    assert!(worker.data.cards[0].eligible(false, Provider::Wikimedia));
    apply_single(&mut worker, wiki.clone())?;
    assert_eq!(worker.data.cards[0].movie.as_ref(), Some(&wiki));
    assert!(!worker.data.cards[0].eligible(false, Provider::Wikimedia));
    worker.request(source(Provider::Tmdb))?;
    let mut tmdb = arrival(Provider::Tmdb);
    tmdb.overview_ru = "Подробный сюжет".into();
    let mut incomplete = tmdb.clone();
    incomplete.overview_en.clear();
    apply_single(&mut worker, incomplete)?;
    assert_eq!(worker.data.cards[0].movie.as_ref(), Some(&wiki));
    let mut other = tmdb.clone();
    other.imdb = "tt1111111".into();
    apply_single(&mut worker, other)?;
    assert_eq!(worker.data.cards[0].movie.as_ref(), Some(&wiki));
    apply_single(&mut worker, tmdb.clone())?;
    tmdb.wiki_id = wiki.id.clone();
    assert_eq!(worker.data.cards[0].movie.as_ref(), Some(&tmdb));
    assert!(!worker.data.cards[0].eligible(false, Provider::Tmdb));
    Ok(())
}

#[tokio::test]
async fn local_cover_survives_restart_and_matching_then_clear_leaves_the_original() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    let video = download(dir.path(), "Arrival.2016.mkv", false)?;
    worker.queue.push(video.clone());
    worker.request(Request::Opened)?;
    let card = worker.data.cards[0].clone();
    let path = dir.path().join("chosen.png");
    let set = || Request::SetPoster {
        card: card.id,
        revision: card.revision,
        path: path.clone(),
    };
    fs::write(&path, "broken")?;
    assert!(worker.request(set()).is_err());
    fs::write(&path, png()?)?;
    worker.request(set())?;
    let key = worker.data.cards[0].custom_poster.clone().unwrap();
    assert!(key.starts_with("user:") && !key.contains("chosen"));
    assert!(worker.request(set()).is_err());
    drop(worker);
    let (mut worker, _) = setup(dir.path())?;
    worker.queue.push(video);
    worker.request(Request::Opened)?;
    let mut film = arrival(Provider::Wikimedia);
    film.poster_url =
        "https://upload.wikimedia.org/wikipedia/commons/thumb/a/ab/Cover.jpg/330px-Cover.jpg"
            .into();
    apply_single(&mut worker, film)?;
    let saved = worker.data.cards[0].movie.as_ref().unwrap();
    assert_eq!(saved.poster_url, key);
    assert_eq!(saved.provider, Provider::Wikimedia);
    assert!(worker.jobs.is_empty());
    worker.request(Request::Clear)?;
    worker.request(Request::Opened)?;
    assert!(worker.data.cards.is_empty() && worker.posters.get(&key).is_none());
    assert!(path.exists());
    Ok(())
}

#[tokio::test]
async fn only_the_confirmed_picture_changes_and_does_not_consume_a_new_api_request() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    let card = saved_kp_movie(&mut worker, dir.path(), false)?;
    let candidate = Movie {
        provider: Provider::Tmdb,
        id: "603".into(),
        year: Some(1999),
        poster_url: "https://image.tmdb.org/t/p/w342/TMatrix.jpg".into(),
        ..Movie::default()
    };
    let pick = |ticket, movie| Request::UsePoster {
        card: card.id,
        revision: card.revision,
        ticket,
        movie: Box::new(movie),
    };
    worker.lookup = Some(8);
    assert!(worker.request(pick(8, candidate.clone())).is_err());
    worker.posters.put(&candidate.poster_url, &png()?)?;
    assert!(worker.request(pick(9, candidate.clone())).is_err());
    let mut other = candidate.clone();
    other.year = Some(2021);
    assert!(worker.request(pick(8, other)).is_err());
    worker.request(pick(8, candidate.clone()))?;
    let saved = worker.store.snapshot()?.cards.remove(0);
    assert!(saved.manual && saved.movie.unwrap().provider == Provider::Kinopoisk);
    let mut expected = card.movie.unwrap();
    expected.poster_url = candidate.poster_url;
    assert_eq!(worker.data.cards[0].movie.as_ref(), Some(&expected));
    assert!(worker.client.is_none() && worker.jobs.is_empty() && worker.lookup.is_none());
    assert!(
        worker
            .request(Request::ResetPoster {
                card: card.id,
                revision: card.revision
            })
            .is_err()
    );
    worker.request(Request::ResetPoster {
        card: saved.id,
        revision: saved.revision,
    })?;
    let restored = &worker.data.cards[0];
    assert!(restored.manual && restored.custom_poster.is_none());
    let details = restored.movie.as_ref().unwrap();
    assert_eq!(details.overview_ru, expected.overview_ru);
    assert!(details.poster_url.ends_with("/kp_small/301.jpg"));
    assert!(worker.jobs.is_empty());
    Ok(())
}
