//! Exercise the real queue and SQLite store with offline provider replies.
use super::super::automatic::now;
use super::*;
use crate::library::{Rating, RatingSource};
use automatic::next_search;
use basic::{arrival, png};

fn library(root: &Path) -> Result<Worker> {
    let (mut worker, _) = setup(root)?;
    worker
        .queue
        .push(download(root, "Arrival.2016.mkv", false)?);
    worker.request(Request::Opened)?;
    Ok(worker)
}

#[tokio::test]
async fn paused_lookup_survives_restart_and_resumes_without_a_click() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut worker = library(dir.path())?;
    assert!(worker.prepare_auto());
    let query = next_search(&mut worker);
    worker.receive(Response::Search(
        query,
        Err(provider::SearchError::Paused {
            message: "wait".into(),
            delay: Duration::from_secs(30),
        }),
    ))?;
    worker.finish_auto();
    assert!(
        worker
            .store
            .completed_attempts(Provider::Wikimedia, now())?
            .is_empty()
    );
    drop(worker);

    let (mut worker, rx) = setup(dir.path())?;
    worker.request(Request::Opened)?;
    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    assert!(worker.wait_status().is_some());
    assert!(
        rx.try_iter()
            .any(|e| matches!(e,Event::Status(s) if s.contains("пауза") || s.contains("paused")))
    );
    assert!(!worker.prepare_auto());
    worker.resume_due(now() + 32)?;
    assert!(worker.prepare_auto());
    assert_eq!(next_search(&mut worker).title, "Arrival");
    assert!(worker.jobs.is_empty());
    Ok(())
}

#[tokio::test]
async fn successful_response_saves_fields_and_honours_the_next_request_delay() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut worker = library(dir.path())?;
    assert!(worker.prepare_auto());
    let query = next_search(&mut worker);
    worker.receive(Response::SearchThenPause(
        query,
        vec![arrival(Provider::Wikimedia)],
        Duration::from_secs(30),
        false,
    ))?;
    worker.finish_auto();
    assert!(
        worker.data.cards[0]
            .movie
            .as_ref()
            .unwrap()
            .has_description()
    );
    worker
        .queue
        .push(download(dir.path(), "Moon.2009.mkv", false)?);
    worker.sync()?;
    assert!(!worker.prepare_auto());
    worker.resume_due(now() + 32)?;
    assert!(worker.prepare_auto());
    assert_eq!(next_search(&mut worker).title, "Moon");
    assert!(worker.jobs.is_empty());
    Ok(())
}

#[tokio::test]
async fn interrupted_article_request_keeps_known_ids_and_retries_missing_text() -> Result<()> {
    for mode in [Provider::Wikimedia, Provider::Mixed] {
        let dir = tempfile::tempdir()?;
        let mut worker = library(dir.path())?;
        worker.request(source(mode))?;
        assert!(worker.prepare_auto());
        let query = next_search(&mut worker);
        let mut partial = arrival(Provider::Wikimedia);
        if mode == Provider::Wikimedia {
            partial.overview_ru.clear();
        }
        partial.overview_en.clear();
        worker.receive(Response::SearchThenPause(
            query,
            vec![partial],
            Duration::from_secs(30),
            true,
        ))?;
        worker.finish_auto();
        assert_eq!(
            worker.data.cards[0].movie.as_ref().unwrap().imdb,
            "tt2543164"
        );
        if mode == Provider::Mixed {
            assert_eq!(
                worker.data.cards[0].movie.as_ref().unwrap().overview_ru,
                "Появление кораблей"
            );
        }
        assert!(!worker.prepare_auto());
        worker.resume_due(now() + 32)?;
        assert!(worker.prepare_auto());
        let query = next_search(&mut worker);
        worker.receive(Response::Search(
            query,
            Ok(vec![arrival(Provider::Wikimedia)]),
        ))?;
        assert_eq!(
            worker.data.cards[0].movie.as_ref().unwrap().overview_en,
            "A first encounter"
        );
    }
    Ok(())
}

#[tokio::test]
async fn wiki_resumes_pending_art_only_if_the_cover_is_still_missing() -> Result<()> {
    for with_cover in [true, false] {
        let dir = tempfile::tempdir()?;
        let mut worker = library(dir.path())?;
        assert!(worker.prepare_auto());
        let query = next_search(&mut worker);
        let mut film = arrival(Provider::Wikimedia);
        if with_cover {
            film.poster_url = "https://upload.wikimedia.org/wikipedia/commons/thumb/a/ab/Cover.jpg/330px-Cover.jpg".into();
            worker.posters.put(&film.poster_url, &png()?)?;
        }
        worker.receive(Response::SearchThenPause(
            query,
            vec![film],
            Duration::from_secs(30),
            true,
        ))?;
        worker.finish_auto();
        worker.resume_due(now() + 32)?;
        assert_eq!(worker.prepare_auto(), !with_cover);
        if !with_cover {
            assert_eq!(next_search(&mut worker).title, "Arrival");
        }
        assert!(worker.jobs.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn mixed_uses_exact_ids_for_secondary_fields_and_one_poster() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut worker = library(dir.path())?;
    let wiki = arrival(Provider::Wikimedia);
    let card = &worker.data.cards[0];
    assert!(worker.store.apply(card.id, card.revision, &wiki, false)?);
    worker.request(source(Provider::Mixed))?;
    assert!(!worker.prepare_auto()); // Existing Wiki result needs no repeat.
    for provider in [Provider::Tmdb, Provider::Poiskkino, Provider::Fanart] {
        worker.request(Request::SaveKey(provider, "test".into()))?;
    }
    assert!(worker.data.tmdb_key && worker.data.poiskkino_key && worker.data.fanart_key);
    assert!(worker.prepare_auto());
    let tmdb = next_search(&mut worker);
    assert!(tmdb.by_id && tmdb.title.is_empty() && tmdb.titles.is_empty());
    assert_eq!(tmdb.provider, Provider::Tmdb);
    let mut second = arrival(Provider::Tmdb);
    second.overview_ru = "Other story".into();
    second
        .ratings
        .push(Rating::new(RatingSource::Tmdb, 7.6, Some(12)).unwrap());
    worker.receive(Response::Search(tmdb, Ok(vec![second])))?;

    let poisk = next_search(&mut worker);
    assert_eq!(poisk.provider, Provider::Poiskkino);
    assert!(poisk.by_id && poisk.title.is_empty());
    let mut third = arrival(Provider::Poiskkino);
    third.id = "123".into();
    third
        .ratings
        .push(Rating::new(RatingSource::Imdb, 8.0, Some(120)).unwrap());
    worker.receive(Response::Search(poisk, Ok(vec![third])))?;

    let art = next_search(&mut worker);
    assert_eq!(art.provider, Provider::Fanart);
    assert!(art.by_id && art.title.is_empty());
    let poster = Movie {
        provider: Provider::Fanart,
        tmdb_id: "329865".into(),
        imdb: wiki.imdb.clone(),
        poster_url: "https://assets.fanart.tv/fanart/movies/329865/movieposter/arrival-21.jpg"
            .into(),
        ..Movie::default()
    };
    worker.receive(Response::Search(art, Ok(vec![poster])))?;
    let Some(Job::Poster(job)) = worker.jobs.pop_front() else {
        panic!("missing poster")
    };
    assert_eq!(job.provider, Provider::Fanart);
    worker.receive(Response::Poster(job, Ok(png()?)))?;
    worker.finish_auto();
    assert_eq!((worker.reviewed, worker.matched), (1, 0));
    assert_eq!(worker.data.cards.len(), 1);
    let movie = worker.data.cards[0].movie.as_ref().unwrap();
    assert_eq!(movie.overview_ru, wiki.overview_ru);
    assert_eq!(movie.provider, Provider::Wikimedia);
    assert_eq!(movie.poster_provider, Some(Provider::Fanart));
    assert_eq!(movie.tmdb_id(), "329865");
    assert_eq!(movie.poiskkino_id(), "123");
    assert_eq!(movie.ratings.len(), 2);
    assert!(worker.jobs.is_empty());
    worker.sync()?;
    assert!(!worker.prepare_auto());
    Ok(())
}

#[tokio::test]
async fn mixed_keeps_the_other_sources_running_when_one_pauses() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut worker = library(dir.path())?;
    worker
        .queue
        .push(download(dir.path(), "Moon.2009.mkv", false)?);
    worker.sync()?;
    worker.request(Request::SaveKey(Provider::Kinopoisk, "test".into()))?;
    worker.request(source(Provider::Mixed))?;
    assert!(worker.prepare_auto());
    let query = next_search(&mut worker);
    assert_eq!(query.provider, Provider::Kinopoisk);
    worker.receive(Response::Search(
        query,
        Err(provider::SearchError::Paused {
            message: "wait".into(),
            delay: Duration::from_secs(30),
        }),
    ))?;
    let first = next_search(&mut worker);
    let second = next_search(&mut worker);
    assert_eq!(first.provider, Provider::Wikimedia);
    assert_eq!(second.provider, Provider::Wikimedia);
    assert_ne!(first.id, second.id);
    assert!(worker.jobs.is_empty());
    Ok(())
}

#[tokio::test]
async fn complete_movie_is_network_silent_until_explicit_rating_refresh() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut worker = library(root)?;
    worker.request(source(Provider::Mixed))?;
    let mut film = arrival(Provider::Tmdb);
    film.poster_url = "https://image.tmdb.org/t/p/w780/Arrival.jpg".into();
    for source in [
        RatingSource::Tmdb,
        RatingSource::Kinopoisk,
        RatingSource::Imdb,
    ] {
        film.ratings
            .push(Rating::new(source, 7.6, Some(12)).unwrap());
    }
    let card = &worker.data.cards[0];
    let id = card.id;
    assert!(worker.store.apply(id, card.revision, &film, false)?);
    worker.posters.put(&film.poster_url, &png()?)?;
    drop(worker);

    let (mut worker, _) = setup(root)?;
    worker.request(Request::SaveKey(Provider::Tmdb, "test".into()))?;
    worker.request(Request::Opened)?;
    assert!(worker.shown.contains(&film.poster_url));
    assert!(!worker.prepare_auto());
    worker.request(Request::Opened)?;
    assert!(!worker.prepare_auto());
    worker.queue.push(download(root, "Moon.2009.mkv", false)?);
    worker.sync()?;
    assert!(worker.prepare_auto());
    while !worker.jobs.is_empty() {
        let q = next_search(&mut worker);
        assert_ne!(q.id, id);
        assert_eq!(q.title, "Moon");
        worker.receive(Response::Search(q, Ok(vec![])))?;
    }
    worker.finish_auto();
    worker.sync()?;
    assert!(!worker.prepare_auto());

    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    assert!(worker.prepare_auto());
    let q = next_search(&mut worker);
    assert_eq!(q.id, id);
    assert!(q.by_id && q.ratings_only && q.title.is_empty() && q.titles.is_empty());
    assert_eq!(q.provider, Provider::Tmdb);
    let mut response = arrival(Provider::Tmdb);
    response.overview_ru = "Do not replace an existing description".into();
    response
        .ratings
        .push(Rating::new(RatingSource::Tmdb, 7.8, Some(14)).unwrap());
    worker.receive(Response::Search(q, Ok(vec![response])))?;
    worker.finish_auto();
    assert!(worker.jobs.is_empty());
    let saved = worker
        .data
        .cards
        .iter()
        .find(|c| c.id == id)
        .unwrap()
        .movie
        .as_ref()
        .unwrap();
    assert_eq!(
        saved
            .ratings
            .iter()
            .find(|r| r.source == RatingSource::Tmdb)
            .unwrap()
            .tenths,
        78
    );
    assert_eq!(saved.overview_ru, film.overview_ru);
    assert_eq!(saved.poster_url, film.poster_url);
    worker.sync()?;
    assert!(!worker.prepare_auto());
    Ok(())
}

#[tokio::test]
async fn old_poster_is_upgraded_only_on_requested_rescan_and_only_once() -> Result<()> {
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut worker = library(root)?;
    let mut film = arrival(Provider::Wikimedia);
    film.poster_url =
        "https://upload.wikimedia.org/wikipedia/commons/thumb/a/ab/Cover.jpg/330px-Cover.jpg"
            .into();
    let card = &worker.data.cards[0];
    assert!(worker.store.apply(card.id, card.revision, &film, false)?);
    let hash = Sha256::digest(film.poster_url.as_bytes());
    fs::create_dir_all(root.join("library-posters"))?;
    fs::write(
        root.join("library-posters").join(format!("{hash:x}.png")),
        png()?,
    )?;
    worker.sync()?;
    assert!(worker.posters.legacy(&film.poster_url));
    assert!(worker.shown.contains(&film.poster_url));
    assert!(!worker.prepare_auto());
    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    assert!(worker.prepare_auto());
    let Some(Job::Poster(job)) = worker.jobs.pop_front() else {
        panic!("no poster")
    };
    assert_eq!(job.url, film.poster_url);
    worker.receive(Response::Poster(job, Ok(png()?)))?;
    worker.finish_auto();
    assert!(!worker.posters.legacy(&film.poster_url));
    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    assert!(!worker.prepare_auto());
    Ok(())
}

#[tokio::test]
async fn repeated_server_pauses_yield_to_other_movies_after_the_service_recovers() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut worker = library(dir.path())?;
    let first_id = worker.data.cards[0].id;
    worker
        .queue
        .push(download(dir.path(), "Moon.2009.mkv", false)?);
    let mut paused = None;
    for _ in 0..8 {
        assert!(worker.prepare_auto());
        let q = next_search(&mut worker);
        assert_eq!(*paused.get_or_insert(q.id), q.id);
        worker.receive(Response::Search(
            q,
            Err(provider::SearchError::Paused {
                message: "wait".into(),
                delay: Duration::from_secs(600),
            }),
        ))?;
        worker.finish_auto();
        assert!(worker.jobs.is_empty());
        worker.sync()?;
        worker.resume_due(now() + 602)?;
    }
    assert!(worker.prepare_auto());
    assert_ne!(next_search(&mut worker).id, first_id);
    assert!(worker.jobs.is_empty());
    Ok(())
}
