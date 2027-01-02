//! Exercise the real rescan and persistence paths with synthetic media and
//! local responses only. A test must never spend a user's provider quota.
use super::*;
use automatic::next_search;
use basic::{arrival, png};
use provider::SearchError;

fn wiki(automatic: bool, wiki_posters: bool) -> Request {
    Request::Configure {
        provider: Provider::Wikimedia,
        automatic,
        wiki_posters,
    }
}

fn next_poster(worker: &mut Worker) -> Poster {
    let Some(Job::Poster(job)) = worker.jobs.pop_front() else {
        panic!("no poster job")
    };
    let (id, revision) = job.retry.unwrap();
    assert_eq!(
        worker.saved_poster(id, revision).unwrap(),
        (job.provider, job.url.as_str())
    );
    job
}

#[tokio::test]
async fn rescan_and_repeat_visits_skip_recent_misses_until_expiry() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, rx) = setup(dir.path())?;
    worker
        .queue
        .push(download(dir.path(), "Arrival.2016.mkv", false)?);
    worker.request(Request::Opened)?;
    assert!(worker.prepare_auto());
    let first = next_search(&mut worker);
    worker.receive(Response::Search(first, Ok(vec![])))?;
    worker.finish_auto();
    worker.request(Request::Opened)?;
    assert!(!worker.prepare_auto());
    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    assert!(!worker.prepare_auto());
    worker.store.remember_attempt(
        worker.data.cards[0].id,
        Provider::Wikimedia,
        false,
        Some(0),
        AttemptReason::Empty,
    )?;
    worker.sync()?;
    assert!(worker.prepare_auto());
    let query = next_search(&mut worker);
    worker.receive(Response::Search(
        query,
        Ok(vec![arrival(Provider::Wikimedia)]),
    ))?;
    worker.finish_auto();
    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    assert!(!worker.prepare_auto());
    worker.request(wiki(false, false))?;
    worker.request(Request::Opened)?;
    assert!(!rx.try_iter().any(|e| matches!(e, Event::Scanned { .. })));
    worker
        .queue
        .push(download(dir.path(), "Moon.2009.mkv", false)?);
    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    assert!(!worker.prepare_auto());
    let events = rx.try_iter().collect::<Vec<_>>();
    assert!(matches!(events.last(), Some(Event::Scanned { .. })));
    assert!(
        events
            .iter()
            .any(|e| matches!(e,Event::Snapshot(s) if s.cards.len()==2))
    );
    worker.request(source(Provider::Local))?;
    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    assert!(!rx.try_iter().any(|e| matches!(e, Event::Scanned { .. })));
    assert!(!worker.prepare_auto());
    Ok(())
}

#[tokio::test]
async fn bilingual_titles_get_a_single_fallback_and_keep_part_and_year() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    worker.queue.push(download(
        dir.path(),
        "03.Снежный.путь.Часть.II.The.Snow.Trail.Part.2.2018.1080p.mkv",
        false,
    )?);
    worker.request(Request::Opened)?;
    assert!(worker.prepare_auto());
    let query = next_search(&mut worker);
    assert_eq!(query.title, "The Snow Trail Part 2");
    assert_eq!(query.year, Some(2018));
    let id = query.id;
    // Unrelated results (including a remake in another year) do not
    // preclude a second-language lookup.
    worker.receive(Response::Search(
        query,
        Ok(vec![Movie {
            title_en: "The Snow Trail Part 2".into(),
            year: Some(1998),
            ..Movie::default()
        }]),
    ))?;
    let second = next_search(&mut worker);
    assert_eq!(second.title, "Снежный путь Часть II");
    assert!(second.alternatives.is_empty());
    assert_eq!((second.id, second.year), (id, Some(2018)));
    worker.receive(Response::Search(
        second,
        Ok(vec![Movie {
            title_ru: "Снежный путь Часть II".into(),
            year: Some(2018),
            ..arrival(Provider::Wikimedia)
        }]),
    ))?;
    assert_eq!((worker.reviewed, worker.matched), (1, 1));
    assert!(worker.jobs.is_empty());
    assert!(worker.data.cards[0].title.starts_with("03 "));
    Ok(())
}

#[tokio::test]
async fn one_rejected_title_does_not_block_the_rest_of_the_catalog() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let (mut worker, _) = setup(root)?;
    worker.queue = vec![
        download(root, "Arrival.2016.mkv", false)?,
        download(root, "Moon.2009.mkv", false)?,
    ];
    worker.request(Request::Opened)?;
    assert!(worker.prepare_auto());
    let query = next_search(&mut worker);
    let id = query.id;
    worker.receive(Response::Search(
        query,
        Err(SearchError::Item("bad query".into())),
    ))?;
    let next = next_search(&mut worker);
    assert_ne!(id, next.id);
    worker.receive(Response::Search(next, Ok(vec![])))?;
    worker.finish_auto();
    assert_eq!((worker.reviewed, worker.skipped), (2, 1));
    worker.request(Request::Opened)?;
    assert!(!worker.prepare_auto());
    worker
        .queue
        .push(download(root, "Solaris.1972.mp4", false)?);
    worker.sync()?;
    assert!(worker.prepare_auto());
    assert_eq!(next_search(&mut worker).title, "Solaris");
    assert!(worker.jobs.is_empty());
    Ok(())
}

#[tokio::test]
async fn auto_resumes_saved_kp_links_in_wiki_mode_with_no_title_search_or_key() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    let card = saved_kp_movie(&mut worker, dir.path(), false)?;
    worker.request(wiki(true, false))?;
    assert!(worker.prepare_auto());
    let cover = next_poster(&mut worker);
    assert_eq!(cover.provider, Provider::Kinopoisk);
    assert!(!worker.data.kp_key && worker.jobs.is_empty());
    worker.receive(Response::Poster(cover, Err("Offline".to_owned().into())))?;
    worker.finish_auto();
    worker.request(Request::Opened)?;
    assert!(!worker.prepare_auto());
    worker.request(source(Provider::Kinopoisk))?;
    assert!(!worker.prepare_auto());
    assert_eq!(
        worker.data.cards[0],
        Card {
            poster_note: "Offline".into(),
            ..card
        }
    );
    Ok(())
}

#[tokio::test]
async fn wikidata_link_uses_kp_only_after_authorization_and_is_never_saved_as_wiki_art()
-> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    worker
        .queue
        .push(download(dir.path(), "Arrival.2016.mkv", false)?);
    worker.request(Request::Opened)?;
    assert!(worker.prepare_auto());
    let query = next_search(&mut worker);
    let mut movie = arrival(Provider::Wikimedia);
    movie.kp_id = "301".into();
    worker.receive(Response::Search(query, Ok(vec![movie.clone()])))?;
    worker.finish_auto();
    assert!(worker.jobs.is_empty() && !worker.data.cards[0].can_download_poster());
    worker.request(wiki(true, true))?;
    assert!(worker.prepare_auto());
    let first = next_poster(&mut worker);
    assert_eq!(first.provider, Provider::Kinopoisk);
    assert!(first.url.ends_with("/kp_small/301.jpg"));
    assert_eq!(
        worker.data.cards[0].movie.as_ref().unwrap().provider,
        Provider::Wikimedia
    );
    assert!(worker.jobs.is_empty());
    worker.request(wiki(true, false))?;
    assert!(worker.receive(Response::Poster(first, Ok(png()?))).is_err());
    assert!(worker.shown.is_empty());
    worker.request(source(Provider::Kinopoisk))?;
    assert!(worker.prepare_auto());
    let cover = next_poster(&mut worker);
    let mut bytes = std::io::Cursor::new(Vec::new());
    image::RgbImage::new(30, 40).write_to(&mut bytes, image::ImageFormat::Jpeg)?;
    let response = provider::simulated_kinopoisk(&cover.url, Some(bytes.get_ref())).await;
    worker.receive(Response::Poster(cover, response))?;
    assert_eq!(worker.shown.len(), 1);
    worker.finish_auto();
    worker.request(source(Provider::Local))?;
    assert!(!worker.prepare_auto());
    assert!(!worker.data.cards[0].can_download_poster());
    assert_eq!(
        worker.store.snapshot()?.cards[0].movie.as_ref(),
        Some(&movie)
    );
    Ok(())
}

#[tokio::test]
async fn a_combined_batch_processes_only_confirmed_links_and_titles() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    let saved = saved_kp_movie(&mut worker, dir.path(), false)?;
    worker.request(wiki(false, false))?;
    worker
        .queue
        .push(download(dir.path(), "Arrival.2016.mkv", false)?);
    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    let new = worker.data.cards.iter().find(|c| c.id != saved.id).unwrap();
    let target = (new.id, new.revision);
    worker
        .queue
        .push(download(dir.path(), "Moon.2009.mkv", false)?);
    worker.sync()?;
    worker.request(Request::Metadata {
        provider: Provider::Wikimedia,
        single: false,
        targets: vec![target],
        posters: vec![(saved.id, saved.revision)],
    })?;
    let cover = next_poster(&mut worker);
    assert_eq!(cover.provider, Provider::Kinopoisk);
    worker.receive(Response::Poster(cover, Ok(png()?)))?;
    assert!(worker.retries.is_none());
    let query = next_search(&mut worker);
    assert_eq!(query.title, "Arrival");
    worker.receive(Response::Search(
        query,
        Ok(vec![arrival(Provider::Wikimedia)]),
    ))?;
    assert!(worker.jobs.is_empty() && worker.client.is_none());
    Ok(())
}

#[tokio::test]
async fn kp_enrichment_must_match_the_recorded_cross_reference() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    worker
        .queue
        .push(download(dir.path(), "Arrival.2016.mkv", false)?);
    worker.request(Request::Opened)?;
    let mut wiki = arrival(Provider::Wikimedia);
    wiki.overview_ru.clear();
    wiki.overview_en.clear();
    wiki.imdb.clear();
    wiki.kp_id = "301".into();
    let card = &worker.data.cards[0];
    assert!(worker.store.apply(card.id, card.revision, &wiki, false)?);
    worker.request(source(Provider::Kinopoisk))?;
    let query = Query::catalog(&worker.data.cards[0], Provider::Kinopoisk, false);
    assert!(worker.current_query(&query));
    let mut kp = arrival(Provider::Kinopoisk);
    kp.id = "302".into();
    assert!(!worker.can_apply(&query, &kp));
    kp.id = "301".into();
    assert!(worker.can_apply(&query, &kp));
    Ok(())
}

#[tokio::test]
async fn confirmed_batch_preserves_a_plot_added_while_the_request_was_running() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    worker
        .queue
        .push(download(dir.path(), "Arrival.2016.mkv", false)?);
    worker.request(Request::Opened)?;
    worker.request(wiki(false, false))?;
    let card = &worker.data.cards[0];
    worker.request(Request::Metadata {
        provider: Provider::Wikimedia,
        single: false,
        targets: vec![(card.id, card.revision)],
        posters: vec![],
    })?;
    let query = next_search(&mut worker);
    fs::write(
        dir.path().join("Arrival.2016.nfo"),
        "<movie><plot>Local story</plot></movie>",
    )?;
    worker.sync()?;
    worker.receive(Response::Search(
        query,
        Ok(vec![arrival(Provider::Wikimedia)]),
    ))?;
    assert_eq!(
        worker.data.cards[0].movie.as_ref().unwrap().provider,
        Provider::Local
    );
    assert!(worker.store.snapshot()?.cards[0].movie.is_none());
    Ok(())
}

#[tokio::test]
async fn verified_cover_survives_a_plot_upgrade_without_requesting_the_old_provider() -> Result<()>
{
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    worker
        .queue
        .push(download(dir.path(), "Arrival.2016.mkv", false)?);
    worker.request(Request::Opened)?;
    let mut movie = arrival(Provider::Wikimedia);
    movie.overview_en.clear();
    movie.overview_ru.clear();
    movie.kp_id = "301".into();
    let url = provider::linked_kp_url(&movie).unwrap();
    worker.posters.put(&url, &png()?)?;
    let card = &worker.data.cards[0];
    assert!(worker.store.apply(card.id, card.revision, &movie, false)?);
    worker.sync()?;
    let card = &worker.data.cards[0];
    let mut refreshed = movie.clone();
    refreshed.kp_id.clear();
    assert!(
        worker
            .store
            .apply(card.id, card.revision, &refreshed, false)?
    );
    worker.request(source(Provider::Tmdb))?;
    let card = &worker.data.cards[0];
    assert_eq!(card.movie.as_ref().unwrap().kp_id, "301");
    assert!(
        worker
            .store
            .apply(card.id, card.revision, &arrival(Provider::Tmdb), false)?
    );
    worker.sync()?;
    let card = &worker.data.cards[0];
    assert_eq!(card.movie.as_ref().unwrap().poster_url, url);
    assert_eq!(card.poster_provider(), None);
    worker.shown.clear();
    worker.posters.clear()?;
    worker.sync()?;
    assert!(
        worker.data.cards[0]
            .movie
            .as_ref()
            .unwrap()
            .poster_url
            .is_empty()
    );
    assert!(!worker.prepare_auto());
    Ok(())
}

#[tokio::test]
async fn rescan_repairs_only_authorized_thumbnails_that_failed_to_display() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    let card = saved_kp_movie(&mut worker, dir.path(), false)?;
    let url = card.movie.unwrap().poster_url;
    worker.shown.insert(url.clone());
    worker.request(wiki(true, false))?;
    assert!(!worker.prepare_auto());
    worker.request(Request::Sync {
        failed_posters: vec!["unknown".to_owned(), url.clone()],
    })?;
    assert!(worker.prepare_auto());
    let job = next_poster(&mut worker);
    assert_eq!(job.url, url);
    assert!(worker.jobs.is_empty());
    worker.receive(Response::Poster(job, Ok(png()?)))?;
    worker.finish_auto();
    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    assert!(!worker.prepare_auto());
    Ok(())
}
