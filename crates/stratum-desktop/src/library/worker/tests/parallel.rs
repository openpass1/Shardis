use super::super::automatic::now;
use super::*;
use automatic::next_search;
use basic::{arrival, png};

const COVER: &str = "https://kinopoiskapiunofficial.tech/images/posters/kp_small/301.jpg";
const ALT: &str = "https://image.tmdb.org/t/p/w780/Arrival.jpg";

fn assembled(root: &Path, alternate: bool) -> Result<(Worker, mpsc::Receiver<Event>)> {
    let (mut worker, rx) = setup(root)?;
    worker
        .queue
        .push(download(root, "Arrival.2016.mkv", false)?);
    worker.request(Request::Opened)?;
    if !alternate {
        worker.request(Request::SaveKey(Provider::Tmdb, "test".into()))?;
    }
    worker.request(source(Provider::Mixed))?;
    let card = &worker.data.cards[0];
    let mut movie = arrival(Provider::Kinopoisk);
    movie.id = "301".into();
    movie.tmdb_id = "329865".into();
    movie.poster_url = COVER.into();
    if alternate {
        movie.poster_alternatives.push((Provider::Tmdb, ALT.into()));
    }
    assert!(worker.store.apply(card.id, card.revision, &movie, false)?);
    worker.sync()?;
    assert!(worker.prepare_auto());
    rx.try_iter().for_each(drop);
    Ok((worker, rx))
}

#[tokio::test]
async fn metadata_finishes_during_a_slow_image_and_its_revision_does_not_duplicate_downloads()
-> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, rx) = assembled(dir.path(), false)?;
    let Some(Job::Poster(poster)) = worker.stage_offline() else {
        panic!("missing poster")
    };
    let Some(Job::Search(query)) = worker.stage_offline() else {
        panic!("waiting on poster")
    };
    assert_eq!(query.provider, Provider::Tmdb);
    assert!(worker.stage_offline().is_none());
    let mut film = arrival(Provider::Tmdb);
    film.runtime = Some(116);
    film.poster_url = ALT.into();
    worker.finished(Response::Search(query, Ok(vec![film])))?;
    worker.finish_auto();
    assert!(worker.auto.running && worker.picture.is_some() && worker.jobs.is_empty());
    assert_eq!(
        worker.data.cards[0].movie.as_ref().unwrap().runtime,
        Some(116)
    );
    assert_ne!(worker.data.cards[0].revision, poster.retry.unwrap().1);
    let events = rx.try_iter().collect::<Vec<_>>();
    assert!(
        events
            .iter()
            .any(|e| matches!(e,Event::Cards(rows) if rows.len()==1))
    );
    assert!(!events.iter().any(|e| matches!(e, Event::Snapshot(_))));
    worker.finished(Response::Poster(poster, Ok(png()?)))?;
    worker.finish_auto();
    assert!(worker.idle() && !worker.auto.running && worker.shown.contains(COVER));
    assert!(worker.jobs.is_empty());
    Ok(())
}

#[tokio::test]
async fn cancel_invalidates_both_lanes_before_any_cache_write() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = assembled(dir.path(), false)?;
    let Some(Job::Poster(poster)) = worker.stage_offline() else {
        panic!("missing poster")
    };
    let Some(Job::Search(query)) = worker.stage_offline() else {
        panic!("missing search")
    };
    let epoch = worker.generation;
    let original = worker.data.cards[0].clone();
    worker.request(Request::CancelBatch)?;
    worker.request(Request::Finished(
        epoch,
        Response::Poster(poster, Ok(png()?)),
    ))?;
    worker.request(Request::Finished(
        epoch,
        Response::Search(query, Ok(vec![arrival(Provider::Tmdb)])),
    ))?;
    assert_eq!(worker.data.cards[0], original);
    assert!(worker.idle() && worker.posters.get(COVER).is_none());
    Ok(())
}

#[tokio::test]
async fn host_backoff_uses_a_verified_alternative_before_any_new_title_lookup() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = assembled(dir.path(), true)?;
    let Some(Job::Poster(original)) = worker.jobs.pop_front() else {
        panic!("missing poster")
    };
    worker.receive(Response::Poster(
        original,
        Err(provider::PosterError {
            message: "connect failed".into(),
            pause: None,
            host_pause: Some(Duration::from_secs(60)),
        }),
    ))?;
    assert!(worker.data.cards[0].poster_note.contains("connect failed"));
    assert!(!worker.posters_paused(Provider::Kinopoisk) && !worker.blocked(Provider::Kinopoisk));
    let Some(Job::Poster(alternate)) = worker.jobs.pop_front() else {
        panic!("missing alternate")
    };
    assert_eq!(alternate.url, ALT);
    assert_eq!(
        worker.data.cards[0].movie.as_ref().unwrap().poster_url,
        COVER
    );
    worker.receive(Response::Poster(alternate, Ok(png()?)))?;
    let card = &worker.data.cards[0];
    assert!(card.poster_note.is_empty());
    let saved = card.movie.as_ref().unwrap();
    assert_eq!(saved.poster_url, ALT);
    assert_eq!(saved.cached_poster, COVER);
    assert!(worker.jobs.is_empty());
    Ok(())
}

#[tokio::test]
async fn one_timeout_defers_only_that_card_then_resumes_it() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    for name in ["Arrival.2016.mkv", "Moon.2009.mkv"] {
        worker.queue.push(download(dir.path(), name, false)?);
    }
    worker.request(Request::Opened)?;
    assert!(worker.prepare_auto());
    let first = next_search(&mut worker);
    let retry = first.id;
    worker.receive(Response::Search(
        first,
        Err(provider::SearchError::Transient("timeout".into())),
    ))?;
    assert!(!worker.blocked(Provider::Wikimedia));
    let second = next_search(&mut worker);
    assert_ne!(second.id, retry);
    worker.receive(Response::Search(second, Ok(vec![])))?;
    worker.finish_auto();
    worker.sync()?;
    assert!(!worker.prepare_auto());
    worker.resume_due(now() + 32)?;
    assert!(worker.prepare_auto());
    assert_eq!(next_search(&mut worker).id, retry);
    assert!(worker.jobs.is_empty());
    Ok(())
}

#[tokio::test]
async fn manual_auto_recalls_results_and_keeps_wrong_years_for_user_review() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, rx) = setup(dir.path())?;
    worker
        .queue
        .push(download(dir.path(), "The.Odyssey.2026.mkv", false)?);
    worker.request(Request::Opened)?;
    let card = worker.data.cards[0].clone();
    let request = |ticket| Request::Lookup {
        mixed: true,
        private_consent: false,
        card: card.id,
        revision: card.revision,
        title: "The Odyssey".into(),
        year: Some(2026),
        providers: vec![Provider::Wikimedia],
        ticket,
    };
    worker.request(request(1))?;
    let Some(Job::Search(first)) = worker.jobs.pop_front() else {
        panic!("first")
    };
    let mut earlier = arrival(Provider::Wikimedia);
    earlier.year = Some(1997);
    worker.receive(Response::Search(first, Ok(vec![earlier])))?;
    let Some(Job::Search(second)) = worker.jobs.pop_front() else {
        panic!("second")
    };
    assert_eq!(second.title, "Odyssey");
    let mut film = arrival(Provider::Wikimedia);
    film.id = "Q321".into();
    film.year = Some(2026);
    worker.receive(Response::Search(second, Ok(vec![film])))?;
    worker.request(request(2))?;
    assert!(worker.jobs.is_empty() && worker.client.is_none());
    let batches = rx
        .try_iter()
        .filter(
            |e| matches!(e,Event::Results{result:Ok(v),..} if v.len()==2 && v[0].year==Some(2026)),
        )
        .count();
    assert_eq!(batches, 2);
    assert_eq!(worker.data.cards[0], card);
    Ok(())
}

#[tokio::test]
async fn stale_or_unapproved_private_lookups_cannot_hold_the_auto_queue() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, rx) = setup(dir.path())?;
    let old = download(dir.path(), "Arrival.2016.mkv", true)?;
    worker.queue.push(old.clone());
    worker.request(Request::Opened)?;
    let c = worker.data.cards[0].clone();
    let request = |approved| Request::Lookup {
        mixed: false,
        private_consent: approved,
        card: c.id,
        revision: c.revision,
        title: c.title.clone(),
        year: c.year,
        providers: vec![Provider::Wikimedia],
        ticket: 4,
    };
    worker.request(request(false))?;
    assert!(worker.lookup.is_none() && worker.jobs.is_empty());
    assert!(rx.try_iter().any(|e| matches!(
        e,
        Event::Results {
            ticket: 4,
            result: Err(_),
            ..
        }
    )));
    worker.request(request(true))?;
    let Some(Job::Search(_)) = worker.stage_offline() else {
        panic!("missing lookup")
    };
    fs::remove_file(old.path)?;
    worker.queue = vec![download(dir.path(), "Moon.2009.mkv", false)?];
    worker.sync()?;
    assert!(worker.lookup.is_none() && worker.idle());
    assert!(worker.prepare_auto());
    assert_eq!(next_search(&mut worker).title, "Moon");
    Ok(())
}

#[tokio::test]
async fn a_working_cached_alternative_survives_manual_selection_of_the_same_film() -> Result<()> {
    for old_works in [false, true] {
        let dir = tempfile::tempdir()?;
        let (mut worker, _) = assembled(dir.path(), true)?;
        let card = worker.data.cards[0].clone();
        if old_works {
            worker.posters.put(COVER, &png()?)?;
        }
        worker.posters.put(ALT, &png()?)?;
        let mut selected = arrival(Provider::Tmdb);
        selected.poster_url = ALT.into();
        worker.request(Request::Apply {
            card: card.id,
            revision: card.revision,
            movie: Box::new(selected),
        })?;
        let expected = if old_works { COVER } else { ALT };
        assert_eq!(
            worker.data.cards[0].movie.as_ref().unwrap().poster_url,
            expected
        );
        assert!(worker.shown.contains(expected) && worker.jobs.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn an_incomplete_plausible_match_cannot_be_overruled_by_an_alias() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    worker
        .queue
        .push(download(dir.path(), "The.Lantern.2026.mkv", false)?);
    worker.request(Request::Opened)?;
    worker.request(Request::SaveKey(Provider::Tmdb, "test".into()))?;
    worker.request(source(Provider::Tmdb))?;
    assert!(worker.prepare_auto());
    let first = next_search(&mut worker);
    assert!(!first.alternatives.is_empty());
    let candidate = Movie {
        provider: Provider::Tmdb,
        id: "1".into(),
        title_en: first.title.clone(),
        year: first.year,
        incomplete_search: true,
        ..Default::default()
    };
    worker.receive(Response::Search(first, Ok(vec![candidate])))?;
    assert!(worker.jobs.is_empty() && worker.data.cards[0].movie.is_none());
    Ok(())
}

#[tokio::test]
async fn partial_wiki_timeout_keeps_the_first_article_and_retries_only_once() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    worker
        .queue
        .push(download(dir.path(), "Arrival.2016.mkv", false)?);
    worker.request(Request::Opened)?;
    assert!(worker.prepare_auto());
    let first = next_search(&mut worker);
    let mut partial = arrival(Provider::Wikimedia);
    partial.overview_en.clear();
    worker.receive(Response::Partial(first, vec![partial.clone()]))?;
    worker.finish_auto();
    assert!(
        worker.data.cards[0]
            .movie
            .as_ref()
            .unwrap()
            .has_description()
    );
    assert!(!worker.blocked(Provider::Wikimedia));
    worker.resume_due(now() + 32)?;
    assert!(worker.prepare_auto());
    let second = next_search(&mut worker);
    worker.receive(Response::Partial(second, vec![partial]))?;
    worker.finish_auto();
    worker.resume_due(now() + 64)?;
    assert!(!worker.prepare_auto());
    Ok(())
}
