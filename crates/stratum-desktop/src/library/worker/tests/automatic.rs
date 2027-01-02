//! Drive the real admission and reply paths without contacting live providers.
use super::*;
use basic::{arrival, png};

pub(super) fn next_search(worker: &mut Worker) -> Query {
    let Some(Job::Search(query)) = worker.jobs.pop_front() else {
        panic!("missing automatic search");
    };
    assert!(worker.current_query(&query));
    assert!(query.ticket.is_none() && !query.single);
    query
}

#[tokio::test]
async fn only_new_movies_trigger_search_and_cached_art_and_decisions_survive_restart() -> Result<()>
{
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let (mut worker, _) = setup(root)?;
    let file = download(root, "Arrival.2016.mkv", false)?;
    worker.queue = vec![file.clone()];
    worker.sync()?;
    assert!(!worker.prepare_auto()); // Not opened yet.
    worker.request(Request::Opened)?;
    assert!(worker.prepare_auto());
    let query = next_search(&mut worker);
    assert_eq!(query.title, "Arrival");
    let mut movie = arrival(Provider::Wikimedia);
    movie.poster_url =
        "https://upload.wikimedia.org/wikipedia/commons/thumb/a/ab/Cover.jpg/330px-Cover.jpg"
            .into();
    worker.receive(Response::Search(query, Ok(vec![movie.clone()])))?;
    let Some(Job::Poster(poster)) = worker.jobs.pop_front() else {
        panic!("missing cover")
    };
    assert_eq!(poster.url, movie.poster_url);
    assert!(poster.retry.is_some());
    worker.receive(Response::Poster(poster, Ok(png()?)))?;
    worker.finish_auto();
    assert!(worker.jobs.is_empty());
    for action in [
        Request::Opened,
        Request::Sync {
            failed_posters: vec![],
        },
    ] {
        worker.request(action)?;
        assert!(!worker.prepare_auto());
    }
    let files = vec![file, download(root, "Moon.2009.mkv", false)?];
    worker.queue = files.clone();
    worker.sync()?;
    assert!(worker.prepare_auto());
    let query = next_search(&mut worker);
    assert_eq!(query.title, "Moon");
    let id = query.id;
    worker.receive(Response::Search(query, Ok(vec![])))?;
    worker.finish_auto();
    assert!(worker.jobs.is_empty());
    drop(worker);

    let (mut worker, _) = setup(root)?;
    worker.queue = files;
    worker.sync()?;
    worker.request(Request::Opened)?;
    assert!(!worker.prepare_auto());
    assert!(worker.shown.contains(&movie.poster_url));
    let card = worker.data.cards.iter().find(|c| c.id == id).unwrap();
    assert!(!card.lookup_note.is_empty());
    worker.request(Request::Metadata {
        posters: vec![],
        provider: Provider::Wikimedia,
        targets: vec![(id, card.revision)],
        single: false,
    })?;
    assert!(worker.jobs.is_empty());
    assert!(worker.client.is_none());
    Ok(())
}

#[tokio::test]
async fn background_respects_opt_out_keys_private_unknown_year_nfo_and_cancel() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let (mut worker, _) = setup(root)?;
    fs::write(
        root.join("Moon.2009.nfo"),
        "<movie><plot>From disk</plot></movie>",
    )?;
    worker.queue = vec![
        download(root, "Moon.2009.mkv", false)?,
        download(root, "Private.2021.mp4", true)?,
        download(root, "Unknown.mkv", false)?,
        download(root, "Arrival.2016.mkv", false)?,
    ];
    worker.request(Request::Opened)?;
    assert_eq!(worker.data.cards.len(), 4);
    worker.request(Request::Configure {
        wiki_posters: false,
        provider: Provider::Wikimedia,
        automatic: false,
    })?;
    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    assert!(!worker.prepare_auto());
    for provider in [Provider::Local, Provider::Kinopoisk, Provider::Tmdb] {
        worker.request(source(provider))?;
        assert!(!worker.prepare_auto());
    }
    worker.request(source(Provider::Wikimedia))?;
    assert!(worker.prepare_auto() && worker.jobs.len() == 1);
    worker.request(Request::CancelBatch)?;
    worker.request(Request::Opened)?;
    assert!(!worker.prepare_auto() && worker.jobs.is_empty());
    worker
        .queue
        .push(download(root, "Solaris.1972.mp4", false)?);
    worker.sync()?;
    assert!(worker.prepare_auto() && worker.jobs.len() == 1);
    let another = next_search(&mut worker);
    assert_eq!(another.title, "Solaris");
    worker.receive(Response::Search(another, Ok(vec![])))?;
    worker.finish_auto();
    worker.request(source(Provider::Wikimedia))?;
    assert!(worker.prepare_auto() && worker.jobs.len() == 1);
    let query = next_search(&mut worker);
    assert_eq!(query.title, "Arrival");
    // A plot arrived while the request was in flight.
    fs::write(
        root.join("Arrival.2016.nfo"),
        "<movie><plot>Saved locally</plot></movie>",
    )?;
    worker.sync()?;
    assert!(!worker.current_query(&query));
    worker.receive(Response::Search(
        query,
        Ok(vec![arrival(Provider::Wikimedia)]),
    ))?;
    worker.finish_auto();
    assert!(!worker.prepare_auto());
    assert!(
        worker
            .store
            .snapshot()?
            .cards
            .iter()
            .all(|c| c.movie.is_none())
    );
    Ok(())
}

#[tokio::test]
async fn missing_saved_cover_is_the_only_request_even_without_a_metadata_key() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    let saved = saved_kp_movie(&mut worker, dir.path(), false)?;
    worker.request(source(Provider::Kinopoisk))?;
    assert!(!worker.data.kp_key);
    assert!(worker.prepare_auto());
    let Some(Job::Poster(job)) = worker.jobs.pop_front() else {
        panic!("missing automatic poster job")
    };
    assert_eq!(job.retry, Some((saved.id, saved.revision)));
    assert!(worker.jobs.is_empty());
    worker.receive(Response::Poster(job, Err(String::from("Offline").into())))?;
    worker.finish_auto();
    worker.sync()?;
    assert!(!worker.prepare_auto());
    assert_eq!(
        worker.data.cards[0],
        Card {
            poster_note: "Offline".into(),
            ..saved
        }
    );
    // A confirmed retry remains available during the cooldown.
    worker.request(Request::RetryPoster {
        card: saved.id,
        revision: saved.revision,
    })?;
    assert!(matches!(worker.jobs.pop_front(), Some(Job::Poster(_))));
    Ok(())
}

#[tokio::test]
async fn network_failure_is_throttled_across_opens_new_files_and_restarts() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let files = vec![
        download(root, "Arrival.2016.mkv", false)?,
        download(root, "Moon.2009.mkv", false)?,
    ];
    let (mut worker, _) = setup(root)?;
    worker.queue = files.clone();
    worker.request(Request::Opened)?;
    assert!(worker.prepare_auto() && worker.jobs.len() == 2);
    let query = next_search(&mut worker);
    let id = query.id;
    worker.receive(Response::Search(query, Err("Offline".to_owned().into())))?;
    worker.finish_auto();
    assert!(worker.jobs.is_empty());
    drop(worker);
    let (mut worker, _) = setup(root)?;
    worker.queue = files;
    worker.sync()?;
    worker.request(Request::Opened)?;
    assert!(!worker.prepare_auto());
    worker
        .queue
        .push(download(root, "Solaris.1972.mp4", false)?);
    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    assert!(!worker.prepare_auto());
    worker.store.remember_attempt(
        id,
        Provider::Wikimedia,
        false,
        Some(0),
        AttemptReason::Unavailable,
    )?;
    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    assert!(worker.prepare_auto() && worker.jobs.len() == 3);
    Ok(())
}
