use std::{fs, sync::mpsc};

use super::*;

fn setup(profile: &Path) -> Result<(Worker, mpsc::Receiver<Event>)> {
    let (input, requests) = mpsc::channel();
    let (events, rx) = mpsc::channel();
    let port = Port {
        input,
        requests,
        events,
    };
    Ok((Worker::open(profile, port, Handle::current())?, rx))
}

fn download(profile: &Path, name: &str, private: bool) -> Result<QueueFile> {
    let path = profile.join(name);
    fs::write(&path, b"example")?;
    Ok(QueueFile {
        root: profile.to_owned(),
        path,
        size: 7,
        private,
        ready: true,
        original: false,
    })
}

#[tokio::test]
async fn live_folder_detects_removal_without_a_refresh_request() -> Result<()> {
    let profile = tempfile::tempdir()?;
    let folder = tempfile::tempdir()?;
    let file = download(folder.path(), "Arrival.2016.mkv", false)?;
    fs::File::options()
        .write(true)
        .open(&file.path)?
        .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1_600_000_000))?;
    let (input, requests) = mpsc::channel();
    let (events, rx) = mpsc::channel();
    let port = Port {
        input: input.clone(),
        requests,
        events,
    };
    let path = profile.path().to_owned();
    let handle = Handle::current();
    let thread = std::thread::spawn(move || run(path, port, handle));
    let next = |count: usize| -> Result<()> {
        let end = Instant::now() + Duration::from_secs(12);
        while let Ok(event) = rx.recv_timeout(end.saturating_duration_since(Instant::now())) {
            if matches!(event, Event::Snapshot(s) if s.folders.len() == 1 && s.cards.len() == count)
            {
                return Ok(());
            }
        }
        anyhow::bail!("No update for {count} movies")
    };
    // The UI can send a folder before the scheduler has published its queue.
    input.send(Request::AddFolder(folder.path().to_owned(), true))?;
    input.send(Request::Queue(Vec::new()))?;
    let result = next(1).and_then(|_| {
        fs::remove_file(file.path)?;
        next(0)
    });
    input.send(Request::Stop)?;
    thread.join().unwrap();
    result
}

#[tokio::test]
async fn del_retains_video_then_explorer_removal_drops_it_without_web_requests() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, rx) = setup(dir.path())?;
    let file = download(dir.path(), "Arrival.2016.mkv", false)?;
    worker.queue.push(file.clone());
    worker.sync()?;
    assert!(worker.data.cards.is_empty());
    worker.dispatch(Request::Downloads(true));
    let id = worker.data.cards[0].id;
    worker.dispatch(Request::Queue(vec![]));
    assert_eq!(worker.data.cards[0].id, id);
    fs::remove_file(file.path)?;
    worker.dispatch(Request::Sync);
    assert!(worker.data.cards.is_empty());
    assert!(worker.client.is_none() && worker.jobs.is_empty());
    assert!(
        rx.try_iter()
            .any(|e| matches!(e, Event::Snapshot(s) if s.cards.len() == 1))
    );
    Ok(())
}

#[tokio::test]
async fn batch_uses_confirmed_revisions_and_cancel_discards_late_replies() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, rx) = setup(dir.path())?;
    for (name, private) in [
        ("Old.2020.mp4", false),
        ("Private.2017.avi", true),
        ("NoYear.mkv", false),
        ("Arrival.2016.mkv", false),
    ] {
        worker.queue.push(download(dir.path(), name, private)?);
    }
    worker.request(Request::Downloads(true))?;
    worker.request(Request::Source(Provider::Tmdb))?;
    let targets = worker
        .data
        .cards
        .iter()
        .map(|c| (c.id, c.revision + i64::from(c.title == "Old")))
        .collect();
    worker
        .queue
        .push(download(dir.path(), "New.2018.avi", false)?);
    worker.sync()?;
    worker.request(Request::Metadata {
        provider: Provider::Tmdb,
        targets,
        single: false,
    })?;
    assert!(rx.try_iter().any(|e| matches!(e, Event::BatchStarted)));
    assert_eq!(worker.jobs.len(), 1);
    let Some(Job::Search(query)) = worker.jobs.pop_front() else {
        panic!("missing lookup")
    };
    assert_eq!(query.title, "Arrival");
    let epoch = worker.generation;
    worker.dispatch(Request::CancelBatch);
    let movie = Movie {
        provider: Provider::Tmdb,
        id: "1".into(),
        title_en: query.title.clone(),
        year: query.year,
        ..Movie::default()
    };
    worker.dispatch(Request::Finished(
        epoch,
        Response::Search(query, Ok(vec![movie])),
    ));
    assert!(worker.data.cards.iter().all(|c| c.movie.is_none()));
    assert!(worker.client.is_none());
    Ok(())
}

#[tokio::test]
async fn choosing_a_result_stops_comparison_and_never_switches_the_default_provider() -> Result<()>
{
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    worker
        .queue
        .push(download(dir.path(), "Arrival.2016.mkv", true)?);
    worker.request(Request::Downloads(true))?;
    worker.request(Request::Source(Provider::Kinopoisk))?;
    let card = worker.data.cards[0].clone();
    worker.request(Request::Lookup {
        card: card.id,
        revision: card.revision,
        title: card.title.clone(),
        year: card.year,
        providers: vec![Provider::Tmdb, Provider::Kinopoisk],
        ticket: 4,
    })?;
    worker.request(Request::CancelLookup(3))?;
    assert_eq!(worker.jobs.len(), 2);
    let movie = Movie {
        provider: Provider::Tmdb,
        id: "1".into(),
        title_en: card.title,
        year: card.year,
        ..Movie::default()
    };
    worker.request(Request::Apply {
        card: card.id,
        revision: card.revision,
        movie: Box::new(movie.clone()),
    })?;
    assert!(worker.jobs.is_empty() && worker.lookup.is_none());
    assert_eq!(worker.data.provider, Provider::Kinopoisk);
    assert!(worker.data.cards[0].manual);
    assert_eq!(worker.data.cards[0].movie.as_ref(), Some(&movie));
    worker.dispatch(Request::Clear);
    assert!(worker.data.cards.is_empty() && card.files[0].path.exists());
    Ok(())
}
