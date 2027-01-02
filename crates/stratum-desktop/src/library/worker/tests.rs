use std::{fs, sync::mpsc};

use super::*;
use crate::library::Card;
mod automatic;
mod basic;
mod fill;
mod mixed;
mod monitoring;
mod parallel;
mod preview;
mod recovery;
mod scale;

fn source(provider: Provider) -> Request {
    Request::Configure {
        wiki_posters: false,
        provider,
        automatic: true,
    }
}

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
        proof: None,
    })
}

fn saved_kp_movie(worker: &mut Worker, profile: &Path, private: bool) -> Result<Card> {
    worker
        .queue
        .push(download(profile, "The.Matrix.1999.mkv", private)?);
    worker.request(Request::Downloads(true))?;
    let card = &worker.data.cards[0];
    worker.request(Request::Apply {
        card: card.id,
        revision: card.revision,
        movie: Box::new(Movie {
            provider: Provider::Kinopoisk,
            id: "301".into(),
            title_ru: "Матрица".into(),
            overview_ru: "Сохранённое описание".into(),
            ..Movie::default()
        }),
    })?;
    Ok(worker.data.cards[0].clone())
}

#[tokio::test]
async fn retry_only_downloads_the_saved_poster_and_preserves_the_manual_choice() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, rx) = setup(dir.path())?;
    let card = saved_kp_movie(&mut worker, dir.path(), false)?;
    let url = "https://kinopoiskapiunofficial.tech/images/posters/kp_small/301.jpg";
    assert_eq!(card.movie.as_ref().unwrap().poster_url, url);
    let retry = || Request::RetryPoster {
        card: card.id,
        revision: card.revision,
    };
    assert!(worker.request(retry()).is_err());
    worker.request(source(Provider::Tmdb))?;
    assert!(worker.request(retry()).is_err());
    worker.request(source(Provider::Kinopoisk))?;
    worker.sync()?;
    assert!(worker.jobs.is_empty() && worker.client.is_none() && !worker.data.kp_key);
    worker.request(retry())?;
    let Some(Job::Poster(poster)) = worker.jobs.pop_front() else {
        panic!("missing poster job");
    };
    assert!(worker.jobs.is_empty());
    assert_eq!(poster.provider, Provider::Kinopoisk);
    assert_eq!(poster.url, url);
    assert_eq!(poster.retry, Some((card.id, card.revision)));
    let mut bytes = std::io::Cursor::new(Vec::new());
    image::RgbImage::new(30, 40).write_to(&mut bytes, image::ImageFormat::Jpeg)?;
    worker.receive(Response::Poster(poster, Ok(bytes.into_inner())))?;
    assert!(
        rx.try_iter()
            .any(|e| matches!(e, Event::Poster(u,path,_) if u == url && path.is_file()))
    );
    assert!(worker.posters.get(url).is_some());
    worker.sync()?;
    assert_eq!(worker.data.cards[0], card);
    assert!(card.manual && worker.jobs.is_empty() && worker.client.is_none());
    Ok(())
}

#[tokio::test]
async fn confirm_missing_covers_uses_saved_provider_after_source_change_without_search()
-> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, rx) = setup(dir.path())?;
    let card = saved_kp_movie(&mut worker, dir.path(), false)?;
    let request = |revision| Request::RetryPosters {
        targets: vec![(card.id, revision); 2],
    };
    worker.request(source(Provider::Local))?;
    assert!(worker.request(request(card.revision)).is_err());
    worker.request(source(Provider::Wikimedia))?;
    worker.request(request(card.revision + 1))?;
    assert!(worker.jobs.is_empty());
    worker.request(request(card.revision))?;
    let Some(Job::Poster(job)) = worker.jobs.pop_front() else {
        panic!("no poster job")
    };
    assert!(worker.jobs.is_empty() && worker.client.is_none() && !worker.data.kp_key);
    assert_eq!(job.provider, Provider::Kinopoisk);
    assert_eq!(job.retry, Some((card.id, card.revision)));
    let mut buffer = std::io::Cursor::new(Vec::new());
    image::RgbImage::new(30, 40).write_to(&mut buffer, image::ImageFormat::Png)?;
    worker.receive(Response::Poster(job, Ok(buffer.into_inner())))?;
    assert!(worker.retries.is_none());
    assert!(
        rx.try_iter()
            .any(|e| matches!(e,Event::Poster(_,path,_) if path.is_file()))
    );
    assert_eq!(worker.data.cards[0], card);
    assert_eq!(worker.data.provider, Provider::Wikimedia);
    worker.request(request(card.revision))?;
    assert!(worker.jobs.is_empty());
    Ok(())
}

#[tokio::test]
async fn poster_batch_excludes_private_or_removed_copies_and_reports_download_failures()
-> Result<()> {
    for private in [true, false] {
        let dir = tempfile::tempdir()?;
        let (mut worker, rx) = setup(dir.path())?;
        let card = saved_kp_movie(&mut worker, dir.path(), private)?;
        worker.request(source(Provider::Wikimedia))?;
        let request = || Request::RetryPosters {
            targets: vec![(card.id, card.revision)],
        };
        worker.request(request())?;
        if private {
            assert!(worker.jobs.is_empty());
            continue;
        }
        let Some(Job::Poster(job)) = worker.jobs.pop_front() else {
            panic!("no poster job")
        };
        worker.receive(Response::Poster(job, Err("offline".to_owned().into())))?;
        assert!(
            rx.try_iter()
                .any(|e| matches!(e,Event::Status(s) if s.contains("offline")))
        );
        worker.request(request())?;
        fs::remove_file(&card.files[0].path)?;
        worker.schedule();
        assert!(worker.jobs.is_empty() && worker.client.is_none() && worker.retries.is_none());
        assert_eq!(
            worker.data.cards[0],
            Card {
                poster_note: "offline".into(),
                ..card.clone()
            }
        );
    }
    Ok(())
}

#[tokio::test]
async fn retry_reports_errors_and_ignores_removed_private_or_stale_movies() -> Result<()> {
    for private in [true, false] {
        let dir = tempfile::tempdir()?;
        let (mut worker, rx) = setup(dir.path())?;
        let card = saved_kp_movie(&mut worker, dir.path(), private)?;
        worker.request(source(Provider::Kinopoisk))?;
        let retry = |revision| Request::RetryPoster {
            card: card.id,
            revision,
        };
        assert!(worker.request(retry(card.revision + 1)).is_err());
        if private {
            assert!(worker.request(retry(card.revision)).is_err());
            assert!(worker.jobs.is_empty());
            continue;
        }
        worker.request(retry(card.revision))?;
        let Some(Job::Poster(poster)) = worker.jobs.pop_front() else {
            panic!("missing poster job");
        };
        worker.receive(Response::Poster(poster, Err("offline".to_owned().into())))?;
        assert!(
            rx.try_iter()
                .any(|e| matches!(e, Event::Status(s) if s == "offline"))
        );
        assert_eq!(
            worker.data.cards[0],
            Card {
                poster_note: "offline".into(),
                ..card.clone()
            }
        );
        worker.request(retry(card.revision))?;
        let Some(Job::Poster(poster)) = worker.jobs.pop_front() else {
            panic!("missing second poster job");
        };
        fs::remove_file(&card.files[0].path)?;
        assert!(
            worker
                .receive(Response::Poster(poster, Ok(vec![0])))
                .is_err()
        );
        assert!(worker.request(retry(card.revision)).is_err());
        assert!(worker.jobs.is_empty());
    }
    Ok(())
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
    input.send(source(Provider::Local))?;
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
    worker.dispatch(Request::Sync {
        failed_posters: vec![],
    });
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
    worker.request(source(Provider::Tmdb))?;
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
        posters: vec![],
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
    worker.request(source(Provider::Kinopoisk))?;
    let card = worker.data.cards[0].clone();
    worker.request(Request::Lookup {
        mixed: false,
        private_consent: true,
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
