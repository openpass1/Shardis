use super::*;
use crate::monitor::{End, Recorder};
use serde_json::Value;
use shardis::engine::Engine;
use stratum_core::Queue;

#[tokio::test]
async fn recording_traces_real_catalog_and_simulated_http_without_identifiers() -> Result<()> {
    // The recorder also subscribes to import and recheck events for the
    // entire process. Isolate this test from concurrent monitoring tests.
    const ISOLATED: &str = "SHARDIS_TEST_LIBRARY_MONITOR";
    if std::env::var_os(ISOLATED).is_none() {
        let output = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                std::thread::current().name().unwrap(),
                "--nocapture",
            ])
            .env(ISOLATED, "1")
            .output()?;
        assert!(output.status.success(), "{output:?}");
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return Ok(());
    }

    let profile = tempfile::tempdir()?;
    let root = profile.path();
    let folder = root.join("SECRET-directory");
    fs::create_dir(&folder)?;
    let mut engine = Engine::open(Queue::open(root.join("queue.db"))?, root).await?;
    let (mut worker, _) = setup(root)?;
    let file = download(&folder, "SECRET-title.1999.mkv", false)?;
    fs::File::options()
        .write(true)
        .open(&file.path)?
        .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1_600_000_000))?;
    worker.request(Request::AddFolder(folder, false))?;
    let card = worker.data.cards[0].clone();
    worker.request(Request::Apply {
        card: card.id,
        revision: card.revision,
        movie: Box::new(Movie {
            provider: Provider::Kinopoisk,
            id: "301".into(),
            title_ru: "SECRET-title".into(),
            overview_ru: "SECRET-plot".into(),
            ..Default::default()
        }),
    })?;
    worker.request(source(Provider::Wikimedia))?;
    let log_dir = root.join("monitor");
    let (mut recorder, path) = Recorder::start(log_dir.clone(), engine.running_engine()).await?;
    recorder.enable_checks(&log_dir, false)?;
    recorder.record(&engine, "initial", Duration::ZERO, false, None);
    worker.dispatch(Request::Report);
    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    let mut jpeg = std::io::Cursor::new(Vec::new());
    image::RgbImage::new(30, 40).write_to(&mut jpeg, image::ImageFormat::Jpeg)?;
    for data in [None, Some(jpeg.get_ref().as_slice())] {
        let card = &worker.data.cards[0];
        worker.request(Request::RetryPosters {
            targets: vec![(card.id, card.revision)],
        })?;
        let Some(Job::Poster(job)) = worker.jobs.pop_front() else {
            panic!("no poster job")
        };
        let result = provider::simulated_kinopoisk(&job.url, data).await;
        worker.receive(Response::Poster(job, result))?;
    }
    recorder.record(&engine, "final", Duration::ZERO, false, None);
    assert_eq!(recorder.finish().await?, End::Saved);
    let json = fs::read_to_string(path)?;
    for secret in [
        "SECRET",
        "https:",
        "kp_small",
        "kinopoiskapiunofficial",
        ".mkv",
        root.to_str().unwrap(),
    ] {
        assert!(!json.contains(secret));
    }
    let rows = json
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<serde_json::Result<Vec<_>>>()?;
    let library = rows
        .iter()
        .filter(|row| row["event"] == "library")
        .collect::<Vec<_>>();
    assert!(
        library
            .iter()
            .any(|r| r["stage"] == "recording" && r["counts"]["retryable_covers"] == 1)
    );
    assert!(library.iter().any(|r| r["stage"] == "kp_preview"
        && r["http_status"] == 403
        && r["code"] == "http_error"));
    assert!(
        library
            .iter()
            .any(|r| r["stage"] == "kp_preview" && r["http_status"] == 200)
    );
    assert!(
        library
            .iter()
            .any(|r| r["stage"] == "cache" && r["code"] == "saved")
    );
    assert!(
        library
            .iter()
            .any(|r| r["stage"] == "posters" && r["counts"]["cached_covers"] == 1)
    );
    assert!(!library.iter().any(|r| r["stage"] == "source"));
    assert!(
        rows.iter()
            .any(|r| r["event"] == "final" && r["missed_library"] == 0)
    );
    if let Some(dir) = std::env::var_os("STRATUM_SCREENSHOTS") {
        fs::create_dir_all(&dir)?;
        fs::write(
            PathBuf::from(dir).join("library-monitor-example.jsonl"),
            json,
        )?;
    }
    engine.shutdown().await
}

#[tokio::test]
async fn rate_limit_stops_other_poster_requests_in_the_batch() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    let card = saved_kp_movie(&mut worker, dir.path(), false)?;
    worker.request(source(Provider::Wikimedia))?;
    worker.request(Request::RetryPosters {
        targets: vec![(card.id, card.revision)],
    })?;
    let Some(Job::Poster(job)) = worker.jobs.pop_front() else {
        panic!("no poster job")
    };
    worker.jobs.push_back(Job::Poster(Poster {
        provider: Provider::Kinopoisk,
        url: "https://kinopoiskapiunofficial.tech/images/posters/kp_small/302.jpg".into(),
        replacement: None,
        trace: None,
        retry: None,
    }));
    worker.receive(Response::Poster(
        job,
        Err(provider::PosterError {
            message: "retry later".into(),
            pause: Some(Duration::from_secs(60)),
            host_pause: None,
        }),
    ))?;
    assert!(worker.jobs.is_empty() && worker.retries.is_none());
    worker.request(source(Provider::Kinopoisk))?;
    assert!(worker.posters_paused(Provider::Kinopoisk));
    assert!(!worker.posters_paused(Provider::Wikimedia));
    worker.request(Request::RetryPosters {
        targets: vec![(card.id, card.revision)],
    })?;
    assert!(worker.jobs.is_empty());
    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    assert!(!worker.prepare_auto());
    worker
        .poster_pauses
        .get_mut(&Provider::Kinopoisk)
        .unwrap()
        .0 -= Duration::from_secs(61);
    // An explicit rescan can retry the failed image as soon as the
    // requested delay expires. A background refresh still backs off.
    worker.sync()?;
    assert!(!worker.prepare_auto());
    worker.request(Request::Sync {
        failed_posters: vec![],
    })?;
    assert!(worker.prepare_auto());
    assert!(matches!(worker.jobs.pop_front(), Some(Job::Poster(_))));
    Ok(())
}
