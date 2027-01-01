//! Queue-backed size and progress tests. File IDs skip alignment padding.
use super::*;
use shardis::metainfo::{File, Meta};
use stratum_core::{Input, OriginalSource, Queue, Report, Torrent};

const GIB: u64 = 1 << 30;

fn queue(path: &Path) -> Result<Queue> {
    let mut queue = Queue::open(path)?;
    queue.apply(
        0,
        Input::Configure(Settings {
            engine: EngineKind::Shardis,
            auto_start: false,
            seed_after_completion: true,
            ..Default::default()
        }),
    )?;
    Ok(queue)
}

fn metadata(engine: &mut Engine, key: &str, count: u32) {
    engine.meta.insert(
        key.into(),
        Meta {
            key: key.into(),
            name: key.into(),
            files: (0..count)
                .map(|index| File {
                    id: index * 2,
                    size: GIB,
                    name: format!("file-{index}"),
                })
                .collect(),
            v1_layout: None,
            private: false,
            trackers: vec![],
            multi: true,
        }
        .into(),
    );
}

fn checked(key: &str, downloaded: u64, problem: Option<&str>) -> Input {
    Input::Checked {
        key: key.into(),
        downloaded,
        problem: problem.map(str::to_owned),
        seed: false,
    }
}

fn assert_selection(
    view: &mut View,
    engine: &Engine,
    selected: u64,
    downloaded: u64,
    percent: u32,
) {
    let snapshot = view.snapshot(engine, false);
    for row in [&snapshot.current, &snapshot.rows[0]] {
        assert_eq!(row.size, bytes(3 * GIB).as_str());
        assert_eq!(row.selected_size, bytes(selected).as_str());
        assert_eq!(row.downloaded, bytes(downloaded).as_str());
        assert_eq!(row.percent, format!("{percent}%").as_str());
        assert_eq!(row.progress, percent as f32 / 100.);
    }
}

#[tokio::test]
async fn expanded_selection_keeps_only_the_confirmed_subset_until_rechecked() -> Result<()> {
    // Rust-side localization is process-wide. Exercise the English view in
    // isolation so concurrent tests keep the application's default Russian.
    const ENGLISH: &str = "SHARDIS_TEST_ENGLISH_SIZES";
    if std::env::var_os(ENGLISH).is_some() {
        crate::i18n::init(Language::English);
        assert_eq!(bytes(GIB), "1 GiB");
        assert_eq!(bytes(3 * GIB), "3 GiB");
    } else {
        let status = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "view::sizes::expanded_selection_keeps_only_the_confirmed_subset_until_rechecked",
            ])
            .env(ENGLISH, "1")
            .status()?;
        assert!(status.success());
        assert_eq!(bytes(GIB), "1 ГБ");
        assert_eq!(bytes(3 * GIB), "3 ГБ");
    }

    let profile = tempfile::tempdir()?;
    let db = profile.path().join("queue.sqlite");
    let mut queue = queue(&db)?;
    let mut torrent = Torrent::new("one", "one.torrent");
    torrent.files = vec![2];
    queue.apply(0, Input::Add(torrent))?;
    // A legacy counter includes bytes outside the selected file.
    queue.apply(0, checked("one", GIB + 16_384, None))?;
    let mut engine = Engine::open(queue, profile.path()).await?;
    metadata(&mut engine, "one", 3);
    let mut view = View::default();
    assert_selection(&mut view, &engine, GIB, GIB, 100);
    view.tab = 1;
    let files = view.snapshot(&engine, false).lines;
    assert!(files[1].complete);
    assert!(!files[0].selected && !files[2].selected);

    engine.queue.apply(
        1,
        Input::ChangeFiles {
            key: "one".into(),
            files: vec![4, 2],
            released: None,
            retained_bytes: GIB,
            resume: true,
        },
    )?;
    let entry = &engine.queue.entries()[0];
    assert!(!entry.complete());
    assert_eq!(entry.status(), Status::Downloading);
    let run = entry.run_id().unwrap();
    view.tab = 0;
    assert_selection(&mut view, &engine, 2 * GIB, GIB, 50);
    engine.queue.apply(2, Input::Stop("one".into()))?;
    engine.queue.apply(2, Input::Report(run, Report::Stopped))?;
    drop(engine);

    let mut engine = Engine::open(Queue::open(&db)?, profile.path()).await?;
    metadata(&mut engine, "one", 3);
    assert_selection(&mut view, &engine, 2 * GIB, GIB, 50);
    engine
        .queue
        .apply(3, checked("one", GIB / 2, Some("mismatch")))?;
    assert_selection(&mut view, &engine, 2 * GIB, GIB / 2, 25);
    engine.queue.apply(4, checked("one", 2 * GIB, None))?;
    assert_selection(&mut view, &engine, 2 * GIB, 2 * GIB, 100);
    engine.queue.apply(5, checked("one", 0, Some("missing")))?;
    assert_eq!(
        engine.queue.entries()[0].last_known_downloaded(),
        Some(2 * GIB)
    );
    assert_selection(&mut view, &engine, 2 * GIB, 0, 0);
    Ok(())
}

#[tokio::test]
async fn size_downloaded_and_progress_sort_independently_with_unknowns_last() -> Result<()> {
    let profile = tempfile::tempdir()?;
    let mut queue = queue(Path::new(":memory:"))?;
    let mut one = Torrent::new("one", "one.torrent");
    one.files = vec![2];
    queue.apply(0, Input::Add(one))?;
    queue.apply(0, checked("one", 0, None))?;
    queue.apply(0, Input::Add(Torrent::new("two", "two.torrent")))?;
    queue.apply(0, checked("two", 3 * GIB / 2, Some("incomplete")))?;
    queue.apply(0, Input::Add(Torrent::new("unknown", "unknown.torrent")))?;
    let mut engine = Engine::open(queue, profile.path()).await?;
    metadata(&mut engine, "one", 3);
    metadata(&mut engine, "two", 2);
    let mut view = View::default();
    let mut sort = |column| {
        view.sort(column);
        let rows = view.snapshot(&engine, false).rows;
        assert_eq!(rows[2].size, "—");
        rows.into_iter().map(|row| row.number).collect::<Vec<_>>()
    };
    assert_eq!(sort(2), [2, 1, 3]);
    assert_eq!(sort(2), [1, 2, 3]);
    assert_eq!(sort(10), [1, 2, 3]);
    assert_eq!(sort(10), [2, 1, 3]);
    assert_eq!(sort(3), [2, 1, 3]);
    assert_eq!(sort(3), [1, 2, 3]);
    Ok(())
}

#[tokio::test]
async fn paused_import_shows_its_verified_size_until_the_next_check() -> Result<()> {
    let profile = tempfile::tempdir()?;
    let mut queue = queue(Path::new(":memory:"))?;
    let key = "a".repeat(64);
    let digest = "f".repeat(64);
    let mut torrent = Torrent::new(&key, format!("{key}.{digest}.original.torrent"));
    torrent.directory = Some("originals".into());
    torrent.original = Some(OriginalSource {
        files: (0..3).map(|i| format!("file-{i}")).collect(),
        digest,
        manifest_digest: "b".repeat(64),
    });
    queue.apply(0, Input::ImportPaused(torrent, 3 * GIB))?;
    let mut engine = Engine::open(queue, profile.path()).await?;
    metadata(&mut engine, &key, 3);
    let mut view = View::default();
    assert!(!engine.queue.entries()[0].complete());
    assert_eq!(engine.queue.entries()[0].downloaded(), 0);
    assert_selection(&mut view, &engine, 3 * GIB, 3 * GIB, 100);
    engine.queue.apply(1, Input::Resume(key))?;
    assert_selection(&mut view, &engine, 3 * GIB, 0, 0);
    Ok(())
}
