use super::*;
use serde_json::Value;
use shardis::engine::Peer;
use stratum_core::{Input, Queue, Report, Settings, Torrent};

fn read(path: &Path) -> Vec<Value> {
    let log = std::fs::read_to_string(path).unwrap();
    assert!(log.ends_with('\n'));
    assert!(!log.contains("SECRET"));
    log.lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[tokio::test]
async fn monitor_is_opt_in_redacts_queue_and_reports_state_transitions() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let folder = tmp.path().join("diagnostics");
    let mut queue = Queue::open(tmp.path().join("test.sqlite"))?;
    queue.apply(
        0,
        Input::Configure(Settings {
            engine: EngineKind::Shardis,
            default_directory: Some("SECRET-path".into()),
            ..Default::default()
        }),
    )?;
    let mut engine = Engine::open(queue, tmp.path()).await?;
    engine.log.push_back("SECRET-message".into());
    let key = "SECRET-hash";
    engine
        .queue
        .apply(0, Input::Add(Torrent::new(key, "magnet:?tr=SECRET-token")))?;
    let run = engine.queue.entries()[0].run_id().unwrap();
    engine.queue.apply(
        0,
        Input::SetForced {
            key: key.into(),
            enabled: true,
        },
    )?;
    engine
        .queue
        .apply(1, Input::Report(run, Report::Progress { downloaded: 1024 }))?;
    assert!(!folder.exists());

    let (mut recorder, path) = Recorder::start(folder.clone(), engine.running_engine()).await?;
    recorder.record(&engine, "initial", Duration::ZERO, false, None);
    recorder.record(&engine, "tick", Duration::ZERO, false, None);
    engine.queue.apply(
        2,
        Input::Report(run, Report::Failed("SECRET-failure".into())),
    )?;
    let (result, timing) = engine.timed_tick().await;
    result?;
    recorder.record(&engine, "tick", Duration::from_secs(2), false, Some(timing));
    recorder.record(&engine, "resume", Duration::from_millis(42), true, None);
    assert_eq!(recorder.finish().await?, End::Saved);
    let lines = read(&path);
    assert_eq!(lines.len(), 5);
    assert_eq!(lines[0]["engine"], "Shardis");
    assert_eq!(lines[0]["version"], update::VERSION);
    assert_eq!(lines[0]["os"], std::env::consts::OS);
    assert_eq!(lines[0]["arch"], std::env::consts::ARCH);
    assert_eq!(lines[1]["shardis_dht"], true);
    assert_eq!(lines[1]["tasks"][0]["run"], 1);
    assert_eq!(lines[1]["tasks"][0]["inactive_ms"], 0);
    assert!(lines[1].get("magnet").is_none());
    assert_eq!(lines[1]["counts"]["downloading"], 1);
    assert_eq!(lines[1]["tasks"][0]["forced"], true);
    assert_eq!(lines[1]["tasks"][0]["progress_bytes"], 1024);
    assert!(lines[1]["tasks"][0].get("failure_reason").is_none());
    assert_eq!(lines[2]["tasks"][0]["state"], "failed");
    assert_eq!(lines[2]["tasks"][0]["failure_reason"], "unknown");
    assert_eq!(lines[2]["tasks"][0]["previous_state"], "downloading");
    assert!(lines[2]["tasks"][0].get("inactive_ms").is_none());
    assert!(lines[3]["tasks"][0].get("previous_state").is_none());
    assert_eq!(lines[2]["tasks"][0]["forced"], false);
    assert_eq!(lines[2]["tick_us"]["start_transfer"], 0);
    assert_eq!(lines[2]["tick_us"]["finish_files"], 0);
    assert!(lines[2]["tick_us"]["queue_apply"].is_number());
    assert!(lines[3].get("tick_us").is_none());
    assert_eq!(lines[2]["tasks"][0]["id"], lines[1]["tasks"][0]["id"]);
    assert_eq!(lines[3]["operation_ms"], 42);
    assert_eq!(lines[3]["error"], true);
    assert_eq!(lines[4]["event"], "end");
    let (next, new_path) = Recorder::start(folder, EngineKind::Libtorrent).await?;
    assert_ne!(new_path, path);
    assert_eq!(next.finish().await?, End::Saved);
    assert_eq!(lines, read(&path));
    // Keep the receiver idle to deterministically simulate an overloaded writer.
    let (tx, mut rx) = mpsc::channel(2);
    let mut paused = Recorder {
        started: Instant::now(),
        imports: None,
        library: None,
        last: None,
        last_probe: None,
        ids: Ids::default(),
        lookups: 0,
        lookup: None,
        missed: 0,
        tx,
        writer: task::spawn(async { Ok(End::Saved) }),
    };
    for event in ["initial", "settings", "stop", "final"] {
        paused.record(&engine, event, Duration::ZERO, false, None);
    }
    paused.finish().await?;
    assert_eq!(rx.recv().await.unwrap().event, "initial");
    let last = rx.recv().await.unwrap();
    assert_eq!((last.event, last.missed), ("final", 2));
    assert!(rx.recv().await.is_none());
    Ok(())
}

#[tokio::test]
async fn magnet_progress_survives_idle_sampling_and_stale_callbacks_are_isolated() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let queue = Queue::open(tmp.path().join("test.sqlite"))?;
    let engine = Engine::open(queue, tmp.path()).await?;
    let folder = tmp.path().join("diagnostics");
    let (mut recorder, path) = Recorder::start(folder.clone(), engine.running_engine()).await?;
    let progress = recorder.begin_lookup(&engine, false);
    let mut value = DiscoveryProgress {
        trackers_total: 3,
        trackers_done: 2,
        trackers_ok: 1,
        peers_found: 6,
        peers_tried: 4,
        peers_active: 2,
        peers_connected: 1,
        utp_attempts: 2,
        metadata_size: 20000,
        ..Default::default()
    };
    for bytes in [1000, 16384] {
        value.metadata_bytes = bytes;
        progress.send(value)?;
        recorder.last_probe = None;
        recorder.record(&engine, "tick", Duration::ZERO, false, None);
    }
    value.metadata_bytes = value.metadata_size;
    progress.send(value)?;
    recorder.end_lookup(&engine, "magnet_success", false);
    // Holding the callback cannot keep the writer open.
    recorder.finish().await?;
    let rows = read(&path);
    assert_eq!(rows[1]["event"], "magnet_start");
    assert_eq!(rows[2]["magnet"]["metadata_bytes"], 1000);
    assert_eq!(rows[3]["magnet"]["metadata_bytes"], 16384);
    assert_eq!(rows[4]["event"], "magnet_success");
    assert_eq!(rows[4]["magnet"]["metadata_bytes"], 20000);
    assert_eq!(rows[4]["magnet"]["peers_connected"], 1);
    assert_eq!(rows[4]["magnet"]["trackers_ok"], 1);
    let (mut recorder, path) = Recorder::start(folder, engine.running_engine()).await?;
    let first = recorder.begin_lookup(&engine, false);
    recorder.end_lookup(&engine, "magnet_cancelled", false);
    let _next = recorder.begin_lookup(&engine, true);
    assert!(progress.send(value).is_err());
    assert!(first.send(value).is_err());
    recorder.end_lookup(&engine, "magnet_failed", true);
    recorder.finish().await?;
    let rows = read(&path);
    assert_eq!(rows[2]["event"], "magnet_cancelled");
    assert_eq!(rows[2]["magnet"]["id"], 1);
    assert_eq!(rows[4]["magnet"]["id"], 2);
    assert_eq!(rows[4]["magnet"]["dht"], true);
    assert_eq!(rows[4]["magnet"]["metadata_bytes"], 0);
    assert_eq!(rows[4]["error"], true);
    Ok(())
}

#[test]
fn same_state_after_restart_gets_anonymous_attempt_and_fresh_idle_timer() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut queue = Queue::open(tmp.path().join("test.sqlite"))?;
    let mut ids = Ids::default();
    queue.apply(0, Input::Add(Torrent::new("SECRET", "SECRET-source")))?;
    let run = queue.entries()[0].run_id().unwrap();
    let (_, first) = ids.collect(queue.entries(), |_| None, |_| false);
    let last = ids.active.get_mut("SECRET").unwrap();
    last.unchanged -= Duration::from_secs(3);
    let (_, same) = ids.collect(queue.entries(), |_| None, |_| false);
    assert!(same[0].inactive_ms.unwrap() >= 3000);
    queue.apply(1, Input::Report(run, Report::Failed("SECRET".into())))?;
    queue.apply(2, Input::Resume("SECRET".into()))?;
    let (_, second) = ids.collect(queue.entries(), |_| None, |_| false);
    assert_eq!(first[0].id, second[0].id);
    assert_eq!(first[0].state, second[0].state);
    assert_eq!(second[0].run, Some(2));
    assert_eq!(second[0].inactive_ms, Some(0));
    Ok(())
}

#[test]
fn keep_only_metrics_and_do_not_split_large_records_at_the_limit() -> Result<()> {
    let s = Snapshot {
        phase: Phase::Live,
        progress_bytes: 4096,
        finished: true,
        file_progress: vec![111_111_111],
        download_bps: 0,
        upload_bps: 75,
        uploaded_bytes: 8192,
        seeds: 2,
        peers: 3,
        discovered: 4,
        sources: Some(Sources {
            private: true,
            video: true,
            high_priority_files: 2,
            web_seeds: 3,
            web_attempts: 4,
            web_failures: 1,
            web_bytes: 8192,
            tracker: Some(0),
            dht: Some(8),
            pex: 3,
            dht_announce_attempts: 1,
            dht_announce_failed: true,
            upload_grants: 9,
            upload_busy: 2,
            upload_interested: 7,
            upload_requests: 40,
            seed_requests: 26,
            upload_refused: 3,
            upload_cancels: 4,
            upload_slots_used: 1,
            incoming_handshakes: 5,
            seed_ready: true,
            hash_failures: 2,
            incoming: 1,
            seed_uploaded_bytes: 4096,
            seed_dials: 11,
            seed_outgoing: 2,
            listen_port: 49152,
            utp_listening: true,
            port_mapping: Some("mapped"),
            group_slots: 32,
            request_window: 128,
            requests_in_flight: 109,
            peak_requests: 2048,
            request_activity: shardis_engine::network::RequestActivity {
                unchoked_peers: 5,
                requesting_peers: 4,
                recent_senders: 3,
                pieces_in_flight: 8,
                reqq_full_peers: 2,
                disk_jobs: 1,
                buffer_waits: 6,
                buffer_wait_peers: 2,
                full_replies: 38,
                reply_time_ms: 841,
            },
            ..Default::default()
        }),
        peer_rows: Some(vec![Peer {
            address: "SECRET-address".into(),
            client: "SECRET-client".into(),
            downloaded: 0,
            uploaded: 0,
        }]),
        totals: Default::default(),
    };
    let sample = Sample {
        library: vec![],
        missed_library: 0,
        decisions: vec![],
        imports: vec![],
        missed_imports: 0,
        event: "tick",
        elapsed_ms: 5000,
        operation_ms: 50,
        tick_us: None,
        final_passes: 0,
        finish_failures: 0,
        invalidated_sources: 0,
        error: false,
        missed: 1,
        missed_rechecks: 0,
        process: process::read(),
        download_limit_kib_s: None,
        upload_limit_bytes_per_s: Some(125000),
        max_downloads: None,
        shardis_dht: true,
        shardis_port_mapping: true,
        seed_after_completion: true,
        smart_queue: true,
        idle_secs: 120,
        retry_secs: 300,
        magnet: None,
        counts: Counts {
            seeding: 1,
            ..Default::default()
        },
        omitted: 0,
        tasks: vec![Transfer {
            id: 1,
            recheck_task: None,
            state: "seeding",
            failure_reason: None,
            previous_state: None,
            state_ms: 5000,
            inactive_ms: Some(0),
            run: Some(1),
            uploaded_total_bytes: 8192,
            forced: false,
            progress_bytes: 4096,
            last_known_downloaded: None,
            original: false,
            complete: true,
            repair: false,
            stats: Some(Stats::from(&s)),
        }],
    };
    let raw = serde_json::to_string(&sample)?;
    assert!(!raw.contains("SECRET") && !raw.contains("111111111") && !raw.contains("private"));
    let v = serde_json::to_value(&sample)?;
    let health = &v["tasks"][0]["stats"]["shardis"];
    assert_eq!(health["web"]["sources"], 3);
    assert_eq!(health["web"]["attempts"], 4);
    assert_eq!(health["web"]["failures"], 1);
    assert_eq!(health["web"]["block_bytes"], 8192);
    assert_eq!(health["modes"]["video"], true);
    assert_eq!(health["modes"]["high_priority_files"], 2);
    let ordinary = serde_json::to_value(Health::from(Sources::default()))?;
    assert!(ordinary.get("web").is_none());
    assert!(ordinary.get("modes").is_none());
    assert_eq!(health["tracker"], 0);
    assert_eq!(health["dht"], 8);
    assert_eq!(health["pex"], 3);
    assert_eq!(health["dht_announce_attempts"], 1);
    assert_eq!(health["dht_announce_failed"], true);
    assert_eq!(health["dht_failed"], false);
    assert_eq!(health["incoming_handshakes"], 5);
    assert_eq!(health["upload_grants"], 9);
    assert_eq!(health["upload_busy"], 2);
    assert_eq!(health["upload_interested"], 7);
    assert_eq!(health["upload_requests"], 40);
    assert_eq!(health["seed_requests"], 26);
    assert_eq!(health["upload_refused"], 3);
    assert_eq!(health["upload_cancels"], 4);
    assert!(health.get("utp_error").is_none());
    assert_eq!(health["upload_slots_used"], 1);
    assert_eq!(health["seed_ready"], true);
    assert_eq!(health["seed_uploaded_bytes"], 4096);
    assert_eq!(health["seed_dials"], 11);
    assert_eq!(health["seed_outgoing"], 2);
    assert_eq!(health["port_mapping"], "mapped");
    assert_eq!(health["listening"], true);
    assert_eq!(health["utp_listening"], true);
    assert!(health.get("listen_port").is_none());
    assert_eq!(health["hash_failures"], 2);
    assert_eq!(health["request_window"], 128);
    assert_eq!(health["requests_in_flight"], 109);
    assert_eq!(health["peak_requests"], 2048);
    assert_eq!(health["unchoked_peers"], 5);
    assert_eq!(health["requesting_peers"], 4);
    assert_eq!(health["recent_senders"], 3);
    assert_eq!(health["pieces_in_flight"], 8);
    assert_eq!(health["reqq_full_peers"], 2);
    assert_eq!(health["disk_jobs"], 1);
    assert_eq!(health["buffer_waits"], 6);
    assert_eq!(health["buffer_wait_peers"], 2);
    assert_eq!(health["full_replies"], 38);
    assert_eq!(health["reply_time_ms"], 841);
    assert_eq!(v["tasks"][0]["stats"]["upload_bytes_per_s"], 75);
    let tmp = tempfile::tempdir()?;
    let (file, path) = create_log(tmp.path())?;
    let (tx, rx) = mpsc::channel(1);
    tx.try_send(sample).unwrap();
    drop(tx);
    assert_eq!(write_log(file, EngineKind::Rqbit, rx, 300)?, End::Limit);
    assert!(path.metadata()?.len() <= 300);
    let records = read(&path);
    assert_eq!(records.len(), 2);
    assert_eq!(records[1]["event"], "size_limit");
    Ok(())
}

#[test]
fn linked_or_non_directory_log_destinations_are_rejected() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = tmp.path().join("user.data");
    std::fs::write(&file, b"preserve")?;
    assert!(create_log(&file).is_err());
    assert_eq!(std::fs::read(file)?, b"preserve");
    #[cfg(unix)]
    {
        let link = tmp.path().join("redirect");
        std::os::unix::fs::symlink(tmp.path(), &link)?;
        assert!(!ordinary_path(&link, true));
        assert!(create_log(&link).is_err());
    }
    Ok(())
}

#[test]
fn active_transfer_keeps_its_id_when_the_queue_exceeds_the_detail_limit() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut queue = Queue::open(tmp.path().join("test.sqlite"))?;
    queue.apply(
        0,
        Input::Configure(Settings {
            auto_start: false,
            ..Default::default()
        }),
    )?;
    for i in 0..=MAX_TASKS {
        queue.apply(
            0,
            Input::Add(Torrent::new(format!("SECRET-{i}"), "SECRET-source")),
        )?;
    }
    let key = format!("SECRET-{MAX_TASKS}");
    queue.apply(1, Input::Resume(key.clone()))?;
    let mut ids = Ids::default();
    let (counts, first) = ids.collect(queue.entries(), |_| None, |_| false);
    assert_eq!(counts.stopped, MAX_TASKS);
    assert_eq!(first.len(), MAX_TASKS);
    assert_eq!(first[0].state, "downloading");
    queue.apply(2, Input::Stop(key))?;
    let (counts, second) = ids.collect(queue.entries(), |_| None, |_| false);
    assert_eq!(counts.stopping, 1);
    assert_eq!(second[0].id, first[0].id);
    assert_eq!(ids.active.len(), MAX_TASKS);
    Ok(())
}

#[test]
fn idle_sampling_detects_short_uploads_and_excludes_busy_or_omitted_jobs() {
    let mut counts = Counts {
        seeding: 1,
        ..Default::default()
    };
    let mut jobs = [Transfer {
        id: 1,
        recheck_task: None,
        state: "seeding",
        failure_reason: None,
        previous_state: None,
        state_ms: 0,
        inactive_ms: Some(0),
        run: Some(1),
        uploaded_total_bytes: 70,
        forced: false,
        progress_bytes: 150,
        last_known_downloaded: None,
        original: false,
        repair: false,
        complete: true,
        stats: Some(Stats {
            phase: "live",
            finished: true,
            swarm_seeds: None,
            swarm_peers: None,
            download_bytes_per_s: 0,
            upload_bytes_per_s: 0,
            uploaded_bytes: 70,
            seeds: 0,
            peers: 0,
            discovered: 4,
            shardis: None,
        }),
    }];
    let initial = Idle::observe(&counts, &jobs);
    assert!(initial.is_some() && initial == Idle::observe(&counts, &jobs));
    let stats = jobs[0].stats.as_mut().unwrap();
    stats.shardis = Some(Health::from(Sources {
        incoming_handshakes: 1,
        ..Default::default()
    }));
    assert!(initial != Idle::observe(&counts, &jobs));
    let quiet = Idle::observe(&counts, &jobs);
    let status = &mut jobs[0].stats.as_mut().unwrap().shardis;
    status.as_mut().unwrap().upload_requests += 1;
    assert!(quiet != Idle::observe(&counts, &jobs));
    let quiet = Idle::observe(&counts, &jobs);
    let status = &mut jobs[0].stats.as_mut().unwrap().shardis;
    status.as_mut().unwrap().utp_error = Some("denied");
    assert!(quiet != Idle::observe(&counts, &jobs));
    jobs[0].stats.as_mut().unwrap().shardis = None;
    jobs[0].stats.as_mut().unwrap().uploaded_bytes += 1;
    assert!(initial != Idle::observe(&counts, &jobs));
    jobs[0].stats.as_mut().unwrap().upload_bytes_per_s = 1;
    assert!(Idle::observe(&counts, &jobs).is_none());
    jobs[0].stats.as_mut().unwrap().upload_bytes_per_s = 0;
    counts.seeding = 2;
    assert!(Idle::observe(&counts, &jobs).is_none());
    counts.seeding = 1;
    counts.downloading = 1;
    assert!(Idle::observe(&counts, &jobs).is_none());
}

#[tokio::test]
async fn fast_file_results_survive_both_sampling_intervals() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let queue = Queue::open(tmp.path().join("test.sqlite"))?;
    let engine = Engine::open(queue, tmp.path()).await?;
    let folder = tmp.path().join("diagnostics");
    let (mut recorder, path) = Recorder::start(folder, engine.running_engine()).await?;
    recorder.record(&engine, "initial", Duration::ZERO, false, None);
    for (passes, failed, invalid) in [(0, 0, 0), (2, 0, 0), (0, 1, 0), (0, 0, 1), (0, 0, 0)] {
        let mut tick = TickMicros::default();
        tick.final_passes = passes;
        tick.finish_failures = failed;
        tick.invalidated_sources = invalid;
        recorder.record(&engine, "tick", Duration::ZERO, false, Some(tick));
    }
    assert_eq!(recorder.finish().await?, End::Saved);
    let rows = read(&path);
    assert_eq!(rows.len(), 6);
    assert_eq!(rows[2]["final_passes"], 2);
    assert!(rows[2]["tick_us"].get("final_passes").is_none());
    assert_eq!(rows[3]["finish_failures"], 1);
    assert_eq!(rows[4]["invalidated_sources"], 1);
    Ok(())
}

#[tokio::test]
async fn restart_links_decisions_once_without_exporting_identifiers() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let folder = tmp.path().join("diagnostics");
    let queue = Queue::open(tmp.path().join("test.sqlite"))?;
    let mut engine = Engine::open(queue, tmp.path()).await?;
    let kind = engine.running_engine();
    let key = "SECRET-test-queue-key";
    engine
        .queue
        .apply(0, Input::Add(Torrent::new(key, "SECRET-site")))?;
    assert!(Recorder::resume(&folder, kind).await?.is_none());
    let (mut before, first) = Recorder::start(folder.clone(), kind).await?;
    let wizard = ImportLog::new("utorrent");
    media::poster("tmdb", "test_before", "received", Some(200));
    wizard.row(2, "profile", "before_recording", 0);
    before.enable_checks(&folder, true)?;
    before.record(&engine, "initial", Duration::ZERO, false, None);
    media::snapshot("wikimedia", "test_library", || media::Counts {
        cards: 6,
        queue: media::QueueStats {
            torrents: 31,
            stopped_originals: 22,
            ..Default::default()
        },
        ..Default::default()
    });
    media::lookup("wikimedia", "test_lookup", "no_candidates", None);
    media::poster("kinopoisk", "test_preview", "http_error", Some(403));
    wizard.begin("scan", "resume.dat");
    for row in 1..=1000 {
        wizard.row(
            row,
            "metadata",
            if row == 2 {
                "missing_torrent"
            } else {
                "test_skip"
            },
            0,
        );
    }
    wizard.finish(
        "scan",
        ImportCounts {
            found: 1000,
            skipped: 1000,
            ..Default::default()
        },
    );
    // Even an idle queue with no import_original actions drains the rows.
    before.record(&engine, "tick", Duration::ZERO, false, None);
    let private = ImportLog::new("SECRET-client");
    private.begin("scan", "SECRET-path");
    private.row(1, "SECRET-site", "magnet:?xt=SECRET", 0);
    recheck::event(key, "release", "test_stamp", Some(4), 0, None);
    before.record(&engine, "final", Duration::ZERO, false, None);
    media::poster("tmdb", "test_after", "received", Some(200));
    before.finish().await?;
    let a = read(&first);
    let stamp = a.iter().find(|row| row["reason"] == "test_stamp").unwrap();
    let snapshot = a.iter().find(|row| row["event"] == "initial").unwrap();
    let rows = a
        .iter()
        .filter(|r| r["event"] == "library")
        .collect::<Vec<_>>();
    assert!(
        !rows
            .iter()
            .any(|r| r["stage"] == "test_before" || r["stage"] == "test_after")
    );
    let scan = rows.iter().find(|r| r["stage"] == "test_library").unwrap();
    assert_eq!(scan["counts"]["cards"], 6);
    assert_eq!(scan["counts"]["queue"]["stopped_originals"], 22);
    assert!(rows.iter().any(|r| r["stage"] == "test_preview"
        && r["http_status"] == 403
        && r["session"] == stamp["session"]));
    assert!(
        rows.iter()
            .any(|r| r["stage"] == "test_lookup" && r["action"] == "lookup")
    );
    let imports = a
        .iter()
        .filter(|row| row["event"] == "import")
        .collect::<Vec<_>>();
    assert!(!imports.iter().any(|row| row["code"] == "before_recording"));
    let rejected = imports
        .iter()
        .find(|r| r["row"] == 2 && r["stage"] == "metadata" && r["code"] == "missing_torrent")
        .unwrap();
    assert_eq!(rejected["session"], stamp["session"]);
    assert_eq!(rejected["client"], "utorrent");
    assert_eq!(
        imports
            .iter()
            .filter(|row| row["code"] == "test_skip")
            .count(),
        999
    );
    assert!(imports.iter().any(|row| row["counts"]["skipped"] == 1000));
    assert!(
        imports
            .iter()
            .any(|row| row["client"] == "unknown" && row["code"] == "unknown")
    );
    assert!(
        a.iter()
            .any(|row| row["event"] == "tick" && row["missed_imports"] == 0)
    );
    assert_eq!(snapshot["tasks"][0]["recheck_task"], stamp["task"]);
    assert!(stamp["mismatched_pieces"].is_null());
    let (mut after, second) = Recorder::resume(&folder, kind).await?.unwrap();
    assert_ne!(first, second);
    recheck::event(key, "verify", "test_result", Some(4), 123, Some(0));
    after.record(&engine, "initial", Duration::ZERO, false, None);
    after.finish().await?;
    let b = read(&second);
    let ok = b.iter().find(|row| row["reason"] == "test_result").unwrap();
    assert_eq!(ok["bytes_read"], 123);
    assert_eq!(ok["mismatched_pieces"], 0);
    assert_eq!(stamp["session"], ok["session"]);
    assert_eq!(stamp["task"], ok["task"]);
    assert!(ok["task"].is_u64());
    assert!(Recorder::resume(&folder, kind).await?.is_none());
    restart::arm(&folder)?;
    Recorder::disarm(&folder)?;
    Recorder::disarm(&folder)?;
    assert!(Recorder::resume(&folder, kind).await?.is_none());
    Ok(())
}
