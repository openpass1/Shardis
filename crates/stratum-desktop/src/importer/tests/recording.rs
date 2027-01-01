use super::*;
use crate::monitor::{End, Recorder};
use serde_json::Value;

#[tokio::test]
async fn classic_recording_distinguishes_rejection_from_saved_and_paused() -> Result<()> {
    // Both subscriptions are process-wide. Other importer tests must not be
    // able to supply a row or change the operation number in this recording.
    const ISOLATED: &str = "SHARDIS_TEST_IMPORT_RECORDING";
    if std::env::var_os(ISOLATED).is_none() {
        let output = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", thread::current().name().unwrap(), "--nocapture"])
            .env(ISOLATED, "1")
            .output()?;
        assert!(output.status.success(), "{output:?}");
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    let mut engine = engine(dir).await?;
    let profile = classic_profile(dir, 1)?;
    let path = dir.join("SECRET-video.mkv");
    let path = path.to_str().unwrap();
    let resume = profile.join("resume.dat");
    let mut bytes = fs::read(&resume)?;
    assert_eq!(bytes.pop(), Some(b'e'));
    bytes.extend(format!("9:z.torrentd4:path{}:{path}ee", path.len()).bytes());
    fs::write(&resume, &bytes)?;

    let folder = dir.join("diagnostics");
    let (mut recorder, file) = Recorder::start(folder.clone(), engine.running_engine()).await?;
    recorder.enable_checks(&folder, false)?;
    recorder.record(&engine, "initial", Duration::ZERO, false, None);
    let mut batch = Batch::default();
    batch.scan(Client::Utorrent, &profile, None, &Progress::default())?;
    assert_eq!(batch.rows[1].display().path.as_str(), path);
    assert!(batch.select("all", 0));
    recorder.record(&engine, "tick", Duration::ZERO, false, None);
    for phase in [Operation::Verify, Operation::Commit] {
        run_step(&mut batch, &profile, &mut engine, phase).await?;
    }
    recorder.record(&engine, "final", Duration::ZERO, false, None);
    assert_eq!(recorder.finish().await?, End::Saved);
    assert_eq!(fs::read(resume)?, bytes);
    let raw = fs::read_to_string(file)?;
    for private in [
        "SECRET",
        "file-0000",
        "z.torrent",
        dir.file_name().unwrap().to_str().unwrap(),
    ] {
        assert!(!raw.contains(private));
    }
    let events = raw
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    let imports = events
        .iter()
        .filter(|row| row["event"] == "import")
        .collect::<Vec<_>>();
    assert!(
        imports
            .iter()
            .all(|row| row["operation"] == 1 && row["client"] == "utorrent")
    );
    let rejected = imports
        .iter()
        .find(|row| row["row"] == 2 && row["phase"] == "scan")
        .unwrap();
    assert_eq!(rejected["code"], "missing_info_hash");
    assert_eq!(rejected["stage"], "profile");
    assert_eq!(rejected["source"], "resume.dat");
    assert!(
        !imports
            .iter()
            .any(|row| row["row"] == 2 && row["stage"] == "save")
    );
    let summary = |phase: &str| {
        &imports
            .iter()
            .find(|r| r["phase"] == phase && r["code"] == "finish")
            .unwrap()["counts"]
    };
    assert_eq!(summary("scan")["found"], 2);
    assert_eq!(summary("scan")["available"], 1);
    assert_eq!(summary("verify")["bytes_read"], 1);
    assert_eq!(summary("commit")["added"], 1);
    assert_eq!(summary("commit")["paused"], 1);
    assert_eq!(summary("commit")["started"], 0);
    assert!(
        imports
            .iter()
            .any(|row| row["row"] == 1 && row["code"] == "paused_at_source")
    );
    let snapshot = events.iter().find(|row| row["event"] == "final").unwrap();
    let saved = imports.iter().find(|row| row["code"] == "added").unwrap();
    assert!(saved["recheck_task"].is_u64());
    assert!(rejected.get("recheck_task").is_none());
    assert_eq!(saved["recheck_task"], snapshot["tasks"][0]["recheck_task"]);
    assert!(!raw.contains(&engine.queue.entries()[0].torrent().key));
    assert_eq!(snapshot["tasks"][0]["original"], true);
    assert_eq!(snapshot["tasks"][0]["last_known_downloaded"], 1);
    engine.shutdown().await
}
