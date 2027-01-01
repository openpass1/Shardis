use super::*;
use crate::ui_tests::{capture, click};
use slint::Model;
use std::fs;

fn wait_for_scan(app: &App) {
    assert_eq!(app.get_import_work(), 1);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while app.get_import_work() != 0 {
        i_slint_backend_testing::testing_backend::mock_elapsed_time(120);
        slint::platform::update_timers_and_animations();
        assert!(std::time::Instant::now() < deadline);
        thread::sleep(Duration::from_millis(5));
    }
}

// Use only disposable profiles. Even a valid record must remain unavailable
// until the user chooses the data folder and requests verification.
pub(crate) fn exercise(app: &App, service: Sender) -> Result<()> {
    let home = tempfile::tempdir()?;
    let qb = home.path().join("qBittorrent");
    let ut = home.path().join("uTorrent");
    let bt = home.path().join("BitTorrent");
    fs::create_dir(&ut)?;
    fs::create_dir(&bt)?;
    fs::write(bt.join("resume.dat"), b"de")?;
    let torrent =
        b"d4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:12345678901234567890ee";
    let payload = home.path().join("x");
    let path = payload.to_str().unwrap();
    let mut resume = b"d9:x.torrentd4:info20:".to_vec();
    resume.extend_from_slice(&shardis_engine::metainfo::TorrentFile::parse(torrent)?.hash);
    resume.extend(format!("4:path{}:{path}ee", path.len()).bytes());
    fs::write(ut.join("x.torrent"), torrent)?;
    fs::write(ut.join("resume.dat"), &resume)?;
    bind_profiles(app, service, [qb.clone(), ut.clone(), bt].map(Some));

    app.set_modal(1);
    app.set_magnet("magnet:?tr=private-marker".into());
    click(app, 780., 290.);
    assert_eq!(app.get_modal(), MODAL);
    assert_eq!(app.get_import_client(), 1);
    assert!(!app.get_import_start());
    wait_for_scan(app);
    assert_eq!(app.get_import_rows().row_count(), 1);
    let row = app.get_import_rows().row_data(0).unwrap();
    assert_eq!(row.name.as_str(), "x");
    assert!(!row.available && !row.selected && !row.verified);
    assert!(app.get_import_roots().is_empty());
    app.invoke_import_command("all".into(), 0);
    assert_eq!(app.get_import_count(), 0);
    assert_eq!(app.get_import_ready(), 0);
    capture(app, "import-client-1")?;

    // Clicking an active tab does not repeat the scan. Switching clients
    // invalidates old rows immediately and only publishes the last result.
    click(app, 780., 62.);
    app.invoke_import_command("client".into(), 1);
    assert_eq!(app.get_import_work(), 0);
    fs::create_dir_all(qb.join("BT_backup"))?;
    app.invoke_import_command("client".into(), 2);
    assert_eq!(app.get_import_rows().row_count(), 0);
    wait_for_scan(app);
    assert_eq!(app.get_import_client(), 2);
    capture(app, "import-client-2")?;
    for client in [1, 2, 0] {
        app.invoke_import_command("client".into(), client);
        assert_eq!(app.get_import_client(), client);
        assert_eq!(app.get_import_rows().row_count(), 0);
    }
    wait_for_scan(app);
    assert_eq!(app.get_import_rows().row_count(), 0);
    assert_eq!(
        app.get_import_status().as_str(),
        crate::i18n::text("Раздач в этой папке нет.")
    );
    capture(app, "import-client-0")?;

    // Leave and reenter while the old worker is still awaiting its timer.
    app.invoke_import_command("client".into(), 1);
    click(app, 370., 62.);
    assert_eq!(app.get_modal(), 1);
    assert_eq!(app.get_magnet().as_str(), "magnet:?tr=private-marker");
    click(app, 780., 290.);
    wait_for_scan(app);
    assert_eq!(app.get_import_client(), 0);
    assert_eq!(app.get_import_rows().row_count(), 0);
    app.invoke_cancel();
    assert_eq!(app.get_modal(), 0);
    assert!(app.get_magnet().is_empty());
    assert_eq!(fs::read(ut.join("resume.dat"))?, resume);
    assert!(!payload.exists());
    Ok(())
}
