use super::*;
use crate::{
    files::{
        before_shardis_start,
        tests::{preview, reserve_native},
    },
    handles::HandleControl,
};
use shardis_libtorrent::Storage;
use std::{fs, path::Path};

fn seal(storage: &Native) -> Option<FileProof> {
    let proof = storage.seal();
    if std::env::var_os("SHARDIS_TEST_JOURNAL").is_some() {
        assert!(proof.is_some(), "expected an NTFS checkpoint");
    }
    assert!(storage.seal().is_none());
    assert!(storage.read(0, 0, &mut [0]).is_err());
    storage.close();
    // On Windows a volume may lack a readable journal. Never accept a
    // simulated marker in a Unix comparison build, even in the test binary.
    #[cfg(unix)]
    assert_eq!(proof.is_some(), !cfg!(feature = "engine-lab"));
    proof
}

#[test]
fn partial_files_and_shared_scratch_survive_reopen_and_completion() -> Result<()> {
    let home = tempfile::tempdir()?;
    let preview = preview();
    let t = reserve_native(home.path(), &preview, vec![0])?;
    let start = || before_shardis_start(&t, &preview.meta);
    let first = start()?;
    first.write(0, 0, b"a")?;
    first.write(1, 0, b"xyz")?;
    let Some(proof) = seal(&first) else {
        return Ok(());
    };
    let proof: FileProof = serde_json::from_slice(&serde_json::to_vec(&proof)?)?;
    assert!(proof.covers(0, 1));
    assert!(!proof.covers(0, 2));
    assert!(proof.covers(1, 3));
    assert!(!proof.covers(1, 4));
    assert!(!proof.covers(2, 0));
    let second = start()?;
    assert!(second.restore(&proof));
    assert!(!second.restore(&proof));
    second.write(0, 1, b"b")?;
    second.finish_verified(false, &[2, 0])?;
    second.write(1, 3, b"!")?;
    let next = seal(&second).expect("same volume lost its marker");
    assert!(next.covers(0, 2));
    assert!(next.covers(1, 4));
    let third = start()?;
    assert!(!third.restore(&proof));
    assert!(third.restore(&next));
    let mut buffer = [0; 4];
    third.read(1, 0, &mut buffer)?;
    assert_eq!(&buffer, b"xyz!");
    third.close();
    assert_eq!(fs::read(home.path().join("first.dat"))?, b"ab");
    Ok(())
}

#[test]
fn restore_requires_exact_authorization_and_releases_staged_handles_on_failure() -> Result<()> {
    let home = tempfile::tempdir()?;
    let preview = preview();
    let t = reserve_native(home.path(), &preview, vec![0])?;
    let start = || before_shardis_start(&t, &preview.meta);
    let source = start()?;
    source.write(0, 0, b"a")?;
    let Some(proof) = seal(&source) else {
        return Ok(());
    };
    assert!(!proof.covers(1, 0));
    let target = start()?;
    for edit in [
        |p: &mut FileProof| p.hash.clear(),
        |p: &mut FileProof| p.entries.truncate(1),
        |p: &mut FileProof| p.entries[1].id = 0,
        |p: &mut FileProof| p.entries[1].selected = true,
        |p: &mut FileProof| p.entries[1].size += 1,
        |p: &mut FileProof| p.entries[1].path = PathBuf::from("other"),
        |p: &mut FileProof| p.entries[0].backing.as_mut().unwrap().1.journal ^= 1,
    ] {
        let mut bad = proof.clone();
        edit(&mut bad);
        assert!(!target.restore(&bad));
    }
    // The failed match of slot 1 must not leave the reader of slot 0 open.
    let first = home.path().join("first.dat");
    drop(fs::OpenOptions::new().write(true).open(&first)?);
    assert!(target.restore(&proof));
    target.write(1, 0, b"x")?;
    target.close();
    assert!(!start()?.restore(&proof), "unallocated scratch appeared");
    fs::rename(&first, home.path().join("old"))?;
    fs::write(&first, b"a")?;
    assert!(
        start().is_err(),
        "lost ownership must not create a new writer"
    );
    Ok(())
}

#[test]
fn restore_reopens_scratch_after_preflight_and_rejects_replacement() -> Result<()> {
    let home = tempfile::tempdir()?;
    let preview = preview();
    let t = reserve_native(home.path(), &preview, vec![0])?;
    let source = before_shardis_start(&t, &preview.meta)?;
    source.write(0, 0, b"a")?;
    source.write(1, 0, b"xyz")?;
    let Some(proof) = seal(&source) else {
        return Ok(());
    };
    let target = before_shardis_start(&t, &preview.meta)?;
    let scratch = Path::new(&t.source).with_extension("parts").join("1");
    fs::rename(&scratch, home.path().join("old"))?;
    fs::write(&scratch, b"xyz")?;
    assert!(!target.restore(&proof));
    assert!(target.write(1, 0, b"!").is_err());
    assert_eq!(fs::read(scratch)?, b"xyz");
    Ok(())
}

fn edit_preserving_time(path: &Path) -> Result<()> {
    let modified = path.metadata()?.modified()?;
    // Ensure the test marker changes even on a coarse Unix test volume.
    #[cfg(unix)]
    std::thread::sleep(std::time::Duration::from_millis(10));
    fs::write(path, b"no")?;
    fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .set_modified(modified)?;
    Ok(())
}

#[test]
fn an_earlier_release_cannot_bless_an_edit_at_stop() -> Result<()> {
    let home = tempfile::tempdir()?;
    let preview = preview();
    let t = reserve_native(home.path(), &preview, vec![0])?;
    let source = before_shardis_start(&t, &preview.meta)?;
    source.write(0, 0, b"ok")?;
    source.finish_verified(false, &[2, 0])?;
    edit_preserving_time(&home.path().join("first.dat"))?;
    assert!(source.seal().is_none());
    Ok(())
}

#[test]
fn released_scratch_edit_invalidates_data_but_journal_loss_only_forces_a_scan() -> Result<()> {
    for edited in [false, true] {
        let home = tempfile::tempdir()?;
        let preview = preview();
        let t = reserve_native(home.path(), &preview, vec![0])?;
        let source = before_shardis_start(&t, &preview.meta)?;
        source.write(0, 0, b"ok")?;
        source.write(1, 0, b"xy")?;
        source.finish_verified(true, &[2, 0])?;
        let mut tracked = false;
        source.with_files(|files| {
            let slot = files.slots.get_mut(&1).unwrap();
            if let Tracking::Known(marker) = &mut slot.tracking {
                tracked = true;
                if !edited {
                    marker.journal ^= 1;
                }
            }
            Ok(())
        })?;
        if edited {
            edit_preserving_time(&Path::new(&t.source).with_extension("parts").join("1"))?;
        }
        assert_eq!(source.validate_released().is_err(), tracked && edited);
        assert!(source.seal().is_none());
    }
    Ok(())
}

#[test]
fn restored_reader_does_not_authorize_an_edit_on_upgrade_to_writer() -> Result<()> {
    let home = tempfile::tempdir()?;
    let preview = preview();
    let t = reserve_native(home.path(), &preview, vec![0])?;
    let source = before_shardis_start(&t, &preview.meta)?;
    source.write(0, 0, b"ok")?;
    let Some(proof) = seal(&source) else {
        return Ok(());
    };
    let target = before_shardis_start(&t, &preview.meta)?;
    assert!(target.restore(&proof));
    // Model the gap between dropping the read handle and opening the writer.
    target.with_files(|files| {
        files.slots.get_mut(&0).unwrap().access = Access::Idle;
        Ok(())
    })?;
    let path = home.path().join("first.dat");
    edit_preserving_time(&path)?;
    assert!(target.write(0, 0, b"!").is_err());
    assert!(target.seal().is_none());
    assert_eq!(fs::read(&path)?, b"no");
    Ok(())
}
#[test]
fn expired_revision_revokes_only_its_file_and_never_grants_write_consent() -> Result<()> {
    let home = tempfile::tempdir()?;
    let preview = preview();
    let t = reserve_native(home.path(), &preview, vec![0, 1])?;
    let start = || before_shardis_start(&t, &preview.meta);
    let source = start()?;
    source.write(0, 0, b"ok")?;
    source.write(1, 0, b"data")?;
    let Some(mut proof) = seal(&source) else {
        return Ok(());
    };
    proof.entries[0].backing.as_mut().unwrap().1.journal ^= 1;
    let target = start()?;
    let confirmed = target.confirm(&proof, true)?;
    assert_eq!(confirmed.into_iter().collect::<Vec<_>>(), [1]);
    target.close();
    proof.entries[0].backing.as_mut().unwrap().1.journal ^= 1;
    let first = home.path().join("first.dat");
    edit_preserving_time(&first)?;
    let target = start()?;
    assert_eq!(
        target
            .confirm(&proof, true)?
            .into_iter()
            .collect::<Vec<_>>(),
        [1]
    );
    target.close();
    fs::rename(&first, home.path().join("moved"))?;
    fs::write(&first, b"ok")?;
    assert!(start().is_err());
    Ok(())
}
