use super::*;
use crate::{
    files::{Plan, check_resume, plan_removal, reserve_repair, tests::preview},
    metainfo::V1Layout,
};
use std::sync::Arc;

impl Volume {
    pub(crate) fn simulate_changed_medium(&mut self) {
        self.serial ^= 1;
    }
}

#[test]
fn rollback_requires_the_original_volume_even_if_the_file_stamp_matches() -> Result<()> {
    let home = data_dir()?;
    let root = home.path();
    let path = root.join("unchanged");
    let mut guard = crate::files::Reservations::default();
    guard.create(root, &path, &Volume::read(root)?)?;
    guard.created[0].2.guid = Some("unrelated-guid".into());
    drop(guard);
    assert!(path.exists());
    Ok(())
}

#[test]
fn disconnected_mount_and_wrong_guid_do_not_authorize_repair() -> Result<()> {
    let home = data_dir()?;
    let profile = tempfile::tempdir()?;
    let cache = profile.path().join("metadata");
    let p = preview();
    let plan = Plan::new(&p, &cache, home.path(), vec![0, 1], true, &HashSet::new())?;
    plan.reserve(&p, &cache)?.committed = true;
    let t = &plan.torrent;
    let mut map = Ownership::load(t)?;
    let root = output(t)?;
    let away = home.path().join("detached");
    fs::rename(root, &away)?;

    // The device has disappeared, leaving a different volume under the
    // old path. Even explicit restoration must not create an empty tree.
    let guid = map.volume_guid.replace("unrelated-volume".into());
    map.save(t)?;
    let error = bound(t).unwrap_err();
    assert_eq!(
        error.downcast_ref::<Disconnected>(),
        Some(&Disconnected::Changed)
    );
    assert!(check_resume(t, &p.meta).is_err());
    assert!(reserve_repair(t, &p.meta, None).is_err());
    assert!(plan_removal(t, &p.meta, &HashSet::new(), false).is_err());
    assert!(!root.exists());

    // Pre-1.0.2 records did not yet have a GUID. Their persisted serial
    // is still mandatory and cannot be replaced by an arbitrary disk.
    map.volume_guid = None;
    let first = *map.files.keys().next().unwrap();
    map.files.get_mut(&first).unwrap().identity[0] ^= 1;
    map.save(t)?;
    assert!(reserve_repair(t, &p.meta, None).is_err());
    assert!(!root.exists());

    map.files.get_mut(&first).unwrap().identity[0] ^= 1;
    map.volume_guid = guid;
    map.save(t)?;
    fs::rename(&away, root)?;
    check_resume(t, &p.meta)?;
    Ok(())
}

#[test]
fn reconnect_checks_every_file_before_changing_folder() -> Result<()> {
    let home = data_dir()?;
    let profile = tempfile::tempdir()?;
    let cache = profile.path().join("metadata");
    let p = preview();
    let plan = Plan::new(&p, &cache, home.path(), vec![0, 1], true, &HashSet::new())?;
    plan.reserve(&p, &cache)?.committed = true;
    let mut t = plan.torrent;
    let original = output(&t)?.to_owned();
    let new = home.path().join("returned");
    fs::rename(&original, &new)?;
    t.directory = Some(new.to_string_lossy().into_owned());

    let old = new.join("nested/last.dat");
    let moved = new.join("nested/copy.dat");
    fs::rename(&old, &moved)?;
    assert!(reconnect(&t, &p.meta, &cache, &HashSet::new()).is_err());
    assert!(!old.exists());
    fs::write(&old, b"foreign")?;
    assert!(reconnect(&t, &p.meta, &cache, &HashSet::new()).is_err());
    assert_eq!(fs::read(&old)?, b"foreign");
    fs::remove_file(&old)?;
    fs::rename(&moved, &old)?;
    reconnect(&t, &p.meta, &cache, &HashSet::new())?;
    check_resume(&t, &p.meta)?;
    assert!(!original.exists());
    assert!(!Ownership::load(&t)?.owns_root);
    Ok(())
}

#[test]
fn data_and_packed_boundary_are_charged_to_their_own_volume() -> Result<()> {
    let home = data_dir()?;
    let profile = tempfile::tempdir()?;
    let cache = profile.path().join("metadata");
    let mut p = preview();
    let meta = Arc::get_mut(&mut p.meta).unwrap();
    let bytes = 128 * 1024;
    meta.files[0].size = bytes;
    meta.files[1].size = 64 * 1024 * 1024;
    meta.v1_layout = Some(V1Layout {
        piece_length: 2 * bytes,
        offsets: vec![0, bytes],
    });
    let plan = Plan::new(&p, &cache, home.path(), vec![0], false, &HashSet::new())?;
    plan.reserve(&p, &cache)?.committed = true;
    let t = &plan.torrent;
    let usage = estimate(t, &p.meta)?;
    assert!(usage.data >= bytes && usage.profile >= bytes);
    assert!(usage.profile < p.meta.files[1].size);
    if std::env::var_os("SHARDIS_TEST_EXFAT").is_some() {
        assert!(!usage.same_volume);
        let mut candidate = t.clone();
        candidate.directory = Some(profile.path().join("wrong").to_string_lossy().into_owned());
        assert!(reserve_repair(&candidate, &p.meta, None).is_err());
        assert!(!output(&candidate)?.exists());
    }
    fs::write(home.path().join("first.dat"), vec![1; bytes as usize])?;
    let usage = estimate(t, &p.meta)?;
    assert_eq!(usage.data, 0);
    assert!(usage.profile >= bytes);
    let parts = Path::new(&t.source).with_extension("parts");
    fs::create_dir_all(&parts)?;
    fs::write(parts.join("1"), vec![2; bytes as usize])?;
    assert_eq!(estimate(t, &p.meta)?.profile, 0);
    Ok(())
}
