use super::*;
use tempfile::tempdir;

#[test]
fn release_names_keep_numeric_titles_and_use_matching_folder_hints() {
    for (path, title, year) in [
        ("1917.2019.1080p.mkv", "1917", Some(2019)),
        ("1917.1080p.mkv", "1917", None),
        (
            "2001.A.Space.Odyssey.1968.avi",
            "2001 A Space Odyssey",
            Some(1968),
        ),
        (
            "Blade.Runner.2049.2017.x265.MKV",
            "Blade Runner 2049",
            Some(2017),
        ),
        (
            "Fight.Club.1999.1080p.BluRay.x265.mkv",
            "Fight Club",
            Some(1999),
        ),
        ("Дюна2021.WEB-DL.mp4", "Дюна", Some(2021)),
        ("Archive/Фильм2019.WEB.DL.mkv", "Фильм", Some(2019)),
        ("Archive/300.2006.mkv", "300", Some(2006)),
        ("Madame.Web.2024.mp4", "Madame Web", Some(2024)),
        ("[Group] Брат_2 (2000).m4v", "Брат 2", Some(2000)),
        ("Boytsovskiy.klub.BDRip.x264.mkv", "Boytsovskiy klub", None),
        ("Фильмы/Dune.mkv", "Dune", None),
        ("Dune.2021/Dune.mkv", "Dune", Some(2021)),
        ("Дюна (2021)/video.avi", "Дюна", Some(2021)),
        ("Archive.2021/Heat.mkv", "Heat", None),
    ] {
        assert!(is_video(Path::new(path)), "{path}");
        assert_eq!(
            names::title_year(Path::new(path)),
            (title.to_owned(), year),
            "{path}"
        );
    }
}

#[test]
fn dates_after_video_quality_tags_are_not_ids_or_audio_bitrates() {
    for (name, title, year) in [
        ("The.Lantern.1080p.2026.x264.mkv", "The Lantern", Some(2026)),
        ("Север.WEB.DL.1080p.(2026).mkv", "Север", Some(2026)),
        ("1917.Blu.Ray.2019.HEVC.mkv", "1917", Some(2019)),
        ("North.2.BDRip.x264.[2026].mkv", "North 2", Some(2026)),
        (
            "North.2001.Future.720p.2026.mkv",
            "North 2001 Future",
            Some(2026),
        ),
        ("North.2011.720p.2026.mkv", "North", Some(2011)),
        ("North.1080p.x2026.mkv", "North", None),
        ("North.1080p.DTS.2000.mkv", "North", None),
        ("North.1080p.2000.kbps.mkv", "North", None),
        ("North.WEB-DL.1920.x.1080.mkv", "North", None),
        ("North.WEB-DL.1920x1080.mkv", "North", None),
        ("North.1080p.TMDB.2026.mkv", "North", None),
        ("North.[tmdb-2026].mkv", "North", None),
        ("North.imdb.2026.mkv", "North", None),
        ("North.tt1232026.mkv", "North", None),
    ] {
        assert_eq!(
            names::title_year(Path::new(name)),
            (title.to_owned(), year),
            "{name}"
        );
    }
}

#[test]
fn comparison_is_conservative_for_short_or_ambiguous_names() {
    assert!(same_title("Всё.о_ней", "ВСЕ О НЕЙ"));
    assert!(same_title("Boytsovskiy klub", "Бойцовский клуб"));
    assert!(same_title("Бойцовский клуб", "boytsovskiy.klub"));
    assert!(!same_title("Он", "On"));
    assert!(!same_title("Дюна", "Дюна 2"));
    assert!(!same_title("...", ""));
}

#[test]
fn skips_extras_series_temporary_files_and_nonvideo_extensions() {
    for name in [
        "main.ts",
        "Track.mp3",
        "Album.flac",
        "setup.exe",
        "Movie.mkv.exe",
        "Movie.mp4.part",
        "Movie.part.mkv",
        "Movie.tmp.avi",
        ".Movie.avi",
        "~Movie.mp4",
        "Film.sample.mkv",
        "Trailer.MP4",
        "Трейлер.1080p.mkv",
        "Samples/Clip.mkv",
        "Season 2/03.avi",
        "Show.S01E02.720p.mp4",
        "Show.E03.mkv",
        "Сериал.03.серия.avi",
        "ShowS01E02.mkv",
        "Show.2x10.avi",
        "Сериал.Сезон.2.Серия.3.mkv",
    ] {
        assert!(!is_video(Path::new(name)), "{name}");
    }
    for name in [
        "Movie.MkV",
        "Солярис.AVI",
        "Concert.m2ts",
        "Dune.Part.2.2024.WEB-DL.mp4",
    ] {
        assert!(is_video(Path::new(name)), "{name}");
    }
}

#[test]
fn walk_observes_recursion_and_never_treats_the_missing_root_as_empty() {
    let temp = tempdir().unwrap();
    let root = temp.path();
    fs::create_dir(root.join("One")).unwrap();
    fs::create_dir(root.join("Trailers")).unwrap();
    for name in [
        "Movie.avi",
        "One/Heat.1995.mkv",
        "Song.ogg",
        "Trailers/Clip.mkv",
    ] {
        fs::write(root.join(name), b"video").unwrap();
    }
    fs::write(root.join("Empty.mov"), []).unwrap();
    let top = walk(root, false);
    assert!(top.inaccessible.is_empty());
    assert_eq!(top.files.len(), 1);
    assert_eq!(top.files[0].path, root.join("Movie.avi"));
    let all = walk(root, true);
    assert_eq!(all.files.len(), 2);
    assert!(
        all.files
            .iter()
            .any(|f| f.title == "Heat" && f.year == Some(1995))
    );
    let offline = root.join("Offline");
    assert_eq!(walk(&offline, true).inaccessible, vec![offline]);
    assert!(walk(&root.join("One/.."), true).files.is_empty());
}

#[test]
fn probe_distinguishes_renames_deletions_and_disconnected_storage() {
    let temp = tempdir().unwrap();
    let root = temp.path().join("Removable");
    fs::create_dir(&root).unwrap();
    let old = root.join("Heat.mkv");
    let new = root.join("Heat.1995.mkv");
    fs::write(&old, b"abc").unwrap();
    let Status::Present(before) = probe(&old) else {
        panic!("expected a local movie")
    };
    assert_eq!(before.size, 3);
    assert_eq!(walk(&root, true).files, vec![before.clone()]);
    fs::rename(&old, &new).unwrap();
    let Status::Present(after) = probe(&new) else {
        panic!("expected the renamed movie")
    };
    assert_eq!(before.identity, after.identity);
    assert_eq!(before.modified, after.modified);
    assert_eq!(probe(&old), Status::Missing);
    fs::remove_file(&new).unwrap();
    assert_eq!(probe(&new), Status::Missing);
    fs::remove_dir(&root).unwrap();
    assert_eq!(probe(&new), Status::Inaccessible);
}

#[test]
fn redirected_subtrees_and_roots_are_never_traversed() {
    let temp = tempdir().unwrap();
    let root = temp.path().join("Library");
    let other = temp.path().join("Other");
    let link = root.join("Link");
    fs::create_dir(&root).unwrap();
    fs::create_dir_all(other.join("Subdir")).unwrap();
    fs::write(other.join("Subdir/Outside.mp4"), b"outside").unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&other, &link).unwrap();
        let file_link = root.join("Clip.mp4");
        std::os::unix::fs::symlink(other.join("Subdir/Outside.mp4"), &file_link).unwrap();
        assert_eq!(probe(&file_link), Status::Inaccessible);
    }
    #[cfg(windows)]
    assert!(
        std::process::Command::new("cmd.exe")
            .current_dir(temp.path())
            .args(["/D", "/C", "mklink", "/J", r"Library\Link", "Other"])
            .status()
            .unwrap()
            .success()
    );

    let scan = walk(&root, true);
    assert!(scan.files.is_empty());
    assert!(scan.inaccessible.contains(&link));
    let dir = link.join("Subdir");
    assert_eq!(probe(&dir.join("Outside.mp4")), Status::Inaccessible);
    assert_eq!(walk(&dir, true).inaccessible, vec![dir]);
}
