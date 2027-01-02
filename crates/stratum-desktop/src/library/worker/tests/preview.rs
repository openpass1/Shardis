//! Optional visual check using an external directory of real poster files.
//! Fixtures stay outside the repository. No API credentials or network needed.
use super::*;
use crate::{
    library::ui::{
        self,
        tests::{example_app, tick},
    },
    ui_tests::capture,
};
use slint::{ComponentHandle, Model};

#[tokio::test]
#[ignore = "set SHARDIS_TEST_POSTERS to a collection of Title.Year.jpg/png/webp, optionally with matching NFO files"]
async fn real_gallery_survives_restart() -> Result<()> {
    let profile = tempfile::tempdir()?;
    let films = tempfile::tempdir()?;
    let gallery = std::env::var_os("SHARDIS_TEST_POSTERS").expect("SHARDIS_TEST_POSTERS");
    let mut images = fs::read_dir(gallery)?
        .map(|entry| entry.map(|file| file.path()))
        .collect::<std::io::Result<Vec<_>>>()?;
    images.sort();
    let mut queue = vec![];
    for path in images {
        if !matches!(
            path.extension().and_then(|ext| ext.to_str()),
            Some("jpg" | "png" | "webp")
        ) {
            continue;
        }
        let stem = path.file_stem().unwrap().to_string_lossy();
        queue.push(download(films.path(), &format!("{stem}.mkv"), false)?);
        fs::copy(&path, films.path().join(path.file_name().unwrap()))?;
        let nfo = path.with_extension("nfo");
        if nfo.is_file() {
            fs::copy(&nfo, films.path().join(nfo.file_name().unwrap()))?;
        }
    }
    assert!(!queue.is_empty());
    let (mut worker, rx) = setup(profile.path())?;
    worker.queue = queue.clone();
    worker.request(Request::Opened)?;
    worker.request(source(Provider::Local))?;
    assert_eq!(worker.data.cards.len(), queue.len());
    assert!(worker.client.is_none() && worker.jobs.is_empty());
    let mut first = vec![];
    for event in rx.try_iter() {
        if let Event::Poster(key, path, _) = event {
            first.push((key, path.metadata()?.modified()?, path));
        }
    }
    assert_eq!(first.len(), queue.len());
    drop(worker);
    let (mut worker, rx) = setup(profile.path())?;
    worker.queue = queue;
    worker.request(Request::Opened)?;
    for (url, modified, path) in first {
        assert_eq!(worker.posters.get(&url).as_ref(), Some(&path));
        assert_eq!(path.metadata()?.modified()?, modified);
    }
    let app = example_app()?;
    app.window().set_size(slint::LogicalSize::new(1104., 834.));
    let _timer = ui::bind(&app, worker.port.input.clone(), rx);
    for _ in 0..=worker.data.cards.len() / 16 {
        tick();
    }
    let tiles = app.get_library_cards();
    assert_eq!(tiles.row_count(), worker.data.cards.len());
    assert!(tiles.iter().all(|tile| tile.poster.size().width > 0));
    capture(&app, "library-real-gallery")?;
    app.window().set_size(slint::LogicalSize::new(1240., 800.));
    let id = worker
        .data
        .cards
        .iter()
        .find(|c| c.movie.as_ref().is_some_and(Movie::has_description))
        .unwrap_or(&worker.data.cards[0])
        .id;
    app.invoke_library_action("select".into(), id.to_string().into(), "".into(), "".into());
    app.set_library_details(true);
    tick();
    assert!(app.get_library_current().poster.size().width > 0);
    capture(&app, "library-real-details")?;
    let mut prefs = app.get_prefs();
    prefs.library_full = true;
    app.set_prefs(prefs);
    tick();
    capture(&app, "library-real-full")?;
    app.hide()?;
    Ok(())
}
