//! Drive a cold fill and a warm restart with real files, SQLite and PNGs.
//! No HTTP, real credentials or writes outside a disposable profile.
use super::*;
use crate::library::{Rating, RatingSource};

fn reply(q: &Query) -> Movie {
    let first = q.provider == Provider::Kinopoisk;
    assert_eq!(q.by_id, !first);
    let id = (100_000 + q.id).to_string();
    let mut movie = Movie {
        provider: q.provider,
        id: id.clone(),
        imdb: format!("tt{:07}", q.id),
        title_en: q.title.clone(),
        year: q.year,
        ..Movie::default()
    };
    if first {
        movie.overview_ru = "Описание".into();
        movie.poster_url =
            format!("https://kinopoiskapiunofficial.tech/images/posters/kp/{id}.jpg");
        movie.ratings = [RatingSource::Kinopoisk, RatingSource::Imdb]
            .into_iter()
            .map(|r| Rating::new(r, 7.5, Some(250)).unwrap())
            .collect();
    } else {
        assert_eq!(q.provider, Provider::Tmdb);
        assert!(q.title.is_empty());
        movie.overview_en = "Overview".into();
        movie
            .ratings
            .push(Rating::new(RatingSource::Tmdb, 7.8, Some(50)).unwrap());
    }
    movie
}

async fn catalog(count: usize) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let (mut worker, rx) = setup(root)?;
    for i in 0..count {
        worker
            .queue
            .push(download(root, &format!("Orbit.M{i:05}.2025.mkv"), false)?);
    }
    let start = std::time::Instant::now();
    worker.request(Request::Opened)?;
    worker.request(source(Provider::Mixed))?;
    for source in [Provider::Tmdb, Provider::Kinopoisk] {
        worker.request(Request::SaveKey(source, "offline".into()))?;
    }
    assert_eq!(worker.data.cards.len(), count);
    assert!(worker.prepare_auto());
    let scan = start.elapsed();
    rx.try_iter().for_each(drop);
    let png = basic::png()?;
    let mut updates = 0;
    let mut queries = 0;
    let mut posters = 0;
    while let Some(job) = worker.jobs.pop_front() {
        match job {
            Job::Search(q) => {
                assert!(worker.current_query(&q));
                assert_eq!(q.year, Some(2025));
                let movie = reply(&q);
                worker.receive(Response::Search(q, Ok(vec![movie])))?;
                queries += 1;
            }
            Job::Poster(p) => {
                worker.receive(Response::Poster(p, Ok(png.clone())))?;
                posters += 1;
            }
            Job::Check(..) => panic!("a fill must not check keys"),
        }
        assert!(queries <= count * 2 && posters <= count);
        for event in rx.try_iter() {
            match event {
                Event::Cards(rows) => updates += rows.len(),
                Event::Snapshot(_) => panic!("a single lookup republished the whole catalog"),
                _ => {}
            }
        }
    }
    worker.finish_auto();
    assert_eq!(queries, 2 * count);
    assert_eq!(posters, count);
    assert_eq!(updates, 2 * count);
    assert_eq!(worker.shown.len(), count);
    assert!(worker.client.is_none());
    let cold = start.elapsed();
    let files = std::mem::take(&mut worker.queue);
    drop(worker);
    let restart = std::time::Instant::now();
    let (mut worker, _) = setup(root)?;
    worker.queue = files;
    worker.request(Request::Opened)?;
    for source in [Provider::Tmdb, Provider::Kinopoisk] {
        worker.request(Request::SaveKey(source, "offline".into()))?;
    }
    assert_eq!(worker.data.cards.len(), count);
    assert_eq!(worker.shown.len(), count);
    assert!(!worker.prepare_auto());
    let warm = restart.elapsed();
    worker
        .queue
        .push(download(root, "Fresh.Movie.2025.mkv", false)?);
    worker.sync()?;
    assert!(worker.prepare_auto());
    assert_eq!(worker.jobs.len(), 1);
    assert_eq!(automatic::next_search(&mut worker).title, "Fresh Movie");
    eprintln!(
        "offline cards={count} lookups={queries} posters={posters} partial_updates={updates} scan={scan:?} cold={cold:?} restart={warm:?} repeat_jobs=0 added_file_jobs=1"
    );
    Ok(())
}

#[tokio::test]
async fn fill_publishes_only_changed_cards_and_skips_them_after_restart() -> Result<()> {
    catalog(12).await
}

#[tokio::test]
#[ignore = "large offline fixture with 1000 files, 2000 lookups and 1000 cached images"]
async fn thousand_movies_offline() -> Result<()> {
    catalog(1000).await
}
