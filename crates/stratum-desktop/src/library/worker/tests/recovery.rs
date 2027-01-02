use super::*;
use automatic::next_search;
use basic::{arrival, png};

const FAILED: &str = "https://kinopoiskapiunofficial.tech/images/posters/kp_small/301.jpg";
const REPLACEMENT: &str =
    "https://assets.fanart.tv/fanart/movies/329865/movieposter/arrival-21.jpg";

fn fanart() -> Movie {
    Movie {
        provider: Provider::Fanart,
        id: "329865".into(),
        tmdb_id: "329865".into(),
        imdb: "tt2543164".into(),
        poster_provider: Some(Provider::Fanart),
        poster_url: REPLACEMENT.into(),
        ..Movie::default()
    }
}

fn configured(root: &Path, manual: bool) -> Result<(Worker, mpsc::Receiver<Event>)> {
    let (mut worker, rx) = setup(root)?;
    worker
        .queue
        .push(download(root, "Arrival.2016.mkv", false)?);
    worker.request(Request::Opened)?;
    worker.request(Request::SaveKey(Provider::Fanart, "test".into()))?;
    worker.request(source(Provider::Mixed))?;
    let card = &worker.data.cards[0];
    let movie = Movie {
        id: "301".into(),
        poster_url: FAILED.into(),
        ..arrival(Provider::Kinopoisk)
    };
    assert!(worker.store.apply(card.id, card.revision, &movie, manual)?);
    worker.sync()?;
    Ok((worker, rx))
}

fn poster(worker: &mut Worker) -> Poster {
    let Some(Job::Poster(job)) = worker.jobs.pop_front() else {
        panic!("missing image")
    };
    job
}

#[tokio::test]
async fn broken_cover_uses_exact_fanart_id_and_publishes_only_a_cached_replacement() -> Result<()> {
    for decode_failed in [true, false] {
        let dir = tempfile::tempdir()?;
        let (mut worker, rx) = configured(dir.path(), false)?;
        assert!(worker.prepare_auto());
        let first = poster(&mut worker);
        assert_eq!(first.url, FAILED);
        let failure = if decode_failed {
            Ok(b"not an image".to_vec())
        } else {
            Err("404".to_owned().into())
        };
        worker.receive(Response::Poster(first, failure))?;
        let lookup = next_search(&mut worker);
        assert_eq!(lookup.provider, Provider::Fanart);
        assert!(lookup.by_id && lookup.title.is_empty());
        worker.receive(Response::Search(lookup, Ok(vec![fanart()])))?;
        let replacement = poster(&mut worker);
        assert!(replacement.replacement.is_some());
        assert_eq!(
            worker.data.cards[0].movie.as_ref().unwrap().poster_url,
            FAILED
        );
        worker.receive(Response::Poster(replacement, Ok(png()?)))?;
        worker.finish_auto();
        let movie = worker.data.cards[0].movie.as_ref().unwrap();
        assert_eq!(movie.cached_poster, FAILED);
        assert_eq!(movie.poster_url, REPLACEMENT);
        assert_eq!(movie.poster_provider, Some(Provider::Fanart));
        assert_eq!(movie.provider, Provider::Kinopoisk);
        assert!(
            rx.try_iter().any(
                |e| matches!(e, Event::Poster(url,path,_) if url==REPLACEMENT && path.is_file())
            )
        );
        worker.sync()?;
        assert!(!worker.prepare_auto() && worker.jobs.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn failed_replacement_keeps_original_and_never_loops_or_changes_manual_matches() -> Result<()>
{
    for manual in [true, false] {
        let dir = tempfile::tempdir()?;
        let (mut worker, _) = configured(dir.path(), manual)?;
        assert!(worker.prepare_auto());
        let first = poster(&mut worker);
        worker.receive(Response::Poster(first, Err("404".to_owned().into())))?;
        if !manual {
            let lookup = next_search(&mut worker);
            worker.receive(Response::Search(lookup, Ok(vec![fanart()])))?;
            let replacement = poster(&mut worker);
            worker.receive(Response::Poster(replacement, Ok(vec![])))?;
        }
        worker.finish_auto();
        assert_eq!(
            worker.data.cards[0].movie.as_ref().unwrap().poster_url,
            FAILED
        );
        worker.sync()?;
        assert!(!worker.prepare_auto() && worker.jobs.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn broken_first_fanart_url_tries_the_next_image_without_repeating_the_api_request()
-> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = configured(dir.path(), false)?;
    assert!(worker.prepare_auto());
    let first = poster(&mut worker);
    worker.receive(Response::Poster(first, Err("404".to_owned().into())))?;
    let lookup = next_search(&mut worker);
    let mut image = fanart();
    let fallback = REPLACEMENT.replace("-21.jpg", "-22.jpg");
    for url in [REPLACEMENT.to_owned(), fallback.clone()] {
        image.poster_alternatives.push((Provider::Fanart, url));
    }
    worker.receive(Response::Search(lookup, Ok(vec![image])))?;
    let first = poster(&mut worker);
    worker.receive(Response::Poster(first, Err("404".to_owned().into())))?;
    let next = poster(&mut worker);
    assert_eq!(next.url, fallback);
    worker.receive(Response::Poster(next, Ok(png()?)))?;
    assert_eq!(
        worker.data.cards[0].movie.as_ref().unwrap().poster_url,
        fallback
    );
    assert!(worker.jobs.is_empty());
    Ok(())
}

#[tokio::test]
async fn a_translation_continues_while_the_new_fanart_image_is_in_flight() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut worker, _) = setup(dir.path())?;
    worker
        .queue
        .push(download(dir.path(), "Arrival.2016.mkv", false)?);
    worker.request(Request::Opened)?;
    worker.request(Request::SaveKey(Provider::Fanart, "test".into()))?;
    worker.request(source(Provider::Mixed))?;
    let card = &worker.data.cards[0];
    let mut movie = arrival(Provider::Tmdb);
    movie.overview_en.clear();
    assert!(worker.store.apply(card.id, card.revision, &movie, false)?);
    worker.sync()?;
    assert!(worker.prepare_auto());
    let art = next_search(&mut worker);
    assert_eq!(art.provider, Provider::Fanart);
    worker.receive(Response::Search(art, Ok(vec![fanart()])))?;
    let Some(Job::Search(translation)) = worker.stage_offline() else {
        panic!("missing translation")
    };
    let Some(Job::Poster(cover)) = worker.stage_offline() else {
        panic!("missing cover")
    };
    assert_eq!(translation.provider, Provider::Wikimedia);
    assert!(worker.jobs.is_empty());
    worker.finished(Response::Search(
        translation,
        Ok(vec![arrival(Provider::Wikimedia)]),
    ))?;
    assert!(
        !worker.data.cards[0]
            .movie
            .as_ref()
            .unwrap()
            .overview_en
            .is_empty()
    );
    worker.finished(Response::Poster(cover, Ok(png()?)))?;
    assert_eq!(
        worker.data.cards[0].movie.as_ref().unwrap().poster_url,
        REPLACEMENT
    );
    assert!(worker.idle() && worker.jobs.is_empty());
    Ok(())
}
