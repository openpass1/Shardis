//! One metadata request and one image may run together. Each lane stays
//! ordered and shares the same provider client and its rate limits.
use super::{
    Arc, Client, Event, Job, Poster, Provider, Query, Request, Response, Result, Worker, changed,
    media, text,
};
use tokio::task::JoinHandle;

pub(super) struct Flight {
    target: Option<(i64, i64)>,
    url: Option<String>,
    replacement: bool,
    trace: media::Trace,
    task: JoinHandle<()>,
}

impl Worker {
    pub(super) fn idle(&self) -> bool {
        self.active.is_none() && self.picture.is_none()
    }

    pub(super) fn cancel_lanes(&mut self) {
        for flight in [self.active.take(), self.picture.take()]
            .into_iter()
            .flatten()
        {
            flight.task.abort();
        }
    }

    pub(super) fn searching(&self, id: i64) -> bool {
        self.active
            .as_ref()
            .and_then(|flight| flight.target)
            .is_some_and(|(active, _)| active == id)
            || self
                .jobs
                .iter()
                .any(|job| matches!(job, Job::Search(q) if q.id==id))
    }

    pub(super) fn replacing(&self, id: i64) -> bool {
        self.picture.as_ref().is_some_and(|flight|flight.replacement && flight.target.is_some_and(|(card,_)|card==id))
            || self.jobs.iter().any(|job| matches!(job, Job::Poster(p) if p.replacement.is_some() && p.retry.is_some_and(|(card,_)| card==id)))
    }

    pub(super) fn downloading(&self, url: &str) -> bool {
        self.picture
            .as_ref()
            .and_then(|flight| flight.url.as_deref())
            == Some(url)
            || self
                .jobs
                .iter()
                .any(|job| matches!(job, Job::Poster(p) if p.url==url))
    }

    fn take_ready(&mut self) -> Option<Job> {
        let index = self.jobs.iter().position(|job| match job {
            Job::Poster(_) => self.picture.is_none(),
            Job::Search(_) | Job::Check(..) => self.active.is_none(),
        })?;
        self.jobs.remove(index)
    }

    // Only advance revisions for writes performed by this worker to the
    // same card. The URL, identity, permissions and files are revalidated
    // before applying a result. External changes never get this treatment.
    pub(super) fn advanced(&mut self, id: i64, from: i64, to: i64) {
        if from == to {
            return;
        }
        let update = |target: &mut Option<(i64, i64)>| {
            if *target == Some((id, from)) {
                *target = Some((id, to));
            }
        };
        for flight in [&mut self.active, &mut self.picture].into_iter().flatten() {
            update(&mut flight.target);
        }
        for job in &mut self.jobs {
            match job {
                Job::Search(q) if q.id == id && q.revision == from && q.ticket.is_none() => {
                    q.revision = to
                }
                Job::Poster(p) => update(&mut p.retry),
                _ => (),
            }
        }
    }

    pub(super) fn finished(&mut self, mut reply: Response) -> Result<()> {
        let flight = if matches!(&reply, Response::Poster(..) | Response::Prepared(..)) {
            self.picture.take()
        } else {
            self.active.take()
        };
        let Some(flight) = flight else { return Ok(()) };
        match &mut reply {
            Response::Poster(p, _) | Response::Prepared(p, _) => p.retry = flight.target,
            Response::Search(q, _) | Response::SearchThenPause(q, ..) | Response::Partial(q, _)
                if q.ticket.is_none() =>
            {
                if let Some((id, revision)) = flight.target
                    && q.id == id
                {
                    q.revision = revision;
                }
            }
            _ => (),
        }
        flight.trace.run(|| self.receive(reply))
    }

    pub(super) fn schedule(&mut self) {
        while self.active.is_none() || self.picture.is_none() {
            let Some(job) = self.take_ready() else {
                break;
            };
            if let Job::Poster(poster) = &job
                && let Some((id, revision)) = poster.retry
                && !self.current_poster(id, revision, poster)
            {
                media::poster(poster.provider.tag(), "retry", "stale", None);
                self.poster_finished(Some(changed()));
                continue;
            }
            if let Job::Poster(Poster {
                replacement: Some(image),
                retry: Some((id, _)),
                ..
            }) = &job
                && self
                    .posters
                    .get(&image.poster_url)
                    .is_some_and(|path| image::open(path).is_ok())
            {
                if self.finish_replacement(*id, image, true).is_err() {
                    self.status(super::local_error());
                }
                continue;
            }
            if let Job::Search(query) = &job
                && !self.current_query(query)
            {
                if let Some(ticket) = query.ticket {
                    self.send(Event::Results {
                        ticket,
                        card: query.id,
                        revision: query.revision,
                        provider: query.provider,
                        result: Err(changed().into()),
                    });
                }
                continue;
            }
            let known = match &job {
                Job::Search(q) if q.by_id => {
                    let Some(movie) = self
                        .data
                        .cards
                        .iter()
                        .find(|c| c.id == q.id)
                        .and_then(|c| c.movie.as_ref())
                        .filter(|m| m.direct_lookup(q.provider))
                    else {
                        continue;
                    };
                    Some(movie.clone())
                }
                _ => None,
            };
            if self.client.is_none() {
                let _guard = self.runtime.enter();
                self.client = Client::new().ok().map(Arc::new);
            }
            let client = self.client.clone();
            let key = match &job {
                Job::Check(_, s) if !s.is_empty() => s.clone(),
                Job::Check(p, _) | Job::Search(Query { provider: p, .. }) => {
                    self.keys.load(*p).ok().flatten().unwrap_or_default()
                }
                Job::Poster(..) => String::new(),
            };
            let input = self.port.input.clone();
            let generation = self.generation;
            let automatic = self.auto.running;
            let (target, url, trace) = match &job {
                Job::Poster(p) => (
                    p.retry,
                    Some(p.url.clone()),
                    p.trace
                        .clone()
                        .or_else(|| p.retry.map(|(id, _)| media::Trace::new(id)))
                        .unwrap_or_default(),
                ),
                Job::Search(q) => (Some((q.id, q.revision)), None, media::Trace::new(q.id)),
                Job::Check(..) => (None, None, media::Trace::default()),
            };
            let replacement = matches!(
                &job,
                Job::Poster(Poster {
                    replacement: Some(_),
                    ..
                })
            );
            let scope = trace.clone();
            let task = self.runtime.spawn(async move {
                scope
                    .scope(async move {
                        let unavailable = || {
                            text("Сетевой клиент недоступен", "Network client unavailable")
                                .to_owned()
                        };
                        let response = match job {
                            Job::Search(query) => {
                                media::lookup(
                                    query.provider.tag(),
                                    if automatic {
                                        "automatic"
                                    } else if query.ticket.is_some() {
                                        "manual"
                                    } else {
                                        "batch"
                                    },
                                    "started",
                                    None,
                                );
                                if query.by_id {
                                    media::lookup(
                                        query.provider.tag(),
                                        "external_id",
                                        "started",
                                        None,
                                    );
                                }
                                let result = match &client {
                                    Some(c) => {
                                        c.search_for(
                                            query.provider,
                                            &key,
                                            &query.title,
                                            query.year,
                                            &query.titles,
                                            known.as_ref(),
                                        )
                                        .await
                                    }
                                    None => Err(unavailable().into()),
                                };
                                match (&client, result) {
                                    (Some(c), Ok(movies))
                                        if query.provider == Provider::Wikimedia =>
                                    {
                                        let resume = c.has_resume(&query.title, query.year).await;
                                        match c.wiki_pause().await {
                                            Some(delay) => Response::SearchThenPause(
                                                query, movies, delay, resume,
                                            ),
                                            None if resume => Response::Partial(query, movies),
                                            None => Response::Search(query, Ok(movies)),
                                        }
                                    }
                                    (_, result) => Response::Search(query, result),
                                }
                            }
                            Job::Check(p, _) => Response::Check(match client {
                                Some(c) => c.check(p, &key).await,
                                None => Err(unavailable()),
                            }),
                            Job::Poster(poster) => {
                                media::poster(
                                    poster.provider.tag(),
                                    if automatic {
                                        "automatic"
                                    } else if poster.retry.is_some() {
                                        "retry"
                                    } else {
                                        "download"
                                    },
                                    "started",
                                    None,
                                );
                                let bytes = match client {
                                    Some(c) => c.poster(poster.provider, &poster.url).await,
                                    None => Err(unavailable().into()),
                                };
                                match bytes {
                                    Err(error) => Response::Poster(poster, Err(error)),
                                    Ok(bytes) => {
                                        // Only CPU work is moved off the catalog thread.
                                        // A cancelled or stale response never writes to disk.
                                        let image = tokio::task::spawn_blocking(move || {
                                            super::Cache::prepare(&bytes)
                                        })
                                        .await
                                        .unwrap_or_else(|e| Err(e.into()));
                                        Response::Prepared(poster, image)
                                    }
                                }
                            }
                        };
                        let _ = input.send(Request::Finished(generation, response));
                    })
                    .await;
            });
            let destination = if url.is_some() {
                &mut self.picture
            } else {
                &mut self.active
            };
            *destination = Some(Flight {
                target,
                url,
                replacement,
                trace,
                task,
            });
        }
        self.finish_auto();
    }
}

#[cfg(test)]
impl Worker {
    // Exercise admission, cancellation and ownership of delayed responses
    // without starting a transport or reading real API credentials.
    pub(super) fn stage_offline(&mut self) -> Option<Job> {
        let job = self.take_ready()?;
        let (target, url, lane) = match &job {
            Job::Search(q) => (Some((q.id, q.revision)), None, &mut self.active),
            Job::Poster(p) => (p.retry, Some(p.url.clone()), &mut self.picture),
            _ => return None,
        };
        *lane = Some(Flight {
            target,
            url,
            replacement: matches!(&job,Job::Poster(p) if p.replacement.is_some()),
            trace: media::Trace::default(),
            task: tokio::spawn(async {}),
        });
        Some(job)
    }
}
