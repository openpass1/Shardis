//! A pause may occur after a successful search but before verification.
//! Keep only bounded, already parsed work for that exact input in this
//! client. No raw body, URL, credentials or on-disk cache is needed.
use super::{Candidate, Duration, Error, Instant, Reply, data::Coverage};
use std::collections::VecDeque;

const CAPACITY: usize = 4;
const LIFETIME: Duration = Duration::from_secs(30 * 60);

pub(super) struct Batch {
    pub candidates: Vec<Candidate>,
    pub coverage: Coverage,
    pub remaining: usize,
}

#[derive(Default)]
pub(super) struct Lookup {
    pub alternate: bool,
    pub checked: Vec<String>,
    pub selected: Option<(Vec<String>, Coverage)>,
    pub batch: Option<Batch>,
}

// A server pause consumes no local retries. For a failed transfer allow
// one follow-up per stage while preserving successful sibling requests.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum Step {
    #[default]
    Pending,
    Retry,
    Done,
}

impl Step {
    pub fn record(&mut self, response: &Result<Reply, Error>) {
        *self = match response {
            Err(Error::Paused { .. }) => *self,
            Err(Error::Transient(_)) if *self == Self::Pending => Self::Retry,
            _ => Self::Done,
        };
    }
}

#[derive(Default)]
pub(super) struct Progress {
    pub lookup: Lookup,
    pub items: Vec<Candidate>,
    pub articles: [Step; 2],
    pub commons: Step,
}

impl Progress {
    pub fn retry_pending(&self) -> bool {
        self.articles.contains(&Step::Retry) || self.commons == Step::Retry
    }

    pub fn unfinished(&self) -> bool {
        self.lookup.alternate
            || self.lookup.selected.is_some()
            || [false, true].into_iter().any(|english| {
                self.articles[usize::from(english)] != Step::Done
                    && self.items.iter().any(|c| !c.article(english).is_empty())
            })
            // Only validated filenames enter Candidate::images. A complete
            // Commons reply settles this stage even if no licence qualifies.
            || (self.commons != Step::Done && self.items.iter().any(|c| !c.images.is_empty()))
    }
}

struct Entry {
    title: String,
    year: Option<i32>,
    saved: Instant,
    progress: Progress,
}

#[derive(Default)]
pub(super) struct Cache(VecDeque<Entry>);

impl Cache {
    pub fn position(&mut self, title: &str, year: Option<i32>, now: Instant) -> Option<usize> {
        self.0
            .retain(|entry| now.duration_since(entry.saved) < LIFETIME);
        self.0
            .iter()
            .position(|entry| entry.title == title && entry.year == year)
    }

    pub fn take(&mut self, title: &str, year: Option<i32>, now: Instant) -> Option<Progress> {
        let index = self.position(title, year, now)?;
        Some(self.0.remove(index)?.progress)
    }

    pub fn save(&mut self, title: &str, year: Option<i32>, now: Instant, progress: Progress) {
        if let Some(index) = self.position(title, year, now) {
            self.0.remove(index);
        }
        if self.0.len() == CAPACITY {
            self.0.pop_front();
        }
        self.0.push_back(Entry {
            title: title.to_owned(),
            year,
            saved: now,
            progress,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_volatile_cache_matches_exact_inputs_and_expires() {
        let now = Instant::now();
        let mut cache = Cache::default();
        for n in 0..=CAPACITY {
            cache.save(&n.to_string(), Some(2000), now, Progress::default());
        }
        assert_eq!(cache.0.len(), CAPACITY);
        assert!(cache.take("0", Some(2000), now).is_none());
        assert!(cache.take("1", Some(2001), now).is_none());
        assert!(cache.take("1", Some(2000), now).is_some());
        assert!(cache.take("1", Some(2000), now).is_none());
        assert!(cache.take("2", Some(2000), now + LIFETIME).is_none());
        assert!(cache.0.is_empty());
    }
}
