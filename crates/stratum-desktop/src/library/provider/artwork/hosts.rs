//! Short circuit repeated transport failures on this image host only.
//! The key is always a host from the closed set of accepted image URLs.
use std::{
    collections::HashMap,
    sync::{Mutex, MutexGuard},
    time::{Duration, Instant},
};

const WINDOW: Duration = Duration::from_secs(60);

enum State {
    Failed(Instant),
    Paused(Instant),
}

#[derive(Default)]
pub(in super::super) struct Hosts(Mutex<HashMap<String, State>>);

impl Hosts {
    fn states(&self) -> MutexGuard<'_, HashMap<String, State>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn delay(&self, host: &str, now: Instant) -> Option<Duration> {
        match self.states().get(host) {
            Some(State::Paused(until)) if *until > now => Some(*until - now),
            _ => None,
        }
    }

    pub(super) fn failed(&self, host: &str, now: Instant) -> Option<Duration> {
        let mut states = self.states();
        match states.get(host) {
            Some(State::Failed(last)) if now.duration_since(*last) < WINDOW => {
                states.insert(host.to_owned(), State::Paused(now + WINDOW));
                Some(WINDOW)
            }
            Some(State::Paused(until)) if *until > now => Some(*until - now),
            _ => {
                states.insert(host.to_owned(), State::Failed(now));
                None
            }
        }
    }

    pub(super) fn healthy(&self, host: &str) {
        self.states().remove(host);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_consecutive_recent_failures_open_a_temporary_host_pause() {
        let hosts = Hosts::default();
        let start = Instant::now();
        let later = start + WINDOW;
        assert_eq!(hosts.failed("one", start), None);
        assert_eq!(hosts.failed("one", later), None);
        hosts.healthy("one");
        assert_eq!(hosts.failed("one", later), None);
        assert_eq!(hosts.failed("one", later), Some(WINDOW));
        assert_eq!(hosts.delay("two", later), None);
        let half = later + WINDOW / 2;
        assert_eq!(hosts.delay("one", half), Some(WINDOW / 2));
        assert_eq!(hosts.failed("one", half), Some(WINDOW / 2));
        assert_eq!(hosts.delay("one", later + WINDOW), None);
        assert_eq!(hosts.failed("one", later + WINDOW), None);
    }
}
