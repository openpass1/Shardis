//! One serial discovery loop per run. Tracker URLs (including passkeys)
//! and untrusted error messages never leave this worker.

#[cfg(test)]
mod dht_tests;

use std::{
    net::SocketAddr,
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant},
};

use shardis_engine::{
    dht,
    metainfo::TorrentFile,
    network::Scope,
    tracker::{self, Announce, Event, Reply},
};

use super::{State, state::Discovery};
use crate::swarm::Totals;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const STOP_BUDGET: Duration = Duration::from_millis(1200);
const POLL: Duration = Duration::from_millis(150);
const DHT_INTERVAL: Duration = Duration::from_secs(900);

// Bound DNS and HTTP work across all active torrents. Leave two slots for
// terminal announces so a busy download queue cannot block every Stop.
static ACTIVE: AtomicUsize = AtomicUsize::new(0);

struct Permit;

impl Permit {
    fn take(stopping: bool) -> Option<Self> {
        let limit = if stopping { 8 } else { 6 };
        ACTIVE
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < limit).then_some(n + 1)
            })
            .ok()
            .map(|_| Self)
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        ACTIVE.fetch_sub(1, Ordering::Relaxed);
    }
}

struct Source {
    index: usize,
    due: Instant,
    tried: bool,
    started: bool,
    failures: u8,
    report: Option<(Instant, Totals)>,
}

impl Source {
    fn new(index: usize, now: Instant) -> Self {
        Self {
            index,
            due: now,
            tried: false,
            started: false,
            failures: 0,
            report: None,
        }
    }

    fn preferred(&self) -> bool {
        self.started && self.failures == 0
    }

    fn event(&self, now: Instant, completion_pending: bool) -> Option<Event> {
        if self.started && completion_pending {
            Some(Event::Completed)
        } else if now < self.due {
            None
        } else if self.started {
            Some(Event::None)
        } else {
            Some(Event::Started)
        }
    }

    fn success(&mut self, now: Instant, scope: Scope, reply: &Reply) {
        self.started = true;
        self.failures = 0;
        let interval = if scope == Scope::Public {
            reply.interval.max(Duration::from_secs(60))
        } else {
            reply.interval
        };
        self.due = now + interval;
        let ttl = interval
            .saturating_mul(2)
            .clamp(Duration::from_secs(120), Duration::from_secs(7200));
        self.report = Some((
            now + ttl,
            Totals {
                seeds: reply.complete.map(u64::from),
                peers: reply.incomplete.map(u64::from),
            },
        ));
    }

    fn failure(&mut self, now: Instant) {
        // Retry an unconfirmed Started with the same peer ID and key.
        let seconds = (60u64 << self.failures.min(5)).min(1800);
        self.due = self.due.max(now + Duration::from_secs(seconds));
        self.failures = self.failures.saturating_add(1);
    }
}

// Stick to the selected endpoint between refreshes. An error, an empty
// public response or a sustained stall can select another eligible source.
fn next_tracker(
    sources: &mut [Source],
    now: Instant,
    completion_pending: bool,
) -> Option<(&mut Source, Event)> {
    if !sources.first()?.preferred() {
        let next = sources.iter().position(|source| source.due <= now)?;
        sources.rotate_left(next);
    }
    let active = sources.first_mut()?;
    let event = active.event(now, completion_pending)?;
    Some((active, event))
}

// An empty public response is valid. Respect its interval but let a
// different, eligible tracker supply peers if there is no useful traffic.
fn try_alternative(sources: &mut [Source], now: Instant) {
    if let Some(index) = sources
        .iter()
        .enumerate()
        .skip(1)
        .find_map(|(i, s)| (s.due <= now).then_some(i))
    {
        sources.rotate_left(index);
    }
}

fn totals(sources: &[Source], now: Instant) -> Totals {
    // The same peer can be listed by multiple trackers. Match the desktop's
    // swarm estimates and expire each report independently, even on errors.
    let mut result = Totals::default();
    for source in sources {
        if let Some((expires, counts)) = source.report
            && expires > now
        {
            result.seeds = result.seeds.max(counts.seeds);
            result.peers = result.peers.max(counts.peers);
        }
    }
    result
}

fn counters(request: &mut Announce, state: &State) {
    request.left = state.left.load(Ordering::Acquire);
    request.downloaded = state.downloaded.load(Ordering::Acquire);
    request.uploaded = state.uploaded.load(Ordering::Acquire);
}

// A private run has no DHT timer, even on a public interface with no
// reachable trackers. Check this before DNS and before opening a socket.
fn dht_start(
    scope: Scope,
    torrent: &TorrentFile,
    start: Instant,
    has_tracker: bool,
) -> Option<Instant> {
    (scope == Scope::Public && !torrent.info.is_private())
        .then(|| if has_tracker { start + POLL } else { start })
}

pub(super) fn discover(scope: Scope, torrent: &TorrentFile, request: Announce, state: &State) {
    #[cfg(test)]
    let nodes = state.test_nodes();
    #[cfg(not(test))]
    let nodes = &[];
    discover_with(scope, torrent, request, state, nodes, DHT_INTERVAL);
}

fn discover_with(
    scope: Scope,
    torrent: &TorrentFile,
    mut request: Announce,
    state: &State,
    bootstrap: &[SocketAddr],
    refresh: Duration,
) {
    let private = torrent.info.is_private();
    if request.info_hash != torrent.hash || request.port == 0 || state.private != private {
        return;
    }
    let start = Instant::now();
    let mut sources: Vec<_> = torrent
        .trackers
        .iter()
        .enumerate()
        .filter(|(index, url)| {
            tracker::validate_in(scope, url).is_ok() && !torrent.trackers[..*index].contains(url)
        })
        .take(32)
        .map(|(index, _)| Source::new(index, start))
        .collect();
    let mut dht_at = dht_start(scope, torrent, start, !sources.is_empty());
    // Loopback tests inject their own node. Never resolve a public router
    // on behalf of a local session.
    if scope == Scope::Loopback && !bootstrap.is_empty() && !private {
        dht_at = Some(start);
    }
    let mut enabled = state.dht_permission();
    let mut was_seed = false;
    let mut had_left = false;
    let mut completed = false;
    let mut previous = None;
    let mut sample = (start, 0u64);
    let mut last_extra = start;
    while !state.stop.load(Ordering::Acquire) {
        let now = Instant::now();
        counters(&mut request, state);
        had_left |= request.left > 0;
        let completion_pending = had_left && request.left == 0 && !completed;
        let current = totals(&sources, now);
        if previous != Some(current) {
            state.totals(current);
            previous = Some(current);
        }
        // A successful announce can return stale addresses. Probe another
        // source when a public download stalls or runs well below its recent
        // rate. Avoid extra discovery while the user is throttling reception.
        if !private && request.left > 0 && now.duration_since(sample.0) >= Duration::from_secs(30) {
            let bytes = state.downloaded.load(Ordering::Relaxed);
            let low =
                state.needs_sources(bytes.saturating_sub(sample.1), now.duration_since(sample.0));
            if low && !completion_pending {
                try_alternative(&mut sources, now);
                if last_extra.elapsed() >= Duration::from_secs(300)
                    && let Some(due) = dht_at.as_mut()
                {
                    *due = now;
                    last_extra = now;
                }
            }
            sample = (now, bytes);
        }
        let allow_fallback = private && sources.len() > 1;
        let next = next_tracker(&mut sources, now, completion_pending);
        let seed = state.seed_ready.load(Ordering::Acquire);
        // A completed selection may still be missing entire pieces.
        let publish = seed && request.left == 0 && !torrent.info.is_v2();
        if dht_at.is_some() {
            if !enabled.load(Ordering::Acquire) {
                enabled = state.dht_permission();
                dht_at = Some(now);
            }
            if seed && !was_seed {
                // Don't inherit a download lookup's 15-minute deadline.
                dht_at = Some(now);
            }
            was_seed = seed;
        }
        // Selected subsets and v2 seeds can look up receivers without
        // advertising a complete v1 copy to DHT.
        let query_dht = (seed || request.left > 0)
            && dht_at.is_some_and(|due| now >= due)
            && enabled.load(Ordering::Acquire)
            && !matches!(next, Some((_, Event::Completed)));
        if (query_dht || next.is_some())
            && let Some(_slot) = Permit::take(false)
        {
            if query_dht {
                let peers = dht::discover_with_status(
                    scope,
                    torrent,
                    bootstrap,
                    publish.then_some(request.port),
                    REQUEST_TIMEOUT,
                    &state.stop,
                    &enabled,
                );
                // The lookup preceding a public announcement can also
                // return potential downloaders for outgoing seed sockets.
                if enabled.load(Ordering::Acquire) && !state.stopped() {
                    state.discovery(
                        Discovery::Dht,
                        peers.as_ref().ok().map(|result| result.peers.as_slice()),
                    );
                    if publish {
                        state.dht_announce_failed(!peers.as_ref().is_ok_and(|r| r.announced));
                    }
                }
                // A successful lookup on a new seed can return zero peers.
                let interval = match peers {
                    Ok(result) if publish && result.announced => refresh,
                    Ok(result) if !publish && !result.peers.is_empty() => DHT_INTERVAL,
                    _ => Duration::from_secs(300),
                };
                dht_at = Some(Instant::now() + interval);
            } else if let Some((source, event)) = next {
                request.event = event;
                source.tried = true;
                match tracker::announce_in_with_stop(
                    scope,
                    &torrent.trackers[source.index],
                    &request,
                    REQUEST_TIMEOUT,
                    &state.stop,
                ) {
                    Ok(reply) => {
                        source.success(Instant::now(), scope, &reply);
                        // Pin the first private tracker that answers, even
                        // when it returns zero peers. No later error can
                        // introduce a second tracker into this live swarm.
                        if private {
                            sources.truncate(1);
                        }
                        completed |= event == Event::Completed;
                        state.discovery(Discovery::Tracker, Some(&reply.peers));
                        if !private && reply.peers.is_empty() && state.connected().is_empty() {
                            try_alternative(&mut sources, Instant::now());
                        }
                    }
                    Err(error) if private && tracker::is_rejection(&error) => {
                        // A tracker explicitly denied this client. Revoke
                        // the entire run, including any live uploaders.
                        state.discovery(Discovery::Tracker, None);
                        state.fail(
                            crate::i18n::text("Shardis · Приватный трекер отклонил запрос").into(),
                        );
                        state.stop.store(true, Ordering::Release);
                        return;
                    }
                    Err(_) => {
                        source.failure(Instant::now());
                        state.discovery(Discovery::Tracker, None);
                        // No private peers have been authorized yet. Retire
                        // this attempt before starting the next endpoint.
                        // Never send a late Stopped to it on another session.
                        if allow_fallback && !state.stopped() {
                            let mut retiring = request.clone();
                            retiring.event = Event::Stopped;
                            retiring.num_want = 0;
                            let _ = tracker::announce_in_with_stop(
                                scope,
                                &torrent.trackers[source.index],
                                &retiring,
                                STOP_BUDGET,
                                &state.stop,
                            );
                            source.tried = false;
                        }
                    }
                }
            }
        }
        if !state.stop.load(Ordering::Acquire) {
            thread::park_timeout(POLL);
        }
    }
    counters(&mut request, state);
    let completion_pending = had_left && request.left == 0 && !completed;
    finish(scope, torrent, &mut request, sources, completion_pending);
}

fn finish(
    scope: Scope,
    torrent: &TorrentFile,
    request: &mut Announce,
    mut sources: Vec<Source>,
    completion_pending: bool,
) {
    // One deadline for the entire shutdown, even with 32 silent trackers.
    // Prioritize confirmed sessions and account for a final write racing Stop.
    let deadline = Instant::now() + STOP_BUDGET;
    let mut events = Vec::new();
    if completion_pending && let Some(active) = sources.first().filter(|s| s.preferred()) {
        events.push((active.index, Event::Completed));
    }
    sources.sort_by_key(|s| !s.started);
    for source in sources.into_iter().filter(|s| s.tried) {
        events.push((source.index, Event::Stopped));
    }
    request.num_want = 0;
    let count = events.len();
    for (i, (index, event)) in events.into_iter().enumerate() {
        let _slot = loop {
            if Instant::now() >= deadline {
                return;
            }
            if let Some(slot) = Permit::take(true) {
                break slot;
            }
            thread::sleep(Duration::from_millis(10));
        };
        let left = deadline.saturating_duration_since(Instant::now());
        let timeout = left / (count - i) as u32;
        if timeout.is_zero() {
            break;
        }
        request.event = event;
        let _ = tracker::announce_in(scope, &torrent.trackers[index], request, timeout);
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::{BufRead, BufReader, ErrorKind, Write},
        net::{Ipv4Addr, TcpListener},
    };

    use super::*;

    fn report(interval: u64, complete: Option<u32>, incomplete: Option<u32>) -> Reply {
        Reply {
            interval: Duration::from_secs(interval),
            complete,
            incomplete,
            peers: Vec::new(),
        }
    }

    #[test]
    fn a_quick_reenable_cannot_revive_a_revoked_traversal() {
        let limits = super::super::state::Limits::default();
        let first = limits.dht_permission();
        assert!(first.load(Ordering::Acquire));
        limits.set_dht(false);
        let disabled = limits.dht_permission();
        limits.set_dht(true);
        assert!(!first.load(Ordering::Acquire));
        assert!(!disabled.load(Ordering::Acquire));
        assert!(limits.dht_permission().load(Ordering::Acquire));
    }

    #[test]
    fn private_tracker_failure_cannot_arm_public_dht() {
        let private = TorrentFile::parse_for_session(
            b"d8:announce24:https://a.example.org/tr4:infod4:name1:x6:lengthi8e12:piece lengthi16384e6:pieces20:123456789012345678907:privatei1eee",
            Scope::Public,
        ).unwrap();
        let public = TorrentFile::parse(
            b"d4:infod4:name1:x6:lengthi8e12:piece lengthi16384e6:pieces20:12345678901234567890ee",
        )
        .unwrap();
        let now = Instant::now();
        for available in [false, true] {
            assert!(dht_start(Scope::Public, &private, now, available).is_none());
            assert!(dht_start(Scope::Public, &public, now, available).is_some());
            assert!(dht_start(Scope::Loopback, &public, now, available).is_none());
        }
    }

    #[test]
    fn cancellation_wakes_idle_discovery_before_joining() {
        use std::sync::{Arc, atomic::AtomicBool, mpsc};

        let flag = Arc::new(AtomicBool::new(false));
        let (progress, events) = mpsc::channel();
        thread::scope(|threads| {
            let mut cancel = super::super::Cancel::new(&flag);
            let worker = threads.spawn(|| {
                progress.send(()).unwrap();
                // Always park at least once, even if cancellation already
                // happened. This also checks a wake posted before the wait.
                let deadline = Instant::now() + Duration::from_secs(10);
                loop {
                    thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
                    if flag.load(Ordering::Acquire) {
                        break;
                    }
                    assert!(Instant::now() < deadline, "stop flag never set");
                }
                progress.send(()).unwrap();
            });
            cancel.discovery = Some(worker.thread().clone());
            events.recv_timeout(Duration::from_secs(3)).unwrap();
            drop(cancel);
            events.recv_timeout(Duration::from_secs(3)).unwrap();
        });
    }

    #[test]
    fn completion_bypasses_the_interval_only_once_and_retries_back_off() {
        let start = Instant::now();
        let mut source = Source::new(0, start);
        assert_eq!(source.event(start, false), Some(Event::Started));
        source.failure(start);
        assert_eq!(source.event(start, false), None);
        let retry = start + Duration::from_secs(60);
        assert_eq!(source.event(retry, false), Some(Event::Started));
        source.failure(retry);
        assert_eq!(source.due - retry, Duration::from_secs(120));

        let now = source.due;
        source.success(now, Scope::Public, &report(1, None, None));
        assert_eq!(source.event(now, false), None);
        assert_eq!(source.event(now, true), Some(Event::Completed));
        source.success(now, Scope::Public, &report(900, None, None));
        assert_eq!(source.event(now, false), None);
        assert_eq!(
            source.event(now + Duration::from_secs(900), false),
            Some(Event::None)
        );
    }

    #[test]
    fn public_alternative_respects_empty_tracker_interval() {
        let now = Instant::now();
        let mut sources = [Source::new(0, now), Source::new(1, now)];
        sources[0].success(now, Scope::Public, &report(300, None, None));
        try_alternative(&mut sources, now);
        let (second, event) = next_tracker(&mut sources, now, false).unwrap();
        assert_eq!((second.index, event), (1, Event::Started));
        second.success(now, Scope::Public, &report(600, None, None));
        try_alternative(&mut sources, now);
        assert!(next_tracker(&mut sources, now, false).is_none());
        let later = now + Duration::from_secs(300);
        try_alternative(&mut sources, later);
        assert_eq!(next_tracker(&mut sources, later, false).unwrap().0.index, 0);
    }

    #[test]
    fn a_recovered_primary_does_not_displace_a_working_fallback() {
        let now = Instant::now();
        let mut sources = [Source::new(0, now), Source::new(1, now)];
        sources[0].failure(now);
        let (second, event) = next_tracker(&mut sources, now, false).unwrap();
        assert_eq!((second.index, event), (1, Event::Started));
        second.success(now, Scope::Public, &report(300, None, None));
        let later = now + Duration::from_secs(90);
        assert!(next_tracker(&mut sources, later, false).is_none());
        let (selected, event) = next_tracker(&mut sources, later, true).unwrap();
        assert_eq!((selected.index, event), (1, Event::Completed));
        selected.failure(later);
        let (primary, event) = next_tracker(&mut sources, later, true).unwrap();
        assert_eq!((primary.index, event), (0, Event::Started));
    }

    #[test]
    fn empty_public_reply_can_try_another_tracker_without_skipping_its_deadline() {
        let now = Instant::now();
        let mut sources = [
            Source::new(0, now),
            Source::new(1, now),
            Source::new(2, now),
        ];
        sources[0].success(now, Scope::Public, &report(300, None, None));
        sources[1].failure(now);
        try_alternative(&mut sources, now);
        let (active, event) = next_tracker(&mut sources, now, false).unwrap();
        assert_eq!((active.index, event), (2, Event::Started));
        active.success(now, Scope::Public, &report(300, None, None));
        try_alternative(&mut sources, now);
        assert!(next_tracker(&mut sources, now, false).is_none());
        try_alternative(&mut sources, now + Duration::from_secs(60));
        assert_eq!(sources[0].index, 1);
    }

    #[test]
    fn loopback_tracker_fails_over_and_stops_only_contacted_endpoints() {
        let server = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        server.set_nonblocking(true).unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let mut torrent = TorrentFile::parse(
            b"d4:infod4:name1:x6:lengthi8e12:piece lengthi16384e6:pieces20:12345678901234567890ee",
        )
        .unwrap();
        for path in ["first", "second", "unused"] {
            let url = format!("http://{}/{path}", server.local_addr().unwrap());
            torrent.trackers.push(url.parse().unwrap());
        }
        let state = State::new(Scope::Loopback, Default::default(), 8);
        let request =
            Announce::new(torrent.hash, listener.local_addr().unwrap().port(), 8).unwrap();
        let exchange = |path: &str, event: Option<&str>, left: &str, count: Option<u32>| {
            let end = Instant::now() + REQUEST_TIMEOUT;
            let mut socket = loop {
                match server.accept() {
                    Ok((socket, _)) => break socket,
                    Err(e) if e.kind() == ErrorKind::WouldBlock && Instant::now() < end => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(e) => panic!("missing tracker request for {path}: {e}"),
                }
            };
            socket.set_nonblocking(false).unwrap();
            socket.set_read_timeout(Some(REQUEST_TIMEOUT)).unwrap();
            let mut lines = BufReader::new(&socket).lines();
            let line = lines.next().unwrap().unwrap();
            let target = line.split_whitespace().nth(1).unwrap();
            let (endpoint, query) = target.split_once('?').unwrap();
            let field = |key| query.split('&').find_map(|p| p.strip_prefix(key));
            assert_eq!(endpoint, path);
            assert_eq!(field("event="), event);
            assert_eq!(field("left="), Some(left));
            assert!(lines.any(|l| l.unwrap().is_empty()));
            if path == "/second" && event == Some("started") {
                // The fallback is in flight after a failed primary announce.
                let info = state.snapshot().unwrap().sources.unwrap();
                assert_eq!(info.tracker, Some(1));
                assert!(info.tracker_failed);
            }
            let body = match count {
                Some(n) => {
                    // Only the primary needs a short interval. Completion
                    // must reach the fallback without waiting five minutes.
                    let interval = if path == "/first" { 1 } else { 300 };
                    // A nonempty response keeps the working endpoint selected.
                    format!("d8:completei{n}e8:intervali{interval}e5:peers6:\x7f\0\0\x01\x12\x34e")
                }
                None => "d14:failure reason4:busye".to_owned(),
            };
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        };
        thread::scope(|threads| {
            // Drop this before joining the worker, even if an assertion fails.
            let mut stop = super::super::Cancel::new(&state.stop);
            let worker = threads.spawn(|| discover(Scope::Loopback, &torrent, request, &state));
            stop.discovery = Some(worker.thread().clone());
            exchange("/first", Some("started"), "8", Some(1));
            exchange("/first", None, "8", None);
            exchange("/second", Some("started"), "8", Some(2));
            state.downloaded.store(8, Ordering::Release);
            state.left.store(0, Ordering::Release);
            exchange("/second", Some("completed"), "0", Some(3));
            let deadline = Instant::now() + REQUEST_TIMEOUT;
            while state.snapshot().unwrap().totals.seeds != Some(3) {
                assert!(Instant::now() < deadline);
                thread::sleep(Duration::from_millis(5));
            }
            let info = state.snapshot().unwrap().sources.unwrap();
            assert_eq!(info.tracker, Some(1));
            assert!(!info.tracker_failed);
            assert_eq!(info.dht, None);
            drop(stop);
            exchange("/second", Some("stopped"), "0", Some(3));
            exchange("/first", Some("stopped"), "0", Some(1));
        });
        assert_eq!(server.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    }

    #[test]
    fn tracker_estimates_can_drop_and_expire_independently() {
        let now = Instant::now();
        let mut list = [Source::new(0, now), Source::new(1, now)];
        list[0].success(now, Scope::Public, &report(60, Some(11), Some(1)));
        list[1].success(now, Scope::Public, &report(300, Some(5), Some(7)));
        assert_eq!(
            totals(&list, now),
            Totals {
                seeds: Some(11),
                peers: Some(7)
            }
        );
        list[0].success(now, Scope::Public, &report(60, Some(8), None));
        assert_eq!(totals(&list, now).seeds, Some(8));
        assert_eq!(totals(&list, now + Duration::from_secs(120)).seeds, Some(5));
        assert_eq!(
            totals(&list, now + Duration::from_secs(600)),
            Totals::default()
        );
    }
}
