//! Application-level pipelining, independent of the TCP/µTP receive window.
//! Only completed, useful 16 KiB responses clock the controller. No payload
//! buffers are reserved by sending a request.
use super::{BASE_REQUESTS, MAX_REQUESTS, WINDOW};

#[derive(Default)]
pub(super) struct Window {
    // Additional requests earned since the last CHOKE or REJECT.
    extra: usize,
    // Lowest full-block turnaround, ignoring local receive-buffer waits.
    pub(super) baseline_ms: Option<u64>,
    // First late response and minimum latency since, for route changes.
    delayed: Option<(u64, u64)>,
    sample_start: u64,
    replies: u64,
    target: usize,
    previous: usize,
}

impl Window {
    pub(super) fn slots(&self) -> usize {
        WINDOW + self.extra
    }

    pub(super) fn limit(&mut self, n: usize) {
        self.extra = self.extra.min(n.saturating_sub(WINDOW));
    }

    pub(super) fn delivered(&mut self, now: u64, elapsed: u64) {
        if self.baseline_ms.is_none() {
            self.sample_start = now;
        }
        let base = self.baseline_ms.map_or(elapsed, |old| old.min(elapsed));
        self.baseline_ms = Some(base);
        let margin = (base / 8).max(8);
        let horizon = base.saturating_add(margin);
        // A route change can make the old minimum unreachable even on a
        // busy connection. Only raise it after five continuous seconds
        // outside the margin, using the best observation in that period.
        if elapsed <= horizon {
            self.delayed = None;
        } else {
            let (since, best) = self.delayed.get_or_insert((now, elapsed));
            *best = (*best).min(elapsed);
            if now.saturating_sub(*since) >= 5_000 {
                self.baseline_ms = Some(*best);
                self.delayed = None;
            }
        }
        // Count complete intervals between responses. Counting several
        // responses in one millisecond as a rate sample would amplify bursts.
        let span = now.saturating_sub(self.sample_start);
        if span >= base.clamp(20, 100) {
            // Rate × turnaround, in blocks. Keep the better of two recent
            // samples to tolerate the idle gap between short request trains.
            self.previous = self.target;
            self.target = self
                .replies
                .saturating_mul(horizon)
                .div_ceil(span)
                .min(MAX_REQUESTS as u64) as usize;
            self.sample_start = now;
            self.replies = 0;
        }
        self.replies += 1;
        let target = self.target.max(self.previous).max(WINDOW);
        // When window-limited the measured rate itself is capped by the
        // old window. Probe up to twice the estimate while delay stays low,
        // never adding more than one request per useful reply.
        let probe = (target * 2).clamp(BASE_REQUESTS, MAX_REQUESTS);
        if elapsed > base.saturating_add(180).max(350)
            || self.slots() > probe
            || (elapsed > horizon && self.slots() > target)
        {
            self.extra = self.extra.saturating_sub(1);
        } else if elapsed <= horizon && elapsed < 500 && self.slots() < probe {
            self.extra += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slow_and_fast_streams_with_the_same_latency_earn_different_limits() {
        let mut fast = Window::default();
        let mut slow = Window::default();
        for ms in 0..600 {
            // At 200 ms, eight full blocks/ms need at least 1600 slots.
            for _ in 0..8 {
                fast.delivered(ms, 200);
            }
            if ms % 2 == 0 {
                slow.delivered(ms, 200);
            }
        }
        assert_eq!(fast.slots(), MAX_REQUESTS);
        assert!((100..=230).contains(&slow.slots()));
        for ms in 600..2800 {
            fast.delivered(ms, 400);
        }
        assert_eq!(fast.slots(), WINDOW);
    }

    #[test]
    fn stale_latency_floor_recovers_but_a_single_spike_cannot_raise_it() {
        let mut w = Window::default();
        w.delivered(0, 1);
        w.delivered(400, 400);
        assert_eq!(w.baseline_ms, Some(1));
        for n in 1..=35 {
            w.delivered(400 + n * 200, 200);
        }
        assert_eq!(w.baseline_ms, Some(200));
        for i in 1..=300 {
            for _ in 0..8 {
                w.delivered(7400 + i, 200);
            }
        }
        assert!(w.slots() > 1600);
        // A later shorter observation immediately lowers the baseline.
        w.delivered(7701, 10);
        assert_eq!(w.baseline_ms, Some(10));
    }

    #[test]
    fn new_route_restores_gigabit_throughput_after_the_old_minimum_expires() {
        // Exact 16 KiB serialization at 1 Gbit/s, one sender. A route
        // change after warm-up increases base turnaround by 15 ms.
        const BLOCK_NS: u64 = 131_072;
        const MS: u64 = 1_000_000;
        let mut w = Window::default();
        let mut pending = std::collections::VecDeque::new();
        let mut now = 0;
        let mut free = 0;
        let mut delivered = 0;
        while now < 18_000 * MS {
            let delay = if now < 3_000 * MS { 100 } else { 115 };
            while pending.len() < w.slots() {
                free = free.max(now + delay * MS) + BLOCK_NS;
                pending.push_back((now / MS, free));
            }
            let (sent, due) = pending.pop_front().unwrap();
            now = due;
            w.delivered(now / MS, now / MS - sent);
            if now >= 15_000 * MS {
                delivered += BLOCK_NS;
            }
        }
        assert!(
            delivered > 2_900 * MS,
            "link busy {} ms of 3000",
            delivered / MS
        );
    }
}
