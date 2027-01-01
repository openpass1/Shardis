//! Application-level pipelining, independent of the TCP/µTP receive window.
//! Each 16 KiB of accepted data clocks the controller. No payload
//! buffers are reserved by sending a request.
use super::{BASE_REQUESTS, MAX_REQUESTS, WINDOW};
use crate::pieces::BLOCK_SIZE;

#[derive(Default)]
pub(super) struct Window {
    // Additional requests earned since the last CHOKE or REJECT.
    extra: usize,
    // Lowest full-block turnaround, ignoring local receive-buffer waits.
    pub(super) baseline_ms: Option<u64>,
    // First late response and minimum latency since, for route changes.
    delayed: Option<(u64, u64)>,
    jitter: Jitter,
    startup: Startup,
    short_bytes: u32,
    short_time: u128,
    turnaround: Option<Turnaround>,
    sample_start: u64,
    replies: u64,
    // Blocks delivered per quarter second, not window capacity. Keep
    // slow senders on short runs, and fast senders on adjacent ranges.
    run_blocks: usize,
    target: usize,
    previous: usize,
}

// A short, well supplied train can exhaust the initial window long before
// the first rate sample. Only the first MiB may accelerate a probe, and
// only up to 2 MiB in flight. Larger windows need the normal rate estimate.
const STARTUP_CREDITS: u8 = 64;
const STARTUP_LIMIT: usize = 128;

#[derive(Default)]
struct Startup {
    seen: u8,
    run: u8,
    first_ms: u64,
}

impl Startup {
    fn rapid(&mut self, now: u64, elapsed: u64, base: u64, full: bool) -> bool {
        if self.seen == STARTUP_CREDITS {
            return false;
        }
        // On short links normal growth is quick. Avoid the extra probe
        // on slow links and stop at the first sign of queueing, without
        // applying the more generous jitter allowance used in steady state.
        if base < 40 || elapsed > 250 || elapsed > base.saturating_add(4) {
            self.seen = STARTUP_CREDITS;
            return false;
        }
        self.seen += 1;
        if !full {
            self.run = 0;
            return false;
        }
        // Require four full replies within two clock ticks. A single
        // scheduler wakeup can batch replies, so keep this signal out of
        // the long-term rate estimate and bound the probe separately.
        if self.run == 0 || now.saturating_sub(self.first_ms) > 2 {
            self.first_ms = now;
            self.run = 0;
        }
        self.run += 1;
        self.run >= 4
    }
}

// Estimate the usual response time independently from the minimum used
// for throughput. A peer with consistently high latency is not stalled.
struct Turnaround {
    mean: u64,
    deviation: u64,
}

impl Turnaround {
    fn update(&mut self, ms: u64) {
        let difference = self.mean.abs_diff(ms);
        self.deviation = self.deviation.saturating_mul(3).saturating_add(difference) / 4;
        self.mean = self.mean.saturating_mul(7).saturating_add(ms) / 8;
    }
}

// A fast train following a gap is different from a sender serializing
// every block slowly. Only compensate the part of a gap that also shows
// up in a request's turnaround. A short gap alone earns nothing.
#[derive(Default)]
struct Jitter {
    last_reply: u64,
    candidate: u64,
    allowance: u64,
    confirmed_at: u64,
}

impl Jitter {
    fn observe(&mut self, now: u64, elapsed: u64, base: u64) -> u64 {
        let gap = now.saturating_sub(self.last_reply);
        self.last_reply = now;
        // Decay in wall time, independent of block rate. Even the maximum
        // allowance expires in ten seconds without another burst.
        let remaining = self
            .allowance
            .saturating_sub(now.saturating_sub(self.confirmed_at) / 100);
        let previous = self.candidate;
        self.candidate = if (20..=350).contains(&gap) && elapsed < 350 {
            elapsed.saturating_sub(base).min(gap).min(100)
        } else {
            0
        };
        if previous >= 20 && gap < previous / 2 && previous > remaining {
            self.allowance = previous;
            self.confirmed_at = now;
            previous
        } else {
            remaining
        }
    }
}

impl Window {
    pub(super) fn backup_delay(&self, large: bool) -> u64 {
        let floor = if large { 750 } else { super::ENDGAME_DELAY_MS };
        let Some(t) = &self.turnaround else {
            return floor;
        };
        let slack = t.deviation.saturating_mul(4).max(50);
        t.mean.saturating_add(slack).max(floor)
    }

    // Short tails (notably one per small v2 file) may never deliver a
    // full block. Accumulate useful bytes only, with a byte-weighted
    // turnaround for each 16 KiB credit. Carry any remainder exactly.
    pub(super) fn accepted(&mut self, now: u64, elapsed: u64, len: u32, full: bool) {
        debug_assert!((1..=BLOCK_SIZE).contains(&len));
        match &mut self.turnaround {
            Some(t) => t.update(elapsed),
            None => {
                self.turnaround = Some(Turnaround {
                    mean: elapsed,
                    deviation: elapsed / 2,
                })
            }
        }
        if len == BLOCK_SIZE {
            self.delivered(now, elapsed, full);
            return;
        }
        self.startup.run = 0;
        let take = len.min(BLOCK_SIZE - self.short_bytes);
        self.short_time += u128::from(elapsed) * u128::from(take);
        self.short_bytes += take;
        if self.short_bytes == BLOCK_SIZE {
            let mean = (self.short_time / u128::from(BLOCK_SIZE)) as u64;
            self.short_bytes = len - take;
            self.short_time = u128::from(elapsed) * u128::from(self.short_bytes);
            self.delivered(now, mean, false);
        }
    }

    pub(super) fn slots(&self) -> usize {
        WINDOW + self.extra
    }

    pub(super) fn responsive(&self) -> bool {
        self.baseline_ms.is_some()
            && self
                .turnaround
                .as_ref()
                .is_some_and(|t| t.mean <= super::ENDGAME_DELAY_MS)
    }

    pub(super) fn run_blocks(&self) -> usize {
        if self.run_blocks == 0 {
            WINDOW
        } else {
            self.run_blocks
        }
    }

    pub(super) fn end_startup(&mut self) {
        self.startup.seen = STARTUP_CREDITS;
    }

    pub(super) fn limit(&mut self, n: usize) {
        if n < self.slots() {
            self.end_startup();
            self.extra = n.saturating_sub(WINDOW);
        }
    }

    fn delivered(&mut self, now: u64, elapsed: u64, full: bool) {
        if self.baseline_ms.is_none() {
            self.sample_start = now;
        }
        let base = self.baseline_ms.map_or(elapsed, |old| old.min(elapsed));
        self.baseline_ms = Some(base);
        // A single ~16 ms scheduler tick can batch many full blocks.
        // Allow one minimum sampling interval before treating it as
        // growing queue delay, including on short links.
        const MIN_SAMPLE_MS: u64 = 20;
        let margin = (base / 8).max(MIN_SAMPLE_MS);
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
        // Keep the route-change detector independent of temporary jitter.
        let horizon = horizon.saturating_add(self.jitter.observe(now, elapsed, base));
        // Count complete intervals between responses. Counting several
        // responses in one millisecond as a rate sample would amplify bursts.
        let span = now.saturating_sub(self.sample_start);
        if span >= base.clamp(MIN_SAMPLE_MS, 100) {
            // Rate × turnaround, in blocks. Keep the better of two recent
            // samples to tolerate the idle gap between short request trains.
            self.run_blocks = (self.replies.saturating_mul(250) / span).clamp(1, 256) as usize;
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
        // old window. Probe up to twice the estimate while delay stays low.
        // On a confirmed fast start, at most one extra initial window can
        // be earned per reply. The peer and group limits still apply.
        let mut probe = (target * 2).clamp(BASE_REQUESTS, MAX_REQUESTS);
        let step = if self.startup.rapid(now, elapsed, base, full) {
            probe = probe.max(STARTUP_LIMIT);
            let room = STARTUP_LIMIT.saturating_sub(self.slots());
            room.clamp(1, WINDOW + 1)
        } else {
            1
        };
        if elapsed > base.saturating_add(180).max(350)
            || self.slots() > probe
            || (elapsed > horizon && self.slots() > target)
        {
            self.extra = self.extra.saturating_sub(1);
        } else if elapsed <= horizon && elapsed < 500 && self.slots() < probe {
            self.extra += step.min(probe - self.slots());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_credits_preserve_exact_remainders_and_weight_latency_by_bytes() {
        let mut w = Window::default();
        w.accepted(100, 100, BLOCK_SIZE / 4, true);
        assert_eq!(w.slots(), WINDOW);
        w.accepted(200, 200, BLOCK_SIZE - 1, true);
        assert_eq!(w.baseline_ms, Some(175));
        assert_eq!(w.slots(), WINDOW + 1);
        assert_eq!(w.short_bytes, BLOCK_SIZE / 4 - 1);
        w.accepted(300, 100, BLOCK_SIZE * 3 / 4, true);
        assert_eq!(w.slots(), WINDOW + 1);
        w.accepted(301, 100, 1, true);
        assert_eq!(w.slots(), WINDOW + 2);
        assert_eq!((w.short_bytes, w.short_time), (0, 0));
    }

    #[test]
    fn slow_and_fast_streams_with_the_same_latency_earn_different_limits() {
        let mut fast = Window::default();
        let mut slow = Window::default();
        for ms in 0..600 {
            // At 200 ms, eight full blocks/ms need at least 1600 slots.
            for _ in 0..8 {
                fast.delivered(ms, 200, true);
            }
            if ms % 2 == 0 {
                slow.delivered(ms, 200, true);
            }
        }
        assert_eq!(fast.slots(), MAX_REQUESTS);
        assert!((100..=230).contains(&slow.slots()));
        for ms in 600..2800 {
            fast.delivered(ms, 400, true);
        }
        assert_eq!(fast.slots(), WINDOW);
    }

    #[test]
    fn stale_latency_floor_recovers_but_a_single_spike_cannot_raise_it() {
        let mut w = Window::default();
        w.delivered(0, 1, true);
        w.delivered(400, 400, true);
        assert_eq!(w.baseline_ms, Some(1));
        for n in 1..=35 {
            w.delivered(400 + n * 200, 200, true);
        }
        assert_eq!(w.baseline_ms, Some(200));
        for i in 1..=300 {
            for _ in 0..8 {
                w.delivered(7400 + i, 200, true);
            }
        }
        assert!(w.slots() > 1600);
        // A later shorter observation immediately lowers the baseline.
        w.delivered(7701, 10, true);
        assert_eq!(w.baseline_ms, Some(10));
    }

    #[test]
    fn startup_needs_full_blocks_and_a_continuously_refilled_window() {
        let mut w = Window::default();
        for _ in 0..3 {
            w.accepted(100, 100, BLOCK_SIZE, true);
        }
        w.accepted(100, 100, BLOCK_SIZE, false);
        for _ in 0..3 {
            w.accepted(100, 100, BLOCK_SIZE, true);
        }
        w.accepted(100, 100, BLOCK_SIZE / 2, true);
        w.accepted(100, 100, BLOCK_SIZE / 2, true);
        for _ in 0..3 {
            w.accepted(100, 100, BLOCK_SIZE, true);
        }
        assert_eq!(w.slots(), WINDOW + 11);
        w.accepted(100, 100, BLOCK_SIZE, true);
        assert_eq!(w.slots(), WINDOW + 12 + WINDOW);

        // A 5 ms increase ends the bonus even inside the normal margin.
        // Another dense train cannot bring it back on this pipeline.
        let before = w.slots();
        w.accepted(105, 105, BLOCK_SIZE, true);
        for _ in 0..8 {
            w.accepted(106, 100, BLOCK_SIZE, true);
        }
        assert_eq!(w.slots(), before + 9);
        w.accepted(506, 400, BLOCK_SIZE, true);
        assert_eq!(w.slots(), before + 8);
    }

    #[test]
    fn a_coalesced_burst_cannot_immediately_open_the_whole_window() {
        let mut w = Window::default();
        for _ in 0..STARTUP_CREDITS {
            w.accepted(100, 100, BLOCK_SIZE, true);
            assert!(w.slots() <= STARTUP_LIMIT);
        }
        assert_eq!(w.slots(), STARTUP_LIMIT);
        // No subsequent rate sample. The usual probe drains the excess.
        w.accepted(100, 100, BLOCK_SIZE, true);
        assert_eq!(w.slots(), STARTUP_LIMIT - 1);
    }

    const MS: u64 = 1_000_000;

    fn busy_ns(mbps: u64, delay_ms: impl Fn(u64) -> u64, delivery: impl Fn(u64) -> u64) -> u64 {
        // 16 KiB serialization at a fixed rate, one sender. Delayed
        // delivery can bunch up a train of replies but cannot reorder it.
        let block_ns = 131_072_000 / mbps;
        let mut w = Window::default();
        let mut pending = std::collections::VecDeque::new();
        let mut now = 0;
        let mut free = 0;
        let mut arrival = 0;
        let mut delivered = 0;
        while now < 18_000 * MS {
            let delay = delay_ms(now);
            while pending.len() < w.slots() {
                free = free.max(now + delay * MS) + block_ns;
                arrival = arrival.max(delivery(free));
                pending.push_back((now / MS, arrival));
            }
            let (sent, due) = pending.pop_front().unwrap();
            now = due;
            let full = pending.len() + 1 == w.slots();
            w.delivered(now / MS, now / MS - sent, full);
            if (15_000 * MS..18_000 * MS).contains(&now) {
                delivered += block_ns;
            }
        }
        delivered
    }

    #[test]
    fn a_recurring_short_period_of_low_latency_cannot_starve_the_next_train() {
        // Every two seconds the delay briefly drops by 60 ms. The route
        // never spends five continuous seconds above the old minimum.
        for (rate, base) in [(35, 120), (100, 70), (1000, 100)] {
            let delay = |now| base + if now / MS % 2000 < 120 { 0 } else { 60 };
            let busy = busy_ns(rate, delay, |t| t);
            assert!(busy > 2400 * MS, "{rate} Mbit/s busy {} ms", busy / MS);
        }
    }

    #[test]
    fn jitter_needs_a_burst_and_expires_without_continued_evidence() {
        let mut j = Jitter::default();
        for n in 1..=12 {
            assert_eq!(j.observe(n * 50, 180, 100), 0);
        }
        assert_eq!(j.observe(800, 250, 100), 0);
        assert_eq!(j.observe(801, 250, 100), 100);
        assert_eq!(j.observe(5801, 200, 100), 50);
        assert_eq!(j.observe(10801, 200, 100), 0);
        assert_eq!(j.observe(11101, 500, 100), 0);
        assert_eq!(j.observe(11102, 500, 100), 0);
    }

    #[test]
    fn new_route_restores_gigabit_throughput_after_the_old_minimum_expires() {
        for slower_by in [15, 30] {
            let delay = |now| {
                if now < 3_000 * MS {
                    100
                } else {
                    100 + slower_by
                }
            };
            let busy = busy_ns(1000, delay, |t| t);
            assert!(busy > 2_900 * MS, "link busy {} ms of 3000", busy / MS);
        }
    }

    #[test]
    fn coalesced_replies_do_not_starve_a_fast_peer() {
        // Alternate 16 ms of regular delivery with 16 ms of replies
        // delayed by one timer tick. Keep link capacity unchanged.
        let batch = |t| t + (t / (16 * MS) % 2) * 15_625_000;
        for delay in [10, 50, 100, 200] {
            let busy = busy_ns(1000, |_| delay, batch);
            assert!(
                busy > 2_900 * MS,
                "{delay} ms: busy {} ms of 3000",
                busy / MS
            );
        }
    }
}
