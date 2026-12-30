//! Deterministic peer clock. Each piece ends in one full or short block.
use super::*;

const TIMEOUT: u64 = 25_000;

fn plan(n: usize, len: u32) -> Picker {
    let mut p = Picker::new(
        (0..n)
            .map(|i| Some(Piece::new(1, i as u32, len, len).unwrap()))
            .collect(),
    );
    p.update(0, &vec![true; n]);
    p.unchoke(0);
    p
}

fn write(p: &mut Picker, peer: usize, b: Block, now: u64, cancel: Option<usize>) {
    let (ticket, loser) = p.accept_at(peer, b, Some(now)).unwrap();
    assert_eq!(loser, cancel);
    let piece = p.piece_mut(b.index);
    let check = piece.written(ticket).unwrap();
    assert!(piece.checked(check, true));
}

fn receive(p: &mut Picker, n: usize, rtt: u64) -> (u64, usize) {
    let (mut now, mut peak, mut remaining) = (0, 0, n);
    while remaining > 0 {
        let issued: Vec<_> = (0..remaining.min(p.request_budget()))
            .map_while(|_| p.next(0, now, TIMEOUT))
            .collect();
        assert!(!issued.is_empty());
        peak = peak.max(issued.len());
        remaining -= issued.len();
        now += rtt;
        for b in issued {
            write(p, 0, b, now, None);
        }
    }
    (now, peak)
}

#[test]
fn short_replies_earn_bounded_growth_without_inflating_full_reply_stats() {
    for (count, len) in [(1024, BLOCK_SIZE), (2048, BLOCK_SIZE / 2), (2048, 1)] {
        let mut p = plan(count, len);
        let (now, peak) = receive(&mut p, count, 100);
        eprintln!("{count} x {len} bytes: peak {peak}, {now} ms");
        if len == 1 {
            assert_eq!(peak, WINDOW);
            assert_eq!(p.peers[&0].window(), WINDOW);
        } else {
            assert!((BASE_REQUESTS..=MAX_REQUESTS).contains(&peak));
        }
        let full = if len == BLOCK_SIZE { count as u64 } else { 0 };
        assert_eq!(p.totals().full_replies, full);
        assert_eq!(p.totals().reply_time_ms, full * 100);
    }
}

#[test]
fn a_consistent_300_ms_link_is_not_stalled_even_below_one_credit() {
    for len in [BLOCK_SIZE, 1024] {
        let mut p = plan(16, len);
        let (now, _) = receive(&mut p, 8, 300);
        let blocks = fill(&mut p, 0, now);
        p.update(1, &[true; 16]);
        p.unchoke(1);
        assert!(p.next(1, now + 300, TIMEOUT).is_none());
        for b in blocks {
            write(&mut p, 0, b, now + 300, None);
        }
        assert!(!p.has_requests());
    }
}

fn fill(p: &mut Picker, id: usize, now: u64) -> Vec<Block> {
    std::iter::from_fn(|| p.next(id, now, TIMEOUT)).collect()
}

fn tail(n: usize) -> (Picker, u64, Vec<Block>) {
    let count = 1024 + n;
    let mut p = plan(count, BLOCK_SIZE);
    let (now, _) = receive(&mut p, 1024, 100);
    p.request_limit(0, 128);
    let pending = fill(&mut p, 0, now);
    assert_eq!(pending.len(), n.min(128));
    p.update(1, &vec![true; count]);
    p.unchoke(1);
    (p, now, pending)
}

#[test]
fn staged_recovery_cancels_once_and_late_v2_replies_only_drain_receipts() {
    for n in [16, 17, 64, 128] {
        let (mut p, now, pending) = tail(n);
        p.require_replies(0);
        let due = now + if n == 16 { 250 } else { 750 };
        assert!(p.next(1, due - 1, TIMEOUT).is_none());
        let mut remaining = n;
        while remaining != 0 {
            let copies = fill(&mut p, 1, due);
            assert!(!copies.is_empty() && copies.len() <= ENDGAME_BLOCKS);
            if remaining == n && n > ENDGAME_BLOCKS {
                assert_eq!(copies.len(), 1);
            }
            assert_eq!(p.copies, copies.len());
            for b in copies {
                assert!(pending.contains(&b));
                write(&mut p, 1, b, due, Some(0));
                remaining -= 1;
            }
        }
        assert!(!p.has_requests());
        assert_eq!(p.copies, 0);
        assert_eq!(p.peers[&0].retired.len(), n);
        // A cancelled v2 request gets one additional interval for
        // the mandatory terminal response, never another disk write.
        assert!(p.expired(now + TIMEOUT).is_empty());
        assert_eq!(p.expired(now + 2 * TIMEOUT), [0]);
        for b in pending {
            assert!(p.accept(0, b).is_none());
        }
        assert!(p.expired(now + 2 * TIMEOUT).is_empty());
    }
}

#[test]
fn disk_or_buffer_pressure_and_recent_replies_suppress_large_probes() {
    let (mut p, now, pending) = tail(128);
    let due = now + 750;
    p.disk_busy(true);
    assert!(!p.needs_probe_slot(due));
    assert!(p.next(1, due, TIMEOUT).is_none());
    p.disk_busy(false);
    assert!(p.needs_probe_slot(due));
    p.begin_buffer_wait(0, pending[0], due);
    assert!(!p.needs_probe_slot(due));
    assert!(p.next(1, due, TIMEOUT).is_none());
    write(&mut p, 0, pending[0], due + 100, None);
    assert!(p.next(1, due + 800, TIMEOUT).is_none());
    assert!(p.next(1, due + 1000, TIMEOUT).is_some());
}

#[test]
fn only_fresh_work_with_a_free_unchoked_sender_prevents_a_probe() {
    let (mut p, now, _) = tail(129);
    let due = now + 750;
    assert!(!p.needs_probe_slot(due));
    let mut map = vec![true; p.pieces.len()];
    let last = p.ready.first().unwrap().1 as usize;
    map[last] = false;
    p.update(1, &map);
    p.announce(2, last);
    // Source 0 is full. Source 2 has not unchoked yet.
    assert!(p.needs_probe_slot(due));
    p.unchoke(2);
    assert!(!p.needs_probe_slot(due));
    assert!(p.next(1, due, TIMEOUT).is_none());
    p.choke(2);
    assert!(p.needs_probe_slot(due));
    assert!(p.next(1, due, TIMEOUT).is_some());
}

#[test]
fn a_lower_reqq_drains_128_existing_requests_before_refill_and_can_grow_again() {
    let (mut p, now, pending) = tail(256);
    p.request_limit(0, 4);
    for &b in &pending[..125] {
        assert!(p.next(0, now + 100, TIMEOUT).is_none());
        write(&mut p, 0, b, now + 100, None);
    }
    assert_eq!(fill(&mut p, 0, now + 100).len(), 1);
    assert_eq!(p.in_flight(0), 4);
    p.request_limit(0, 128);
    // Rebuild cautiously instead of assuming 128 fast replies.
    assert_eq!(fill(&mut p, 0, now + 100).len(), WINDOW - 4);
    assert_eq!(p.in_flight(0), WINDOW);
}

// Refill on every reply as the session does. Delays overlap, but the
// sender serializes the bytes of a 16 MiB file at a fixed bit rate.
fn rolling(rtt: u64, mbps: u64, reqq: usize, accelerate: bool) -> (u64, u64, usize) {
    const MS: u64 = 1_000_000;
    const BLOCKS: usize = 1024;
    let mut p = plan(BLOCKS, BLOCK_SIZE);
    p.request_limit(0, reqq);
    if !accelerate {
        p.peers.get_mut(&0).unwrap().pipeline.end_startup();
    }
    let mut pending = std::collections::VecDeque::new();
    let (mut now, mut free, mut first_mib, mut peak) = (0, 0, 0, 0);
    for received in 1..=BLOCKS {
        while pending.len() < p.request_budget() {
            let Some(b) = p.next(0, now / MS, TIMEOUT) else {
                break;
            };
            free = free.max(now + rtt * MS) + 131_072_000 / mbps;
            pending.push_back((b, free));
        }
        if received == 1 {
            assert_eq!(pending.len(), WINDOW.min(reqq));
        }
        peak = peak.max(pending.len());
        assert!(peak <= reqq.min(MAX_REQUESTS));
        let (block, arrival) = pending.pop_front().unwrap();
        now = arrival;
        write(&mut p, 0, block, now / MS, None);
        if received == 64 {
            first_mib = now;
        }
    }
    assert!(pending.is_empty() && !p.has_requests());
    (first_mib / MS, now / MS, peak)
}

#[test]
fn a_fast_seed_saves_a_round_trip_without_an_upfront_burst() {
    for delay in [50, 100, 200] {
        let control = rolling(delay, 1000, MAX_REQUESTS, false);
        let fast = rolling(delay, 1000, MAX_REQUESTS, true);
        assert!(fast.0 + delay <= control.0, "{delay} {fast:?} {control:?}");
        assert!(fast.1 + delay <= control.1, "{delay} {fast:?} {control:?}");
        assert_eq!(rolling(delay, 1000, 16, true).2, 16);
        // At 100 Mbit/s the same latency alone never earns a bonus.
        let slow = rolling(delay, 100, MAX_REQUESTS, true);
        assert_eq!(slow, rolling(delay, 100, MAX_REQUESTS, false));
    }
}

#[test]
fn rate_and_buffer_waits_end_fast_start_even_after_immediate_refill() {
    for buffer in [true, false] {
        let mut p = plan(128, BLOCK_SIZE);
        let first = fill(&mut p, 0, 0);
        if buffer {
            p.begin_buffer_wait(0, first[0], 100);
        }
        for (i, b) in first.into_iter().enumerate() {
            write(&mut p, 0, b, 100, None);
            if i == 0 && !buffer {
                let unsent = p.next(0, 100, TIMEOUT).unwrap();
                p.withdraw(0, unsent);
            }
            assert_eq!(fill(&mut p, 0, 100).len(), 2);
        }
        assert_eq!(p.in_flight(0), 2 * WINDOW);
    }
}

#[test]
fn four_disjoint_sources_keep_independent_credits_and_the_shared_budget() {
    let mut p = plan(512, BLOCK_SIZE);
    for id in 0..4 {
        let mut have = [false; 512];
        have[id * 128..(id + 1) * 128].fill(true);
        p.update(id, &have);
        p.unchoke(id);
    }
    p.request_limit(2, 4);
    let first: Vec<_> = (0..4).map(|id| fill(&mut p, id, 0)).collect();
    for (id, issued) in first.iter().enumerate() {
        assert_eq!(issued.len(), if id == 2 { 4 } else { WINDOW });
        assert!(issued.iter().all(|b| b.index as usize / 128 == id));
    }
    for &b in &first[0] {
        write(&mut p, 0, b, 100, None);
        while p.outstanding < p.request_budget() {
            if p.next(0, 100, TIMEOUT).is_none() {
                break;
            }
        }
    }
    assert!(p.in_flight(0) > 2 * WINDOW);
    assert_eq!(p.outstanding, BASE_REQUESTS);
    // A slower peer still gets its replacement. The fourth remains silent.
    write(&mut p, 1, first[1][0], 150, None);
    assert!(p.outstanding < p.request_budget());
    assert!(p.next(1, 150, TIMEOUT).is_some());
    assert_eq!(p.peers[&1].window(), WINDOW + 1);
    assert!(p.next(2, 150, TIMEOUT).is_none());
    assert_eq!(p.peers[&3].window(), WINDOW);
    p.choke(0);
    p.unchoke(0);
    assert_eq!(p.peers[&0].window(), WINDOW);
    assert!(p.accept_at(0, first[0][0], Some(160)).is_none());
}
