use super::*;

fn plan(n: u32, blocks: u32) -> Picker {
    let len = blocks * BLOCK_SIZE;
    Picker::new(
        (0..n)
            .map(|i| Some(Piece::new(1, i, len, len).unwrap()))
            .collect(),
    )
}

fn store(p: &mut Picker, id: usize, b: Block, now: u64) -> Option<usize> {
    let (ticket, cancel) = p.accept_at(id, b, Some(now)).unwrap();
    let piece = p.piece_mut(b.index);
    if let Some(check) = piece.written(ticket) {
        assert!(piece.checked(check, true));
    }
    cancel
}

#[test]
fn adjacent_runs_follow_measured_delivery_rate() {
    fn run(rate: u64) -> usize {
        let mut p = plan(64, 1);
        for id in 0..2 {
            p.update(id, &[true; 64]);
            p.unchoke(id);
        }
        let peer = p.peers.get_mut(&0).unwrap();
        for _ in 0..rate {
            peer.pipeline.accepted(0, 100, BLOCK_SIZE, true);
        }
        peer.pipeline.accepted(100, 100, BLOCK_SIZE, true);
        let mut adjacent = 0;
        for i in 0..WINDOW {
            let b = p.next(0, 100, 5000).unwrap();
            if b.index != i as u32 {
                break;
            }
            adjacent += 1;
        }
        adjacent
    }
    assert_eq!(run(1), 2);
    assert_eq!(run(4), WINDOW);
}

#[test]
fn equal_rarity_prefers_completed_writes_over_reservations() {
    let mut p = plan(3, 5);
    for id in 0..2 {
        p.update(id, &[true; 3]);
        p.unchoke(id);
    }
    let a = p.next(0, 0, 5000).unwrap();
    let b = p.next(1, 0, 5000).unwrap();
    assert_ne!(a.index, b.index);
    for _ in 0..3 {
        p.next(0, 0, 5000).unwrap();
    }
    store(&mut p, 1, b, 5);
    p.disconnect(1);
    assert_eq!(p.next(0, 10, 5000).unwrap().index, b.index);
}

#[test]
fn authorized_files_then_edges_then_rarity_then_suggestions() {
    let mut p = plan(5, 1);
    p.prioritize(vec![3, 1, 0, 0, 2]);
    p.update(0, &[true; 5]);
    p.unchoke(0);
    p.announce(1, 2);
    p.suggest(0, 2);
    let order: Vec<_> = (0..5).map(|_| p.next(0, 0, 5000).unwrap().index).collect();
    assert_eq!(order, [3, 2, 1, 4, 0]);
}

#[test]
fn one_stalled_tail_can_race_fresh_work_only_after_a_prompt_delivery() {
    let mut p = plan(12, 2);
    p.update(0, &[true; 12]);
    p.unchoke(0);
    p.require_replies(0);
    let first = p.next(0, 0, 5000).unwrap();
    let late = p.next(0, 0, 5000).unwrap();
    store(&mut p, 0, first, 20);
    p.update(1, &[true; 12]);
    p.unchoke(1);
    let fresh = p.next(1, 800, 5000).unwrap();
    assert_ne!(fresh.index, late.index);
    store(&mut p, 1, fresh, 810);
    p.disk_busy(true);
    assert_ne!(p.next(1, 810, 5000).unwrap(), late);
    p.disk_busy(false);
    assert_eq!(p.next(1, 810, 5000), Some(late));
    assert_ne!(p.next(1, 810, 5000).unwrap().index, late.index);
    assert_eq!(p.copies, 1);
    assert_eq!(store(&mut p, 1, late, 820), Some(0));
    assert!(p.piece(late.index).verified());
    assert!(p.accept(0, late).is_none());
    assert_eq!(p.copies, 0);
}

#[test]
fn a_tail_cannot_preempt_preferred_files_or_recruit_a_slow_peer() {
    for (priority, delay) in [(0, 20), (3, 500)] {
        let mut p = plan(4, 2);
        p.prioritize(vec![3, priority, priority, priority]);
        p.update(0, &[true, false, false, false]);
        p.unchoke(0);
        let first = p.next(0, 0, 5000).unwrap();
        let late = p.next(0, 0, 5000).unwrap();
        store(&mut p, 0, first, 20);
        p.update(1, &[true; 4]);
        p.unchoke(1);
        let fresh = p.next(1, 800, 5000).unwrap();
        store(&mut p, 1, fresh, 800 + delay);
        assert_ne!(p.next(1, 800 + delay, 5000), Some(late));
        assert_eq!(p.copies, 0);
    }
}

#[test]
fn allowed_fast_is_not_a_have_and_rejection_revokes_the_exception() {
    let mut p = plan(3, 2);
    p.allow_fast(0, 2);
    p.suggest(0, 1);
    p.announce(0, 0);
    assert!(p.next(0, 0, 5000).is_none());
    p.announce(0, 2);
    let allowed = p.next(0, 0, 5000).unwrap();
    assert_eq!(allowed.index, 2);
    p.choke(0);
    assert_eq!(p.in_flight(0), 1);
    assert!(p.reject(0, allowed));
    assert!(p.next(0, 0, 5000).is_none());
    p.announce(0, 1);
    p.unchoke(0);
    assert_eq!(p.next(0, 0, 5000).unwrap().index, 1);
}
