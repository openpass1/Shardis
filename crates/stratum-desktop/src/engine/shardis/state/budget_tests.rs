use super::*;

#[test]
fn switching_between_caps_cannot_issue_a_new_block_each_time() {
    let limits = Arc::new(Limits::default());
    let a = State::new(Scope::Loopback, limits.clone(), u64::from(BLOCK_SIZE));
    let b = State::new(Scope::Loopback, limits.clone(), u64::from(BLOCK_SIZE));
    limits.record_reservations();
    for i in 0..100 {
        limits.set(NonZeroU32::new((16 + i % 2) * 1024), None);
        let state = if i % 2 == 0 { &a } else { &b };
        state.try_reserve_request(BLOCK_SIZE);
    }
    let [grants, _] = limits.take_reservations();
    let elapsed = grants.last().unwrap().0 - grants[0].0;
    println!("100 cap changes, blocks admitted={}", grants.len());
    let bytes_after_first = (grants.len() - 1) as u64 * u64::from(BLOCK_SIZE);
    assert!(u128::from(bytes_after_first) * 1_000_000_000 <= elapsed.as_nanos() * 17 * 1024);
}

#[test]
fn unlimited_checks_and_stop_do_not_wait_for_the_shared_download_mutex() {
    let limits = Arc::new(Limits::default());
    let job = State::new(Scope::Loopback, limits.clone(), u64::from(BLOCK_SIZE));
    let (send, receive) = std::sync::mpsc::channel();
    let guard = limits.down.lock().unwrap();
    let worker = thread::spawn(move || {
        assert!(job.can_request());
        assert!(job.request_schedule().is_none());
        assert!(job.try_reserve_request(BLOCK_SIZE));
        job.stop.store(true, Ordering::Release);
        assert!(!job.try_reserve_request(BLOCK_SIZE));
        send.send(()).unwrap();
    });
    let result = receive.recv_timeout(Duration::from_secs(3));
    drop(guard);
    worker.join().unwrap();
    result.expect("an unlimited job waited for the rate mutex");
}

#[test]
fn enabling_a_limit_between_five_hints_and_the_grants_charges_only_once() {
    use std::sync::Barrier;

    let limits = Arc::new(Limits::default());
    let jobs: Vec<_> = (0..5)
        .map(|_| State::new(Scope::Loopback, limits.clone(), u64::from(BLOCK_SIZE)))
        .collect();
    limits.record_reservations();
    let ready = &Barrier::new(jobs.len() + 1);
    let resume = &Barrier::new(jobs.len() + 1);
    let grants = thread::scope(|scope| {
        let workers: Vec<_> = jobs
            .iter()
            .map(|job| {
                scope.spawn(move || {
                    let unlimited = job.request_schedule().is_none();
                    ready.wait();
                    resume.wait();
                    assert!(unlimited);
                    job.try_reserve_request(BLOCK_SIZE)
                })
            })
            .collect();
        ready.wait();
        limits.set(NonZeroU32::new(1024), None);
        resume.wait();
        workers
            .into_iter()
            .map(|worker| usize::from(worker.join().unwrap()))
            .sum::<usize>()
    });
    assert_eq!(grants, 1);
    assert!(jobs.iter().all(|job| job.request_schedule().is_some()));
    limits.set(None, None);
    jobs[0].stop.store(true, Ordering::Release);
    assert!(!jobs[0].try_reserve_request(BLOCK_SIZE));
    for job in &jobs[1..] {
        assert!(job.request_schedule().is_none());
        assert!(job.try_reserve_request(BLOCK_SIZE));
    }
    limits.set(NonZeroU32::new(1024), None);
    assert!(!jobs[0].try_reserve_request(BLOCK_SIZE));
    assert!(jobs[1].try_reserve_request(17));
    let [trace, _] = limits.take_reservations();
    assert_eq!(trace.len(), 2);
    assert_eq!((trace[0].1, trace[1].1), (BLOCK_SIZE, 17));
}

fn charged(bytes: u32, rate: u32) -> (Budget, Instant) {
    let mut budget = Budget::default();
    budget.set(NonZeroU32::new(rate), Instant::now());
    budget.charge(bytes);
    let start = budget.debt.as_ref().unwrap().since;
    (budget, start)
}

#[test]
fn only_the_unpaid_part_of_a_block_changes_speed() {
    let (mut budget, start) = charged(BLOCK_SIZE, BLOCK_SIZE);
    let after = |us| start + Duration::from_micros(us);
    assert_eq!(budget.deadline(), Some(after(1_000_000)));
    // 4 KiB paid in 250 ms, 12 KiB left at 64 KiB/s.
    budget.set(NonZeroU32::new(64 * 1024), after(250_000));
    assert_eq!(budget.deadline(), Some(after(437_500)));
    // Another 8 KiB paid in 125 ms. Only 4 KiB remain.
    budget.set(NonZeroU32::new(16 * 1024), after(375_000));
    assert_eq!(budget.deadline(), Some(after(625_000)));
    budget.set(NonZeroU32::new(16 * 1024), after(400_000));
    assert_eq!(budget.deadline(), Some(after(625_000)));
    budget.set(NonZeroU32::new(1), after(625_000));
    assert_eq!(budget.deadline(), None);
}

#[test]
fn repeated_rate_changes_do_not_accumulate_rounding_error() {
    let (mut budget, start) = charged(BLOCK_SIZE, BLOCK_SIZE);
    // Switch between the lowest and highest download settings. The fast
    // deadline rounds up, but each change must use the original balance.
    for _ in 0..1000 {
        budget.set(NonZeroU32::new(4_194_303 * 1024), start);
        assert_eq!(budget.deadline(), Some(start + Duration::from_nanos(3815)));
        budget.set(NonZeroU32::new(BLOCK_SIZE), start);
        assert_eq!(budget.deadline(), Some(start + Duration::from_secs(1)));
    }
}

#[test]
fn unlimited_clears_a_partial_block_and_cannot_leave_a_stale_deadline() {
    let (mut budget, start) = charged(37, 10);
    let now = start + Duration::from_millis(300);
    budget.set(None, now);
    assert!(budget.wait().is_zero());
    budget.charge(BLOCK_SIZE);
    budget.set(NonZeroU32::new(1), now);
    assert_eq!(budget.deadline(), None);
}

#[test]
fn a_large_change_after_idle_cannot_resurrect_an_old_charge() {
    let (mut budget, start) = charged(BLOCK_SIZE, u32::MAX);
    budget.set(NonZeroU32::new(1), start + Duration::from_secs(3600));
    assert_eq!(budget.deadline(), None);
}
