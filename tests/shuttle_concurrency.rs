//! Shuttle deterministic-concurrency scenarios over the actual PACE
//! public API. This suite only exists in Shuttle mode:
//!
//! ```sh
//! cargo test --features shuttle --test shuttle_concurrency
//! ```
//!
//! The `shuttle` feature swaps the crate-internal synchronization
//! adapter (`src/sync_adapter.rs`) to Shuttle primitives, so the
//! engine's own mutexes, RwLocks, Condvars, atomics, worker threads,
//! TLS, and park/unpark paths are scheduler-controlled. Running this
//! file without the feature (or running the whole suite with it) is
//! not a supported configuration: the library would mix `std` test
//! threads with Shuttle primitives.
//!
//! Budgets (all failures are loud, never retries):
//! `PACE_SHUTTLE_ITERATIONS` schedules per scenario (default 32;
//! deep gate 512), `PACE_SHUTTLE_MAX_STEPS` scheduler steps per
//! execution (default 1,000,000, shuttle `FailAfter`). Poll loops in
//! scenarios are bounded by construction. A failing schedule plus
//! seed are printed by Shuttle; replay one scenario with
//! `PACE_SHUTTLE_REPLAY=<schedule>` (works for both randomized and
//! PCT runs) or pin a seed with `SHUTTLE_RANDOM_SEED`.
//!
//! Known fidelity limits of Shuttle mode (see
//! `docs/engineering/status.md`): RwLock downgrade is emulated as
//! drop-then-reacquire, `JoinHandle::is_finished` is always true,
//! same-task recursive read acquisition is rejected, and panics
//! caught with `catch_unwind` inside a task are reported as task
//! failures, so panic-path behavior stays covered by the native
//! and Miri suites only. Opposite-order cross-thread nesting is
//! outside the PACE contract and deliberately not asserted here.

#![cfg(feature = "shuttle")]

use pace::{Config, Error, Handle, RequestId, RequestStatus, SharedPace, SharedWriteLease};
use shuttle::scheduler::{PctScheduler, RandomScheduler};
use shuttle::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use shuttle::sync::{Arc, Barrier, Mutex};
use shuttle::thread;
use shuttle::{Config as ShuttleConfig, MaxSteps, Runner};

fn env_budget(name: &str, default: usize) -> usize {
    match std::env::var(name) {
        Ok(raw) => {
            let value: usize = raw
                .parse()
                .unwrap_or_else(|_| panic!("invalid {name}={raw:?}: not a usize"));
            assert!(value >= 1, "{name}={value} must be >= 1");
            value
        }
        Err(_) => default,
    }
}

fn iterations() -> usize {
    env_budget("PACE_SHUTTLE_ITERATIONS", 32)
}

fn max_steps() -> usize {
    env_budget("PACE_SHUTTLE_MAX_STEPS", 1_000_000)
}

#[derive(Clone, Copy)]
enum SchedulerKind {
    Random,
    Pct(usize),
}

/// Unified runner: randomized and PCT executions share the step
/// budget configuration, and both honor `PACE_SHUTTLE_REPLAY`.
fn run_scenario(f: fn(), kind: SchedulerKind) {
    if let Ok(schedule) = std::env::var("PACE_SHUTTLE_REPLAY") {
        shuttle::replay(f, &schedule);
        return;
    }
    let mut config = ShuttleConfig::new();
    config.max_steps = MaxSteps::FailAfter(max_steps());
    match kind {
        SchedulerKind::Random => {
            let runner = Runner::new(RandomScheduler::new(iterations()), config);
            runner.run(f);
        }
        SchedulerKind::Pct(depth) => {
            let runner = Runner::new(PctScheduler::new(depth, iterations()), config);
            runner.run(f);
        }
    }
}

// Shuttle executions share process-global state (panic hook and
// execution state), so scenarios serialize within this binary.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn make_pace(bytes: usize, page_size: usize) -> Arc<SharedPace> {
    Arc::new(SharedPace::new(Config::new(bytes).with_page_size(page_size).with_workers(2)).unwrap())
}

fn close_all(pace: &SharedPace) {
    for _ in 0..20_000 {
        match pace.close_poll() {
            Ok(()) => return,
            Err(Error::IncompleteClose) => thread::yield_now(),
            Err(e) => panic!("close_poll failed: {e:?}"),
        }
    }
    panic!("close_poll did not complete within 20000 yields");
}

fn assert_conservation(pace: &SharedPace) {
    let s = pace.stats();
    assert_eq!(
        s.available + s.credits + s.reserved + s.charged,
        s.limit,
        "ledger conservation U+C+R+A=L violated: {s:?}"
    );
    assert!(s.charged <= s.limit);
}

/// Cooperative accept loop for a deferred write: drives pending
/// work and retries the non-blocking accept until it lands.
fn accept_write_blocking(
    pace: &SharedPace,
    req: RequestId,
    h: Handle<u64>,
) -> SharedWriteLease<'_, u64> {
    for _ in 0..20_000 {
        pace.help_pending(8);
        match pace.try_accept_write(req, h) {
            Ok(lease) => return lease,
            Err(_) => thread::yield_now(),
        }
    }
    panic!("deferred write was never accepted");
}

/// Concurrent read/write: write exclusivity must hold under every
/// interleaving, and no update may be lost.
fn exclusivity_scenario() {
    let pace = make_pace(256 * 1024, 512);
    let counter = pace.insert(0i64).unwrap();
    let active_writers = Arc::new(AtomicUsize::new(0));
    let active_readers = Arc::new(AtomicUsize::new(0));

    let mut handles = Vec::new();
    for _ in 0..2 {
        let pace = pace.clone();
        let active_writers = active_writers.clone();
        let active_readers = active_readers.clone();
        handles.push(thread::spawn(move || {
            for _ in 0..5 {
                pace.with_write_unpin(counter, |v| {
                    assert_eq!(
                        active_writers.fetch_add(1, Ordering::SeqCst),
                        0,
                        "two writers inside the lease concurrently"
                    );
                    assert_eq!(
                        active_readers.load(Ordering::SeqCst),
                        0,
                        "reader inside the lease during a write"
                    );
                    *v += 1;
                    thread::yield_now();
                    thread::yield_now();
                    active_writers.fetch_sub(1, Ordering::SeqCst);
                })
                .unwrap();
            }
        }));
    }
    for _ in 0..2 {
        let pace = pace.clone();
        let active_writers = active_writers.clone();
        let active_readers = active_readers.clone();
        handles.push(thread::spawn(move || {
            for _ in 0..5 {
                pace.with_read(counter, |v| {
                    active_readers.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(
                        active_writers.load(Ordering::SeqCst),
                        0,
                        "writer inside the lease during a read"
                    );
                    let _ = *v;
                    thread::yield_now();
                    thread::yield_now();
                    active_readers.fetch_sub(1, Ordering::SeqCst);
                })
                .unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(pace.with_read(counter, |v| *v).unwrap(), 10);
    assert_conservation(&pace);
    close_all(&pace);
}

#[test]
fn shuttle_concurrent_read_write_exclusivity() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(exclusivity_scenario, SchedulerKind::Random);
}

#[test]
fn shuttle_concurrent_read_write_exclusivity_pct() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(exclusivity_scenario, SchedulerKind::Pct(2));
}

/// Deferred grant + cancellation: a required-success dependent of a
/// canceled request must cascade-cancel without ever being
/// accepted, and a hard dependency cycle must be rejected.
fn deferred_cancel_scenario() {
    let pace = make_pace(256 * 1024, 512);
    let h = pace.insert(1u64).unwrap();
    let w = pace.submit_write(h).unwrap();
    let r = pace.submit_read_after(h, w, true).unwrap();

    let pace2 = pace.clone();
    let poller = thread::spawn(move || {
        let mut saw_accepted = false;
        for _ in 0..10_000 {
            match pace2.poll_request(r) {
                Ok(RequestStatus::Accepted) => saw_accepted = true,
                Ok(RequestStatus::Canceled) => {
                    assert!(!saw_accepted, "dependent was accepted despite cancel");
                    return;
                }
                Ok(status) if status.is_terminal() => {
                    panic!("dependent reached unexpected terminal state: {status:?}")
                }
                Ok(_) => thread::yield_now(),
                Err(e) => panic!("poll_request failed: {e:?}"),
            }
        }
        panic!("dependent never cascade-canceled");
    });
    pace.cancel_request(w).unwrap();
    poller.join().unwrap();
    assert_eq!(pace.poll_request(w).unwrap(), RequestStatus::Canceled);

    let w3 = pace.submit_write(h).unwrap();
    let w4 = pace.submit_write(h).unwrap();
    pace.add_request_dependency(w3, w4, true).unwrap();
    assert_eq!(
        pace.add_request_dependency(w4, w3, true),
        Err(Error::CycleDetected)
    );
    close_all(&pace);
}

#[test]
fn shuttle_deferred_grant_and_cancellation() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(deferred_cancel_scenario, SchedulerKind::Random);
}

#[test]
fn shuttle_deferred_grant_and_cancellation_pct() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(deferred_cancel_scenario, SchedulerKind::Pct(3));
}

/// Acceptance race: an accepter and a canceller are released from
/// one barrier onto the same deferred write. Exactly one wins;
/// the terminal status must match the winner.
fn acceptance_race_scenario() {
    let pace = make_pace(256 * 1024, 512);
    let h = pace.insert(7u64).unwrap();
    let req = pace.submit_write(h).unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let accepted_ok = Arc::new(AtomicBool::new(false));
    let cancel_ok = Arc::new(AtomicBool::new(false));

    let pace_a = pace.clone();
    let barrier_a = barrier.clone();
    let accepted_a = accepted_ok.clone();
    let accepter = thread::spawn(move || {
        barrier_a.wait();
        for _ in 0..20_000 {
            pace_a.help_pending(4);
            match pace_a.try_accept_write(req, h) {
                Ok(lease) => {
                    accepted_a.store(true, Ordering::SeqCst);
                    drop(lease);
                    return;
                }
                Err(_) => {
                    if matches!(pace_a.poll_request(req), Ok(s) if s.is_terminal()) {
                        return;
                    }
                    thread::yield_now();
                }
            }
        }
        panic!("accepter loop exhausted");
    });

    let pace_c = pace.clone();
    let cancel_c = cancel_ok.clone();
    let barrier_c = barrier.clone();
    let canceller = thread::spawn(move || {
        barrier_c.wait();
        if pace_c.cancel_request(req).is_ok() {
            cancel_c.store(true, Ordering::SeqCst);
        }
    });

    accepter.join().unwrap();
    canceller.join().unwrap();
    let status = pace.poll_request(req).unwrap();
    let a = accepted_ok.load(Ordering::SeqCst);
    let c = cancel_ok.load(Ordering::SeqCst);
    assert_ne!(a, c, "exactly one of accept/cancel must win (a={a} c={c})");
    if a {
        assert!(
            matches!(status, RequestStatus::Committed(Ok(()))),
            "accepted request must commit, got {status:?}"
        );
    } else {
        assert_eq!(status, RequestStatus::Canceled);
    }
    assert_conservation(&pace);
    close_all(&pace);
}

#[test]
fn shuttle_acceptance_vs_cancellation_race() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(acceptance_race_scenario, SchedulerKind::Random);
}

/// Dependency completion through real acceptance: accepting and
/// committing the predecessor must make the dependent acceptable.
fn dependency_completion_scenario() {
    let pace = make_pace(256 * 1024, 512);
    let h = pace.insert(11u64).unwrap();
    let w = pace.submit_write(h).unwrap();
    let r = pace.submit_read_after(h, w, true).unwrap();

    let pace2 = pace.clone();
    let accepter = thread::spawn(move || {
        let lease = accept_write_blocking(&pace2, w, h);
        drop(lease);
    });
    accepter.join().unwrap();
    assert!(matches!(
        pace.poll_request(w).unwrap(),
        RequestStatus::Committed(Ok(()))
    ));

    let mut read_ok = false;
    for _ in 0..20_000 {
        pace.help_pending(8);
        match pace.try_accept_read(r, h) {
            Ok(lease) => {
                read_ok = true;
                drop(lease);
                break;
            }
            Err(_) => thread::yield_now(),
        }
    }
    assert!(
        read_ok,
        "dependent was never acceptable after predecessor committed"
    );
    close_all(&pace);
}

#[test]
fn shuttle_dependency_completion_via_acceptance() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(dependency_completion_scenario, SchedulerKind::Random);
}

/// Resource reservation under contention with inline payloads:
/// the ledger must never be exceeded, and a checker thread
/// observes coherent conservation snapshots while inserters run.
fn reservation_scenario() {
    let pace = make_pace(32 * 1024, 512);
    let charged_before = pace.stats().charged;
    let snapshots = Arc::new(AtomicUsize::new(0));

    let checker_pace = pace.clone();
    let checker_snaps = snapshots.clone();
    let checker = thread::spawn(move || {
        for _ in 0..40 {
            let s = checker_pace.stats();
            assert_eq!(
                s.available + s.credits + s.reserved + s.charged,
                s.limit,
                "conservation violated mid-flight: {s:?}"
            );
            assert!(s.charged <= s.limit);
            checker_snaps.fetch_add(1, Ordering::SeqCst);
            thread::yield_now();
        }
    });

    let mut handles = Vec::new();
    for _ in 0..3 {
        let pace = pace.clone();
        handles.push(thread::spawn(move || {
            let mut mine = Vec::new();
            for _ in 0..10 {
                match pace.insert_movable([7u8; 1024]) {
                    Ok(h) => mine.push(h),
                    Err(_) => break,
                }
            }
            mine
        }));
    }
    let mut successes = 0usize;
    let mut all = Vec::new();
    for h in handles {
        let mine = h.join().unwrap();
        successes += mine.len();
        all.extend(mine);
    }
    checker.join().unwrap();
    assert_eq!(snapshots.load(Ordering::SeqCst), 40);
    assert!(
        successes >= 8,
        "expected several successes, got {successes}"
    );
    assert!(successes <= 30);
    assert_conservation(&pace);
    let charged_during = pace.stats().charged;
    assert!(charged_during > charged_before);
    for h in &all {
        pace.with_read(*h, |v| assert_eq!(v, &[7u8; 1024])).unwrap();
    }
    for h in all {
        pace.destroy(h).unwrap();
    }
    assert_conservation(&pace);
    assert!(
        pace.stats().charged < charged_during,
        "destroying every object must release charge"
    );
    close_all(&pace);
}

#[test]
fn shuttle_resource_reservation_never_exceeds_budget() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(reservation_scenario, SchedulerKind::Random);
}

/// Concurrent relocation over the proven both-anchors-destroyed
/// fixture: compaction must actually move the shuttle object at
/// least once, readers must always see its exact bytes, and
/// compaction must then stabilize.
fn relocation_scenario() {
    let pace = make_pace(256 * 1024, 512);
    let a1 = pace.insert_movable([1u8; 320]).unwrap();
    let a2 = pace.insert_movable([2u8; 320]).unwrap();
    let shuttle_obj = pace.insert_movable([7u8; 32]).unwrap();
    pace.destroy(a1).unwrap();
    pace.destroy(a2).unwrap();
    let moved_total = Arc::new(AtomicUsize::new(0));

    let mut handles = Vec::new();
    {
        let pace = pace.clone();
        let moved_total = moved_total.clone();
        handles.push(thread::spawn(move || {
            for _ in 0..3 {
                let r = pace.compact().unwrap();
                moved_total.fetch_add(r.moved_objects, Ordering::SeqCst);
            }
        }));
    }
    {
        let pace = pace.clone();
        handles.push(thread::spawn(move || {
            for _ in 0..6 {
                pace.with_read(shuttle_obj, |v| assert_eq!(v, &[7u8; 32]))
                    .unwrap();
            }
        }));
    }
    {
        let pace = pace.clone();
        handles.push(thread::spawn(move || {
            for _ in 0..4 {
                let tmp = pace.insert_movable([9u8; 64]).unwrap();
                pace.with_read(tmp, |v| assert_eq!(v, &[9u8; 64])).unwrap();
                pace.destroy(tmp).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert!(
        moved_total.load(Ordering::SeqCst) >= 1,
        "fixture requires relocation but nothing moved"
    );
    assert_eq!(pace.with_read(shuttle_obj, |v| *v).unwrap(), [7u8; 32]);
    let _ = pace.compact().unwrap();
    let again = pace.compact().unwrap();
    assert_eq!(again.moved_objects, 0, "compaction must stabilize");
    assert_conservation(&pace);
    close_all(&pace);
}

#[test]
fn shuttle_concurrent_relocation() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(relocation_scenario, SchedulerKind::Random);
}

/// Worker shutdown racing submission: submitters queue jobs,
/// rendezvous with the closer at a barrier, then keep submitting
/// while close runs. Every attempt's closure must be dropped
/// exactly once (ran, dropped unrun, or rejected), with no double
/// execution and no accepted work lost unclassified.
struct DropProbe(Arc<AtomicUsize>);

impl Drop for DropProbe {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn worker_shutdown_scenario() {
    let pace = make_pace(256 * 1024, 512);
    let ran = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let attempts = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(3));

    let mut handles = Vec::new();
    for _ in 0..2 {
        let pace = pace.clone();
        let ran = ran.clone();
        let drops = drops.clone();
        let attempts = attempts.clone();
        let accepted = accepted.clone();
        let barrier = barrier.clone();
        handles.push(thread::spawn(move || {
            for i in 0..12 {
                attempts.fetch_add(1, Ordering::SeqCst);
                let probe = DropProbe(drops.clone());
                let ran = ran.clone();
                match pace.submit_job(0, move |p| {
                    let _ = p.stats();
                    ran.fetch_add(1, Ordering::SeqCst);
                    thread::yield_now();
                    drop(probe);
                }) {
                    Ok(()) => {
                        accepted.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(Error::Closed) => {}
                    Err(e) => panic!("submit_job failed unexpectedly: {e:?}"),
                }
                if i == 1 {
                    barrier.wait();
                }
                thread::yield_now();
            }
        }));
    }

    barrier.wait();
    close_all(&pace);
    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(attempts.load(Ordering::SeqCst), 24);
    assert_eq!(
        drops.load(Ordering::SeqCst),
        24,
        "every job closure must be dropped exactly once"
    );
    let acc = accepted.load(Ordering::SeqCst);
    let run = ran.load(Ordering::SeqCst);
    assert!(
        acc >= 4,
        "pre-barrier submissions must be accepted, got {acc}"
    );
    assert!(acc <= 24);
    assert!(run <= acc, "ran {run} exceeds accepted {acc}");
}

#[test]
fn shuttle_worker_shutdown_jobs_exactly_once() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(worker_shutdown_scenario, SchedulerKind::Random);
}

/// Close with an accepted deferred lease held: close must not
/// complete while the accepted lease is live, and must complete
/// once it is dropped.
fn close_with_accepted_scenario() {
    let pace = make_pace(256 * 1024, 512);
    let h = pace.insert(3u64).unwrap();
    let req = pace.submit_write(h).unwrap();
    let lease = accept_write_blocking(&pace, req, h);

    let saw_incomplete = Arc::new(AtomicBool::new(false));
    let pace2 = pace.clone();
    let closer_flag = saw_incomplete.clone();
    let closer = thread::spawn(move || {
        for _ in 0..20_000 {
            match pace2.close_poll() {
                Ok(()) => return,
                Err(Error::IncompleteClose) => {
                    closer_flag.store(true, Ordering::SeqCst);
                    thread::yield_now();
                }
                Err(e) => panic!("close_poll failed: {e:?}"),
            }
        }
        panic!("close_poll never completed");
    });

    for _ in 0..20_000 {
        if saw_incomplete.load(Ordering::SeqCst) {
            break;
        }
        thread::yield_now();
    }
    assert!(
        saw_incomplete.load(Ordering::SeqCst),
        "closer never observed IncompleteClose while lease held"
    );
    drop(lease);
    closer.join().unwrap();
}

/// Close while a normal blocking lease is active, then release.
fn close_with_active_lease_scenario() {
    let pace = make_pace(256 * 1024, 512);
    let h = pace.insert(4u64).unwrap();
    let lease = pace.read(h).unwrap();
    assert_eq!(*lease, 4);
    let saw_incomplete = Arc::new(AtomicBool::new(false));
    let pace2 = pace.clone();
    let closer_flag = saw_incomplete.clone();
    let closer = thread::spawn(move || {
        for _ in 0..20_000 {
            match pace2.close_poll() {
                Ok(()) => return,
                Err(Error::IncompleteClose) => {
                    closer_flag.store(true, Ordering::SeqCst);
                    thread::yield_now();
                }
                Err(e) => panic!("close_poll failed: {e:?}"),
            }
        }
        panic!("close_poll never completed");
    });
    for _ in 0..20_000 {
        if saw_incomplete.load(Ordering::SeqCst) {
            break;
        }
        thread::yield_now();
    }
    assert!(saw_incomplete.load(Ordering::SeqCst));
    drop(lease);
    closer.join().unwrap();
}

/// Close racing cancellation of a pending deferred request.
/// Contract (verified against the native implementation): an
/// unaccepted request does not block close; close retires it
/// (polling afterwards yields StaleGeneration). Phase A lands the
/// cancellation first and observes Canceled; phase B races close
/// against the cancel attempt and asserts the request was never
/// accepted either way.
fn close_races_cancel_scenario() {
    // Phase A: cancel first.
    let pace = make_pace(256 * 1024, 512);
    let h = pace.insert(5u64).unwrap();
    let req = pace.submit_write(h).unwrap();
    pace.cancel_request(req).unwrap();
    assert_eq!(pace.poll_request(req).unwrap(), RequestStatus::Canceled);
    close_all(&pace);

    // Phase B: barrier race between closer and canceller.
    let pace = make_pace(256 * 1024, 512);
    let h = pace.insert(5u64).unwrap();
    let req = pace.submit_write(h).unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let pace2 = pace.clone();
    let barrier_c = barrier.clone();
    let canceller = thread::spawn(move || {
        barrier_c.wait();
        let _ = pace2.cancel_request(req);
    });
    barrier.wait();
    close_all(&pace);
    canceller.join().unwrap();
    match pace.poll_request(req) {
        Ok(RequestStatus::Canceled) | Err(Error::StaleGeneration) => {}
        Ok(other) => panic!("pending request must retire or cancel, got {other:?}"),
        Err(e) => panic!("unexpected poll error after close: {e:?}"),
    }
}

#[test]
fn shuttle_close_with_accepted_work() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(close_with_accepted_scenario, SchedulerKind::Random);
}

#[test]
fn shuttle_close_with_active_lease() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(close_with_active_lease_scenario, SchedulerKind::Random);
}

#[test]
fn shuttle_close_races_cancellation() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(close_races_cancel_scenario, SchedulerKind::Random);
}

/// Cancellation fanout over a required-success chain whose members
/// are all registered before the cancellation lands.
fn cancellation_fanout_scenario() {
    let pace = make_pace(256 * 1024, 512);
    let h = pace.insert(6u64).unwrap();
    let w1 = pace.submit_write(h).unwrap();
    let r2 = pace.submit_read_after(h, w1, true).unwrap();
    let r3 = pace.submit_read_after(h, r2, true).unwrap();
    for req in [w1, r2, r3] {
        assert!(!pace.poll_request(req).unwrap().is_terminal());
    }
    pace.cancel_request(w1).unwrap();
    for req in [r2, r3] {
        let mut done = false;
        for _ in 0..20_000 {
            if pace.poll_request(req).unwrap() == RequestStatus::Canceled {
                done = true;
                break;
            }
            thread::yield_now();
        }
        assert!(done, "dependent {req:?} never cascade-canceled");
    }
    close_all(&pace);
}

#[test]
fn shuttle_cancellation_fanout() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(cancellation_fanout_scenario, SchedulerKind::Random);
}

/// A required-success edge added while the succ request is already
/// registered (pending, not yet granted) must take effect: when
/// the predecessor is canceled, the succ cascade-cancels even
/// though the object's write holder releases in between.
fn edge_added_while_pending_scenario() {
    let pace = make_pace(256 * 1024, 512);
    let h = pace.insert(8u64).unwrap();
    let holder_release = Arc::new(AtomicBool::new(false));
    let holder_started = Arc::new(AtomicBool::new(false));
    let pace_h = pace.clone();
    let holder_release_t = holder_release.clone();
    let holder_started_t = holder_started.clone();
    let holder = thread::spawn(move || {
        pace_h
            .with_write_unpin(h, |v| {
                *v += 1;
                holder_started_t.store(true, Ordering::SeqCst);
                for _ in 0..20_000 {
                    if holder_release_t.load(Ordering::SeqCst) {
                        return;
                    }
                    thread::yield_now();
                }
                panic!("holder was never released");
            })
            .unwrap();
    });
    for _ in 0..20_000 {
        if holder_started.load(Ordering::SeqCst) {
            break;
        }
        thread::yield_now();
    }
    assert!(holder_started.load(Ordering::SeqCst));

    let succ = pace.submit_read(h).unwrap();
    let h2 = pace.insert(0u64).unwrap();
    let pred = pace.submit_write(h2).unwrap();
    pace.add_request_dependency(pred, succ, true).unwrap();
    let _ = h2;
    pace.cancel_request(pred).unwrap();

    holder_release.store(true, Ordering::SeqCst);
    holder.join().unwrap();

    let mut done = false;
    for _ in 0..20_000 {
        if pace.poll_request(succ).unwrap() == RequestStatus::Canceled {
            done = true;
            break;
        }
        thread::yield_now();
    }
    assert!(done, "succ never cascade-canceled after edge+cancel");
    close_all(&pace);
}

#[test]
fn shuttle_edge_added_while_pending() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(edge_added_while_pending_scenario, SchedulerKind::Random);
}

/// Pending-writer barrier: a deferred writer registered on an
/// object bars later blocking readers behind it. The writer must
/// acquire (and release) before the reader enters its lease.
fn pending_writer_barrier_scenario() {
    let pace = make_pace(256 * 1024, 512);
    let h = pace.insert(9u64).unwrap();
    let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let holder_release = Arc::new(AtomicBool::new(false));
    let holder_started = Arc::new(AtomicBool::new(false));

    let pace_h = pace.clone();
    let events_h = events.clone();
    let holder_release_t = holder_release.clone();
    let holder_started_t = holder_started.clone();
    let holder = thread::spawn(move || {
        pace_h
            .with_write_unpin(h, |v| {
                *v += 1;
                holder_started_t.store(true, Ordering::SeqCst);
                for _ in 0..20_000 {
                    if holder_release_t.load(Ordering::SeqCst) {
                        return;
                    }
                    thread::yield_now();
                }
                panic!("holder was never released");
            })
            .unwrap();
        events_h.lock().unwrap().push("holder_done");
    });
    for _ in 0..20_000 {
        if holder_started.load(Ordering::SeqCst) {
            break;
        }
        thread::yield_now();
    }
    assert!(holder_started.load(Ordering::SeqCst));

    // Register the pending writer first (submission is synchronous),
    // then start the reader: the barrier must place it behind.
    let wreq = pace.submit_write(h).unwrap();
    let pace_r = pace.clone();
    let events_r = events.clone();
    let reader = thread::spawn(move || {
        pace_r
            .with_read(h, |v| {
                assert_eq!(*v, 10);
                events_r.lock().unwrap().push("reader");
            })
            .unwrap();
    });
    let pace_w = pace.clone();
    let events_w = events.clone();
    let writer = thread::spawn(move || {
        let lease = accept_write_blocking(&pace_w, wreq, h);
        events_w.lock().unwrap().push("writer");
        drop(lease);
    });

    holder_release.store(true, Ordering::SeqCst);
    holder.join().unwrap();
    writer.join().unwrap();
    reader.join().unwrap();

    let events = events.lock().unwrap();
    let wpos = events
        .iter()
        .position(|e| *e == "writer")
        .expect("writer ran");
    let rpos = events
        .iter()
        .position(|e| *e == "reader")
        .expect("reader ran");
    assert!(
        wpos < rpos,
        "reader bypassed the pending writer: {events:?}"
    );
    assert_eq!(pace.with_read(h, |v| *v).unwrap(), 10);
    close_all(&pace);
}

#[test]
fn shuttle_pending_writer_barrier() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(pending_writer_barrier_scenario, SchedulerKind::Random);
}

/// Same-thread transitive self-block: holding an accepted write
/// lease on A, a dependent read on B is queued ahead of a blocking
/// write on B. The blocking write must be refused with an error
/// (wait proof), never parked forever.
fn transitive_self_block_scenario() {
    let pace = make_pace(256 * 1024, 512);
    let a = pace.insert(21u64).unwrap();
    let b = pace.insert(22u64).unwrap();
    let req_a = pace.submit_write(a).unwrap();
    let lease_a = accept_write_blocking(&pace, req_a, a);
    let _dep = pace.submit_read_after(b, req_a, true).unwrap();

    let r = pace.with_write_unpin(b, |v| *v += 1);
    assert!(
        r.is_err(),
        "transitive self-block must be refused, got {r:?}"
    );
    drop(lease_a);
    close_all(&pace);
}

#[test]
fn shuttle_transitive_self_block_refused() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(transitive_self_block_scenario, SchedulerKind::Random);
}

/// Nested acquisition in one consistent global order (a before b
/// for writers): every nested pair completes with its expected
/// outcome. Shared/shared nesting succeeds in either order.
/// Opposite-order cross-thread nesting is outside the contract
/// (docs/concurrency.md) and deliberately not asserted here.
fn nested_scenario() {
    let pace = make_pace(256 * 1024, 512);
    let a = pace.insert(1i64).unwrap();
    let b = pace.insert(2i64).unwrap();
    let outcomes: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));

    let mut handles = Vec::new();
    {
        let pace = pace.clone();
        let outcomes = outcomes.clone();
        handles.push(thread::spawn(move || {
            let r = pace.with_read(a, |va| {
                assert!((1..=3).contains(va), "a={va}");
                pace.with_read(b, |vb| *vb)
            });
            outcomes.lock().unwrap().push(match r {
                Ok(Ok(vb)) if (2..=3).contains(&vb) => "read_ab_ok",
                _ => "read_ab_err",
            });
        }));
    }
    {
        let pace = pace.clone();
        let outcomes = outcomes.clone();
        handles.push(thread::spawn(move || {
            let r = pace.with_read(b, |vb| {
                assert!((2..=3).contains(vb), "b={vb}");
                pace.with_read(a, |va| *va)
            });
            outcomes.lock().unwrap().push(match r {
                Ok(Ok(va)) if (1..=3).contains(&va) => "read_ba_ok",
                _ => "read_ba_err",
            });
        }));
    }
    {
        let pace = pace.clone();
        let outcomes = outcomes.clone();
        handles.push(thread::spawn(move || {
            let r = pace.with_write_unpin(a, |va| {
                *va += 1;
                pace.with_read(b, |vb| *vb)
            });
            outcomes.lock().unwrap().push(match r {
                Ok(Ok(_)) => "write_a_read_b_ok",
                _ => "write_a_read_b_err",
            });
        }));
    }
    {
        let pace = pace.clone();
        let outcomes = outcomes.clone();
        handles.push(thread::spawn(move || {
            let r = pace.with_write_unpin(a, |va| {
                *va += 1;
                pace.with_read(b, |vb| *vb)
            });
            outcomes.lock().unwrap().push(match r {
                Ok(Ok(_)) => "write_a_read_b_ok2",
                _ => "write_a_read_b_err2",
            });
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let outcomes = outcomes.lock().unwrap();
    assert_eq!(
        outcomes.len(),
        4,
        "all nested threads must complete: {outcomes:?}"
    );
    for expected in [
        "read_ab_ok",
        "read_ba_ok",
        "write_a_read_b_ok",
        "write_a_read_b_ok2",
    ] {
        assert!(
            outcomes.contains(&expected),
            "missing {expected}: {outcomes:?}"
        );
    }
    drop(outcomes);
    let av = pace.with_read(a, |v| *v).unwrap();
    let bv = pace.with_read(b, |v| *v).unwrap();
    assert_eq!(av, 3, "a={av}");
    assert_eq!(bv, 2, "b={bv}");
    close_all(&pace);
}

#[test]
fn shuttle_nested_acquisition_consistent_order() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(nested_scenario, SchedulerKind::Random);
}
