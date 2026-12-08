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
//! Budgets: `PACE_SHUTTLE_ITERATIONS` schedules per scenario
//! (default 32; the deep gate uses 512). A failing schedule plus its
//! seed are printed by Shuttle and replay deterministically via
//! `shuttle::replay` / `SHUTTLE_RANDOM_SEED`.
//!
//! Known fidelity limits of Shuttle mode (see
//! `docs/engineering/status.md`): RwLock downgrade is emulated as
//! drop-then-reacquire, `JoinHandle::is_finished` is always true, and
//! panics caught with `catch_unwind` inside a task are reported as
//! task failures, so panic-path behavior stays covered by the native
//! and Miri suites only.

#![cfg(feature = "shuttle")]

use pace::{Config, Error, RequestStatus, SharedPace};
use shuttle::sync::atomic::{AtomicUsize, Ordering};
use shuttle::sync::{Arc, Mutex};
use shuttle::thread;

static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn iterations() -> usize {
    std::env::var("PACE_SHUTTLE_ITERATIONS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(32)
        .max(1)
}

fn run_scenario(f: fn()) {
    if let Ok(schedule) = std::env::var("PACE_SHUTTLE_REPLAY") {
        shuttle::replay(f, &schedule);
    } else {
        shuttle::check_random(f, iterations());
    }
}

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
    run_scenario(exclusivity_scenario);
}

#[test]
fn shuttle_concurrent_read_write_exclusivity_pct() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    shuttle::check_pct(exclusivity_scenario, iterations(), 2);
}

/// Deferred grant + cancellation: a required-success dependent of a
/// canceled request must cascade-cancel without ever being accepted,
/// and a hard dependency cycle must be rejected at registration.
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

    // Hard cycle rejection is registration-time and deterministic.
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
    run_scenario(deferred_cancel_scenario);
}

/// Resource reservation under contention: the ledger must never be
/// exceeded and must conserve at every observed point.
fn reservation_scenario() {
    let pace = make_pace(32 * 1024, 512);
    let charged_before = pace.stats().charged;
    let mut handles = Vec::new();
    for _ in 0..3 {
        let pace = pace.clone();
        handles.push(thread::spawn(move || {
            let mut mine = Vec::new();
            for _ in 0..10 {
                match pace.insert_movable(vec![7u8; 1024]) {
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
    assert!(
        successes >= 8,
        "expected several successes, got {successes}"
    );
    assert!(successes <= 30);
    assert_conservation(&pace);
    let charged_during = pace.stats().charged;
    assert!(charged_during > charged_before);
    for h in &all {
        pace.with_read(*h, |v| assert_eq!(v, &vec![7u8; 1024]))
            .unwrap();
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
    run_scenario(reservation_scenario);
}

/// Concurrent relocation: compaction racing readers and alloc/free
/// churn must preserve the shuttle object's bytes and handle, and
/// compaction must stabilize (no ping-pong churn).
fn relocation_scenario() {
    let pace = make_pace(256 * 1024, 512);
    let a1 = pace.insert_movable(vec![1u8; 320]).unwrap();
    let a2 = pace.insert_movable(vec![2u8; 320]).unwrap();
    let shuttle_obj = pace.insert_movable(vec![7u8; 32]).unwrap();
    pace.destroy(a1).unwrap();
    pace.destroy(a2).unwrap();

    let mut handles = Vec::new();
    {
        let pace = pace.clone();
        handles.push(thread::spawn(move || {
            for _ in 0..3 {
                pace.compact().unwrap();
            }
        }));
    }
    {
        let pace = pace.clone();
        handles.push(thread::spawn(move || {
            for _ in 0..6 {
                pace.with_read(shuttle_obj, |v| assert_eq!(v, &vec![7u8; 32]))
                    .unwrap();
            }
        }));
    }
    {
        let pace = pace.clone();
        handles.push(thread::spawn(move || {
            for _ in 0..4 {
                let tmp = pace.insert_movable(vec![9u8; 64]).unwrap();
                pace.with_read(tmp, |v| assert_eq!(v, &vec![9u8; 64]))
                    .unwrap();
                pace.destroy(tmp).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(
        pace.with_read(shuttle_obj, |v| v.clone()).unwrap(),
        vec![7u8; 32]
    );
    let _ = pace.compact().unwrap();
    let again = pace.compact().unwrap();
    assert_eq!(again.moved_objects, 0, "compaction must stabilize");
    assert_conservation(&pace);
    close_all(&pace);
}

#[test]
fn shuttle_concurrent_relocation() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(relocation_scenario);
}

/// Worker shutdown with queued jobs: every submitted job closure is
/// dropped exactly once (ran or not), and close completes with all
/// submitters racing it.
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
    let mut handles = Vec::new();
    for _ in 0..2 {
        let pace = pace.clone();
        let ran = ran.clone();
        let drops = drops.clone();
        handles.push(thread::spawn(move || {
            for _ in 0..4 {
                let probe = DropProbe(drops.clone());
                let ran = ran.clone();
                pace.submit_job(0, move |p| {
                    let _ = p.stats();
                    ran.fetch_add(1, Ordering::SeqCst);
                    drop(probe);
                })
                .unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    close_all(&pace);
    assert_eq!(
        drops.load(Ordering::SeqCst),
        8,
        "every job closure must be dropped exactly once"
    );
    assert!(ran.load(Ordering::SeqCst) <= 8);
}

#[test]
fn shuttle_worker_shutdown_jobs_exactly_once() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(worker_shutdown_scenario);
}

/// Nested acquisition: nested pairs following one consistent global
/// order (a before b for writers) must complete under every
/// interleaving; shared/shared nesting succeeds in either order.
/// Opposite-order cross-thread nesting (write a -> read b racing
/// write b -> read a) is outside the PACE contract
/// (docs/concurrency.md) and deadlocks by design, so it is
/// deliberately not asserted here.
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
    assert_eq!(outcomes.len(), 4, "all nested threads must complete");
    assert!(outcomes.contains(&"read_ab_ok"), "{outcomes:?}");
    assert!(outcomes.contains(&"read_ba_ok"), "{outcomes:?}");
    drop(outcomes);
    let av = pace.with_read(a, |v| *v).unwrap();
    let bv = pace.with_read(b, |v| *v).unwrap();
    // Both writer threads take write(a) (serialized) and increment it
    // exactly once each; b is never written.
    assert_eq!(av, 3, "a={av}");
    assert_eq!(bv, 2, "b={bv}");
    close_all(&pace);
}

#[test]
fn shuttle_nested_acquisition_no_self_deadlock() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    run_scenario(nested_scenario);
}
