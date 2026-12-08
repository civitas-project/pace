//! Regression tests for PACE_DEEP_AUDIT.md remediation (Stage B).
//!
//! B01: `RootDiagnostics::live_requests` must be the exact number of
//! non-terminal coordination requests, not a boolean widened to 0/1.
//! B02: transitive self-blocking through a predecessor request must fail
//! with `Conflict` instead of deadlocking.
//! B07: idle live streams survive mode conversion; only in-flight work
//! (which holds the directory lock) blocks conversion.
//! B13: compatible same-thread nested `try_read` succeeds (fast path);
//! conflicting nested acquisitions fail with `Conflict`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use pace::{Config, Error, RequestStatus, SharedPace};

fn wait_for_live_requests(pace: &SharedPace, want_at_least: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while pace.diagnostics().live_requests < want_at_least {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for a registered predecessor request"
        );
        std::thread::yield_now();
    }
}

#[test]
fn b01_live_requests_counts_pending_granted_and_accepted_exactly() {
    let pace = SharedPace::new(Config::new(1024 * 1024)).unwrap();
    let h1 = pace.insert(11u64).unwrap();
    let h2 = pace.insert(22u64).unwrap();
    let h3 = pace.insert(33u64).unwrap();

    assert_eq!(pace.diagnostics().live_requests, 0);

    let r1 = pace.submit_read(h1).unwrap();
    let r2 = pace.submit_read(h2).unwrap();
    let r3 = pace.submit_write(h3).unwrap();
    assert_eq!(pace.diagnostics().live_requests, 3);

    pace.cancel_request(r1).unwrap();
    // Terminal but not yet retired: no longer live.
    assert_eq!(pace.diagnostics().live_requests, 2);
    pace.retire_request(r1).unwrap();
    assert_eq!(pace.diagnostics().live_requests, 2);

    // Granted then accepted leases are live until completion/retirement.
    assert_eq!(pace.poll_request(r2).unwrap(), RequestStatus::Granted);
    let lease = pace.try_accept_read(r2, h2).unwrap();
    assert_eq!(pace.diagnostics().live_requests, 2);
    drop(lease);
    pace.retire_request(r2).unwrap();
    assert_eq!(pace.diagnostics().live_requests, 1);

    pace.cancel_request(r3).unwrap();
    pace.retire_request(r3).unwrap();
    assert_eq!(pace.diagnostics().live_requests, 0);

    pace.destroy(h1).unwrap();
    pace.destroy(h2).unwrap();
    pace.destroy(h3).unwrap();
    pace.try_close().unwrap();
}

#[test]
fn b13_try_read_nested_compatible_succeeds_conflicting_fails() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert(42u64).unwrap();

    // Same-thread read/read through the fast path is a supported
    // reentrancy shape (concurrency guide), not a Conflict.
    let outer = pace.read(h).unwrap();
    let inner = pace.try_read(h).unwrap();
    assert_eq!(*inner, 42);
    drop(inner);
    // Write while holding a read on the same slot conflicts.
    assert_eq!(pace.try_write(h).unwrap_err(), Error::Conflict);
    assert_eq!(pace.write(h).unwrap_err(), Error::Conflict);
    drop(outer);

    // Write/write and write/read on the same slot conflict.
    let w = pace.write(h).unwrap();
    assert_eq!(pace.try_read(h).unwrap_err(), Error::Conflict);
    assert_eq!(pace.try_write(h).unwrap_err(), Error::Conflict);
    drop(w);

    pace.destroy(h).unwrap();
    pace.try_close().unwrap();
}

#[test]
fn b07_idle_streams_survive_mode_conversion_both_ways() {
    let local = pace::LocalPace::new(Config::new(256 * 1024)).unwrap();
    let h = local.insert_shareable(7u64).unwrap();
    let sid = local.create_stream().unwrap();
    local.stream_append(sid, b"hello pace").unwrap();

    let shared = local.try_into_shared().ok().unwrap();
    assert_eq!(shared.stream_len(sid).unwrap(), 10);
    let mut buf = [0u8; 10];
    shared.stream_read(sid, 0, &mut buf).unwrap();
    assert_eq!(&buf, b"hello pace");
    assert_eq!(shared.with_read(h, |v| *v).unwrap(), 7);

    let local = shared.try_into_local().ok().unwrap();
    assert_eq!(local.stream_len(sid).unwrap(), 10);
    let mut buf = [0u8; 10];
    local.stream_read(sid, 0, &mut buf).unwrap();
    assert_eq!(&buf, b"hello pace");
    assert_eq!(local.with_read(h, |v| *v).unwrap(), 7);

    local.stream_close(sid).unwrap();
    local.try_close().unwrap();
}

/// B03 documented semantics: the `close_poll` caller that drives
/// progress runs eligible destructors synchronously (so it does not
/// return while an object's destructor blocks), while a concurrent
/// caller fails fast with `IncompleteClose`.
#[test]
fn b03_close_poll_driving_caller_runs_destructor_concurrent_caller_fails_fast() {
    use std::sync::Mutex;
    use std::sync::mpsc;

    struct Gate {
        entered: Arc<AtomicBool>,
        release: Arc<Mutex<Option<mpsc::Receiver<()>>>>,
    }
    impl Drop for Gate {
        fn drop(&mut self) {
            self.entered.store(true, Ordering::SeqCst);
            let rx = self.release.lock().unwrap().take();
            if let Some(rx) = rx {
                let _ = rx.recv();
            }
        }
    }

    let pace = Arc::new(SharedPace::new(Config::new(256 * 1024)).unwrap());
    let entered = Arc::new(AtomicBool::new(false));
    let (release_tx, release_rx) = mpsc::channel();
    let gate = Gate {
        entered: Arc::clone(&entered),
        release: Arc::new(Mutex::new(Some(release_rx))),
    };
    let _h = pace.insert(gate).unwrap();

    let (done_tx, done_rx) = mpsc::channel();
    let pace_driver = Arc::clone(&pace);
    let driver = std::thread::spawn(move || {
        let _ = done_tx.send(pace_driver.close_poll());
    });

    let deadline = Instant::now() + Duration::from_secs(10);
    while !entered.load(Ordering::SeqCst) {
        assert!(Instant::now() < deadline, "destructor never entered");
        std::thread::yield_now();
    }
    // Driving caller is inside the destructor: not returned yet.
    assert!(done_rx.recv_timeout(Duration::from_millis(150)).is_err());
    // Concurrent caller fails fast instead of blocking or duplicating work.
    assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));

    release_tx.send(()).unwrap();
    assert_eq!(done_rx.recv_timeout(Duration::from_secs(10)), Ok(Ok(())));
    driver.join().unwrap();
}

/// Child body for B02 (runs only when re-exec'd by the watchdog parent).
fn b02_child_scenario() {
    let pace = Arc::new(SharedPace::new(Config::new(1024 * 1024)).unwrap());
    let counter = pace.insert(10i64).unwrap();
    let sid = pace.create_stream().unwrap();
    pace.stream_append(sid, b"0123456789").unwrap();

    // Thread A (this thread) holds a write lease on the counter.
    let held = pace.write(counter).unwrap();

    // Thread B registers a transaction needing the counter write
    // permission (held by A) and a stream overwrite, then parks.
    let pace_b = Arc::clone(&pace);
    let b_thread =
        std::thread::spawn(move || pace_b.tx_delta_and_stream_overwrite(counter, 5, sid, 0, b"AB"));
    wait_for_live_requests(&pace, 1);

    // A now performs a blocking stream read overlapping B's overwrite.
    // A waits behind B on the stream effect while B waits for A's lease:
    // a transitive self-block. The nested call must fail fast with
    // Conflict (B02), not deadlock.
    let mut buf = [0u8; 4];
    let nested = pace.stream_read(sid, 0, &mut buf);
    assert_eq!(
        nested,
        Err(Error::Conflict),
        "transitive self-blocking stream read must be rejected, got {nested:?} / buf={buf:?}"
    );

    // Releasing A's lease lets B complete exactly once.
    drop(held);
    let b_result = b_thread.join().unwrap();
    assert_eq!(b_result, Ok(15));
    assert_eq!(pace.with_read(counter, |v| *v).unwrap(), 15);
    let mut all = [0u8; 10];
    pace.stream_read(sid, 0, &mut all).unwrap();
    assert_eq!(&all, b"AB23456789");
    assert_eq!(pace.diagnostics().live_requests, 0);

    pace.stream_close(sid).unwrap();
    pace.destroy(counter).unwrap();
    assert_eq!(pace.close_poll(), Ok(()));
}

/// F10: serial compaction on one fragmented page must move the object
/// at offset 192 into the lower 128-byte hole (mutating the exact
/// allocation back to unconstrained best-fit makes this RED via
/// `moved_objects == 0`), preserve every value, and be stable on repeat.
#[test]
fn f10_local_serial_compact_moves_into_lower_hole_and_is_stable() {
    let pace = pace::LocalPace::new(Config::new(256 * 1024).with_page_size(512)).unwrap();
    let a = pace.insert_movable([1u8; 128]).unwrap();
    let b = pace.insert_movable([2u8; 64]).unwrap();
    let obj = pace.insert_movable([7u8; 32]).unwrap();
    let c = pace.insert_movable([3u8; 32]).unwrap();
    let x = pace.insert_movable([4u8; 32]).unwrap();
    let fill = pace.insert_movable([5u8; 224]).unwrap();
    pace.destroy(a).unwrap();
    pace.destroy(x).unwrap();

    let report = pace.compact().unwrap();
    assert!(
        report.moved_objects >= 1,
        "object must move into the lower hole: {report:?}"
    );
    assert_eq!(pace.with_read(obj, |v| *v).unwrap(), [7u8; 32]);
    assert_eq!(pace.with_read(b, |v| *v).unwrap(), [2u8; 64]);
    assert_eq!(pace.with_read(c, |v| *v).unwrap(), [3u8; 32]);
    assert_eq!(pace.with_read(fill, |v| *v).unwrap(), [5u8; 224]);

    let report2 = pace.compact().unwrap();
    assert_eq!(report2.moved_objects, 0, "second compact must be stable");
    assert_eq!(pace.with_read(obj, |v| *v).unwrap(), [7u8; 32]);

    pace.destroy(b).unwrap();
    pace.destroy(obj).unwrap();
    pace.destroy(c).unwrap();
    pace.destroy(fill).unwrap();
    pace.try_close().unwrap();
}

/// F10 (parallel planner): same fragmented-page fixture through
/// `compact_parallel`; values and handles survive, repeat is stable.
#[test]
fn f10_shared_parallel_compact_moves_into_lower_hole_and_is_stable() {
    let pace = Arc::new(SharedPace::new(Config::new(256 * 1024).with_page_size(512)).unwrap());
    let a = pace.insert_movable([1u8; 128]).unwrap();
    let b = pace.insert_movable([2u8; 64]).unwrap();
    let obj = pace.insert_movable([7u8; 32]).unwrap();
    let c = pace.insert_movable([3u8; 32]).unwrap();
    let x = pace.insert_movable([4u8; 32]).unwrap();
    let fill = pace.insert_movable([5u8; 224]).unwrap();
    pace.destroy(a).unwrap();
    pace.destroy(x).unwrap();

    let report = pace.compact_parallel(2).unwrap();
    assert!(
        report.moved_objects >= 1,
        "object must move into the lower hole: {report:?}"
    );
    assert_eq!(pace.with_read(obj, |v| *v).unwrap(), [7u8; 32]);
    assert_eq!(pace.with_read(b, |v| *v).unwrap(), [2u8; 64]);
    assert_eq!(pace.with_read(c, |v| *v).unwrap(), [3u8; 32]);
    assert_eq!(pace.with_read(fill, |v| *v).unwrap(), [5u8; 224]);

    let report2 = pace.compact_parallel(2).unwrap();
    assert_eq!(report2.moved_objects, 0, "second compact must be stable");

    pace.destroy(b).unwrap();
    pace.destroy(obj).unwrap();
    pace.destroy(c).unwrap();
    pace.destroy(fill).unwrap();
    // Worker batch completion is asynchronous; poll briefly.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match pace.close_poll() {
            Ok(()) => break,
            Err(Error::IncompleteClose) if Instant::now() < deadline => {
                std::thread::yield_now();
            }
            other => panic!("close_poll failed: {other:?}"),
        }
    }
}

/// B06: two 512B pages each holding a 320B anchor plus a 32B shuttle
/// that fits only in the other page's remainder. Serial compaction
/// must be stable: the shuttle must not ping-pong between pages on
/// every call (no page is ever reclaimed by this fixture).
#[test]
fn b06_serial_compact_does_not_churn_shuttle_between_pages() {
    let pace = pace::LocalPace::new(Config::new(256 * 1024).with_page_size(512)).unwrap();
    let a1 = pace.insert_movable([1u8; 320]).unwrap();
    let a2 = pace.insert_movable([2u8; 320]).unwrap();
    let shuttle = pace.insert_movable([7u8; 32]).unwrap();

    let mut moved = Vec::new();
    for _ in 0..5 {
        moved.push(pace.compact().unwrap().moved_objects);
    }
    assert_eq!(pace.with_read(a1, |v| *v).unwrap(), [1u8; 320]);
    assert_eq!(pace.with_read(a2, |v| *v).unwrap(), [2u8; 320]);
    assert_eq!(pace.with_read(shuttle, |v| *v).unwrap(), [7u8; 32]);
    assert!(
        moved[1..].iter().all(|&m| m == 0),
        "compaction must stabilize, got moved per call: {moved:?}"
    );

    pace.destroy(a1).unwrap();
    pace.destroy(a2).unwrap();
    pace.destroy(shuttle).unwrap();
    pace.try_close().unwrap();

    // Parallel planner stages through the same relocation target, so
    // the monotone objective must stabilize it too.
    let pace = std::sync::Arc::new(
        pace::SharedPace::new(Config::new(256 * 1024).with_page_size(512)).unwrap(),
    );
    let a1 = pace.insert_movable([1u8; 320]).unwrap();
    let a2 = pace.insert_movable([2u8; 320]).unwrap();
    let shuttle = pace.insert_movable([7u8; 32]).unwrap();
    let mut moved = Vec::new();
    for _ in 0..5 {
        moved.push(pace.compact_parallel(2).unwrap().moved_objects);
    }
    assert_eq!(pace.with_read(shuttle, |v| *v).unwrap(), [7u8; 32]);
    assert!(
        moved[1..].iter().all(|&m| m == 0),
        "parallel compaction must stabilize, got: {moved:?}"
    );
    pace.destroy(a1).unwrap();
    pace.destroy(a2).unwrap();
    pace.destroy(shuttle).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match pace.close_poll() {
            Ok(()) => break,
            Err(pace::Error::IncompleteClose) if std::time::Instant::now() < deadline => {
                std::thread::yield_now();
            }
            other => panic!("close_poll failed: {other:?}"),
        }
    }
}

/// Re-run `test_name` in a child process under a watchdog deadline so a
/// reintroduced deadlock fails by timeout instead of hanging CI.
fn run_watchdogged(test_name: &str, env_key: &str) {
    if std::env::var_os(env_key).is_some() {
        return;
    }
    let exe = std::env::current_exe().unwrap();
    let mut child = std::process::Command::new(exe)
        .args([test_name, "--exact", "--nocapture"])
        .env(env_key, "1")
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match child.try_wait().unwrap() {
            Some(status) => {
                assert!(
                    status.success(),
                    "{test_name} child scenario failed: {status}"
                );
                break;
            }
            None => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("{test_name} child deadlocked: self-block not rejected within 30s");
                }
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }
}

#[test]
fn b02_transitive_self_block_through_stream_predecessor_is_rejected() {
    if std::env::var_os("PACE_B02_CHILD").is_some() {
        b02_child_scenario();
        return;
    }
    run_watchdogged(
        "b02_transitive_self_block_through_stream_predecessor_is_rejected",
        "PACE_B02_CHILD",
    );
}

/// Variant 2 (audit B02): A holds X; B's multi-effect batch needs X+Y;
/// A's blocking read(Y) waits behind B and must be rejected.
fn b02b_child_scenario() {
    use pace::WriteAccess;
    let pace = Arc::new(SharedPace::new(Config::new(1024 * 1024)).unwrap());
    let x = pace.insert(1u64).unwrap();
    let y = pace.insert(2u64).unwrap();

    let held = pace.write(x).unwrap();

    let pace_b = Arc::clone(&pace);
    let b_thread = std::thread::spawn(move || {
        pace_b
            .borrow_many([WriteAccess(x), WriteAccess(y)])
            .map(|leases| leases.len())
    });
    wait_for_live_requests(&pace, 1);

    let nested = pace.read(y);
    assert_eq!(
        nested.map(|lease| *lease),
        Err(Error::Conflict),
        "nested read behind batch predecessor needing held X must be rejected"
    );

    drop(held);
    assert_eq!(b_thread.join().unwrap(), Ok(2));
    assert_eq!(pace.diagnostics().live_requests, 0);
    pace.destroy(x).unwrap();
    pace.destroy(y).unwrap();
    assert_eq!(pace.close_poll(), Ok(()));
}

#[test]
fn b02b_batch_predecessor_needing_held_slot_is_rejected() {
    if std::env::var_os("PACE_B02B_CHILD").is_some() {
        b02b_child_scenario();
        return;
    }
    run_watchdogged(
        "b02b_batch_predecessor_needing_held_slot_is_rejected",
        "PACE_B02B_CHILD",
    );
}

/// Two-hop chain: A holds counter X. C registers tx(X, S) first (parks on
/// X permission). B registers a stream overwrite behind C on S. A's
/// blocking stream read sits behind B: A -> B -> C -> A's lease.
fn b02c_child_scenario() {
    let pace = Arc::new(SharedPace::new(Config::new(1024 * 1024)).unwrap());
    let counter = pace.insert(10i64).unwrap();
    let sid = pace.create_stream().unwrap();
    pace.stream_append(sid, b"0123456789").unwrap();

    let held = pace.write(counter).unwrap();

    let pace_c = Arc::clone(&pace);
    let c_thread =
        std::thread::spawn(move || pace_c.tx_delta_and_stream_overwrite(counter, 1, sid, 8, b"CD"));
    wait_for_live_requests(&pace, 1);

    let pace_b = Arc::clone(&pace);
    let b_thread = std::thread::spawn(move || pace_b.stream_overwrite(sid, 8, b"AB"));
    wait_for_live_requests(&pace, 2);

    let mut buf = [0u8; 2];
    let nested = pace.stream_read(sid, 8, &mut buf);
    assert_eq!(
        nested,
        Err(Error::Conflict),
        "two-hop transitive self-block must be rejected, got {nested:?}"
    );

    drop(held);
    assert_eq!(c_thread.join().unwrap(), Ok(11));
    b_thread.join().unwrap().unwrap();
    assert_eq!(pace.diagnostics().live_requests, 0);
    pace.stream_close(sid).unwrap();
    pace.destroy(counter).unwrap();
    assert_eq!(pace.close_poll(), Ok(()));
}

#[test]
fn b02c_two_hop_predecessor_chain_is_rejected() {
    if std::env::var_os("PACE_B02C_CHILD").is_some() {
        b02c_child_scenario();
        return;
    }
    run_watchdogged(
        "b02c_two_hop_predecessor_chain_is_rejected",
        "PACE_B02C_CHILD",
    );
}

// ---- Follow-up audit (PACE_DEEP_AUDIT_FOLLOWUPS.md) F01-F04 ----

/// F01: an Accepted deferred read owned by this thread is invisible to a
/// permission-only proof. A -> ry (queue, Y write vs read) -> rx (semantic
/// dep) -> A's own accepted-read lease on X. Must Conflict, not park.
fn f01_child_scenario() {
    let pace = Arc::new(SharedPace::new(Config::new(1024 * 1024)).unwrap());
    let x = pace.insert(1u64).unwrap();
    let y = pace.insert(2u64).unwrap();
    let rx = pace.submit_read(x).unwrap();
    let held = pace.try_accept_read(rx, x).unwrap();
    let ry = pace.submit_read_after(y, rx, true).unwrap();

    let result = pace.write(y);
    assert_eq!(
        result.map(|lease| *lease),
        Err(Error::Conflict),
        "write behind a request depending on my accepted read must be rejected"
    );

    drop(held);
    assert_eq!(pace.poll_request(ry).unwrap(), RequestStatus::Granted);
    let lease = pace.try_accept_read(ry, y).unwrap();
    drop(lease);
    assert_eq!(pace.diagnostics().live_requests, 0);
    pace.retire_request(rx).unwrap();
    pace.retire_request(ry).unwrap();
    pace.destroy(x).unwrap();
    pace.destroy(y).unwrap();
    assert_eq!(pace.close_poll(), Ok(()));
}

#[test]
fn f01_accepted_read_owner_blocks_transitive_wait() {
    if std::env::var_os("PACE_F01_CHILD").is_some() {
        f01_child_scenario();
        return;
    }
    run_watchdogged(
        "f01_accepted_read_owner_blocks_transitive_wait",
        "PACE_F01_CHILD",
    );
}

/// F02: partially released batch (read holder remains) must be visible
/// transitively through a stream transaction predecessor.
fn f02_child_scenario() {
    use pace::{ReadAccess, WriteAccess};
    let pace = Arc::new(SharedPace::new(Config::new(1024 * 1024)).unwrap());
    let x = pace.insert(10i64).unwrap();
    let y = pace.insert(20i64).unwrap();
    let sid = pace.create_stream().unwrap();
    pace.stream_append(sid, b"zz").unwrap();

    let (read_x, write_y) = pace.borrow_many((ReadAccess(x), WriteAccess(y))).unwrap();
    drop(write_y);

    let pace_t = Arc::clone(&pace);
    let t_thread =
        std::thread::spawn(move || pace_t.tx_delta_and_stream_overwrite(y, 1, sid, 0, b"a"));
    wait_for_live_requests(&pace, 2);

    let mut buf = [0u8; 1];
    let nested = pace.stream_read(sid, 0, &mut buf);
    assert_eq!(
        nested,
        Err(Error::Conflict),
        "stream read behind tx behind my partially released batch must be rejected"
    );

    drop(read_x);
    assert_eq!(t_thread.join().unwrap(), Ok(21));
    let mut all = [0u8; 2];
    pace.stream_read(sid, 0, &mut all).unwrap();
    assert_eq!(&all, b"az");
    assert_eq!(pace.diagnostics().live_requests, 0);
    pace.stream_close(sid).unwrap();
    pace.destroy(x).unwrap();
    pace.destroy(y).unwrap();
    assert_eq!(pace.close_poll(), Ok(()));
}

#[test]
fn f02_partially_released_batch_owner_blocks_transitive_wait() {
    if std::env::var_os("PACE_F02_CHILD").is_some() {
        f02_child_scenario();
        return;
    }
    run_watchdogged(
        "f02_partially_released_batch_owner_blocks_transitive_wait",
        "PACE_F02_CHILD",
    );
}

/// F03: a dependency edge added while A is parked behind ry must wake A
/// to re-prove (A -> ry -> rx -> A's held X permission).
fn f03_child_scenario() {
    let pace = Arc::new(SharedPace::new(Config::new(1024 * 1024)).unwrap());
    let x = pace.insert(1u64).unwrap();
    let y = pace.insert(2u64).unwrap();
    let held = pace.write(x).unwrap();
    let rx = pace.submit_write(x).unwrap();
    let ry = pace.submit_write(y).unwrap();

    let pace_t = Arc::clone(&pace);
    let t_thread = std::thread::spawn(move || {
        wait_for_live_requests(&pace_t, 3);
        pace_t.add_request_dependency(rx, ry, true)
    });

    let result = pace.read(y);
    assert_eq!(
        result.map(|lease| *lease),
        Err(Error::Conflict),
        "late dependency edge must invalidate the parked wait proof"
    );
    assert_eq!(t_thread.join().unwrap(), Ok(()));

    drop(held);
    assert_eq!(pace.poll_request(rx).unwrap(), RequestStatus::Granted);
    let lx = pace.try_accept_write(rx, x).unwrap();
    drop(lx);
    assert_eq!(pace.poll_request(ry).unwrap(), RequestStatus::Granted);
    let ly = pace.try_accept_write(ry, y).unwrap();
    drop(ly);
    assert_eq!(pace.diagnostics().live_requests, 0);
    pace.retire_request(rx).unwrap();
    pace.retire_request(ry).unwrap();
    pace.destroy(x).unwrap();
    pace.destroy(y).unwrap();
    assert_eq!(pace.close_poll(), Ok(()));
}

#[test]
fn f03_late_dependency_edge_wakes_parked_proof() {
    if std::env::var_os("PACE_F03_CHILD").is_some() {
        f03_child_scenario();
        return;
    }
    run_watchdogged(
        "f03_late_dependency_edge_wakes_parked_proof",
        "PACE_F03_CHILD",
    );
}

/// F04: a nonconflicting queue predecessor (read Y vs my read Y) must not
/// be traversed; my real blocker is a third thread's write lease on Z,
/// released independently. The nested batch must succeed.
fn f04_child_scenario() {
    use pace::{ReadAccess, WriteAccess};
    use std::sync::mpsc;
    let pace = Arc::new(SharedPace::new(Config::new(1024 * 1024)).unwrap());
    let x = pace.insert(1u64).unwrap();
    let y = pace.insert(2u64).unwrap();
    let z = pace.insert(3u64).unwrap();

    let held_x = pace.write(x).unwrap();

    let pace_t1 = Arc::clone(&pace);
    let t1 = std::thread::spawn(move || {
        pace_t1
            .borrow_many((WriteAccess(x), ReadAccess(y)))
            .map(|(w, r)| (*w, *r))
    });
    wait_for_live_requests(&pace, 1);

    let (acquired_tx, acquired_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let pace_t2 = Arc::clone(&pace);
    let t2 = std::thread::spawn(move || {
        let lease_z = pace_t2.write(z).unwrap();
        acquired_tx.send(()).unwrap();
        let _ = release_rx.recv();
        drop(lease_z);
    });
    acquired_rx.recv().unwrap();

    let pace_helper = Arc::clone(&pace);
    let helper = std::thread::spawn(move || {
        wait_for_live_requests(&pace_helper, 2);
        let _ = release_tx.send(());
    });

    let result = pace.borrow_many((ReadAccess(y), ReadAccess(z)));
    assert!(
        result.is_ok(),
        "independent nested batch must not be falsely rejected with Conflict"
    );
    drop(result.unwrap());
    helper.join().unwrap();
    t2.join().unwrap();

    drop(held_x);
    assert_eq!(t1.join().unwrap(), Ok((1, 2)));
    assert_eq!(pace.diagnostics().live_requests, 0);
    pace.destroy(x).unwrap();
    pace.destroy(y).unwrap();
    pace.destroy(z).unwrap();
    assert_eq!(pace.close_poll(), Ok(()));
}

#[test]
fn f04_nonconflicting_predecessor_is_not_traversed() {
    if std::env::var_os("PACE_F04_CHILD").is_some() {
        f04_child_scenario();
        return;
    }
    run_watchdogged(
        "f04_nonconflicting_predecessor_is_not_traversed",
        "PACE_F04_CHILD",
    );
}
