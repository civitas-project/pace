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
