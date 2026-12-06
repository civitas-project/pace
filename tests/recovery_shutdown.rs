use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use pace::{Config, Error, LifecyclePhase, LocalPace, ReadAccess, SharedPace, WriteAccess};

#[test]
fn close_during_destructor_retains_active_cleanup() {
    struct BlockingDrop {
        entered: std::sync::mpsc::Sender<()>,
        resume: std::sync::mpsc::Receiver<()>,
    }
    impl Drop for BlockingDrop {
        fn drop(&mut self) {
            self.entered.send(()).unwrap();
            self.resume.recv().unwrap();
        }
    }
    let pace = Arc::new(SharedPace::new(Config::new(256 * 1024)).unwrap());
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let h = pace
        .insert(std::sync::Mutex::new(BlockingDrop {
            entered: entered_tx,
            resume: resume_rx,
        }))
        .unwrap();
    let p = pace.clone();
    let worker = thread::spawn(move || p.destroy(h));
    entered_rx.recv().unwrap();
    assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
    resume_tx.send(()).unwrap();
    worker.join().unwrap().unwrap();
    pace.close_poll().unwrap();
}

#[test]
fn nested_read_with_pending_writer_rejects_self_block() {
    let shared = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = shared.insert(1u64).unwrap();
    let read = shared.read(h).unwrap();
    let writer = shared.submit_write(h).unwrap();
    assert_eq!(shared.read(h).unwrap_err(), Error::Conflict);
    assert_eq!(
        shared.borrow_many(ReadAccess(h)).unwrap_err(),
        Error::Conflict
    );
    shared.cancel_request(writer).unwrap();
    shared.retire_request(writer).unwrap();
    drop(read);
    shared.destroy(h).unwrap();
    shared.try_close().unwrap();
}

#[test]
fn effect_aware_reentrancy_allows_independent_and_rejects_self_blocking() {
    // LocalPace reentrancy
    let local = LocalPace::new(Config::new(256 * 1024)).unwrap();
    let la = local.insert(10u64).unwrap();
    let lb = local.insert(20u64).unwrap();
    local
        .with_write_unpin(la, |a| {
            *a += 5;
            local.with_write_unpin(lb, |b| *b += 7).unwrap();
            assert_eq!(local.read(la).unwrap_err(), Error::Conflict);
            assert_eq!(local.write(la).unwrap_err(), Error::Conflict);
        })
        .unwrap();
    assert_eq!(local.with_read(la, |v| *v).unwrap(), 15);
    assert_eq!(local.with_read(lb, |v| *v).unwrap(), 27);
    local.try_close().unwrap();

    // SharedPace blocking self-conflict rejection
    let shared = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let sa = shared.insert(1u64).unwrap();
    let sb = shared.insert(2u64).unwrap();

    {
        let _w = shared.write(sa).unwrap();
        // Blocking read/write/borrow_many/destroy on `sa` from same thread must
        // fail immediately (`Error::Conflict`) instead of self-deadlocking!
        assert_eq!(shared.read(sa).unwrap_err(), Error::Conflict);
        assert_eq!(shared.write(sa).unwrap_err(), Error::Conflict);
        assert_eq!(
            shared
                .borrow_many((ReadAccess(sb), WriteAccess(sa)))
                .unwrap_err(),
            Error::Conflict
        );
        // Reentrant independent read/write on `sb` succeeds cleanly.
        shared.with_write_unpin(sb, |b| *b += 10).unwrap();
    }

    {
        let _r = shared.read(sa).unwrap();
        // Read + blocking write on self -> immediate Conflict (no self-deadlock).
        assert_eq!(shared.write(sa).unwrap_err(), Error::Conflict);
        // Nested compatible read succeeds cleanly.
        assert_eq!(shared.with_read(sa, |v| *v).unwrap(), 1);
    }

    assert_eq!(shared.with_read(sb, |v| *v).unwrap(), 12);
    shared.try_close().unwrap();
}

#[test]
fn tracker_overflow_rejects_nested_blocking_and_stream_acquisition() {
    // with 33 nested read leases on this thread the reentrancy
    // tracker overflows (32 tracked entries + untracked leases). Every
    // blocking nested acquisition must fail closed with immediate
    // `Conflict`, including the stream entry points, which wait in
    // `wait_coord` and previously had no overflow gate, while
    // non-blocking fast/try paths remain available. Dropping the
    // overflow lease restores normal acquisition.
    let shared = SharedPace::new(Config::new(1024 * 1024)).unwrap();
    let mut objects = Vec::new();
    for value in 0..40u64 {
        objects.push(shared.insert(value).unwrap());
    }
    let stream = shared.create_stream().unwrap();
    shared.stream_append(stream, b"hello").unwrap();

    // Acquire the leases first (fast reads succeed while uncontended),
    // then submit the pending writer behind the held read on
    // objects[0] so nested reads on it are contended.
    let mut leases = Vec::new();
    for handle in &objects[..33] {
        leases.push(shared.read(*handle).unwrap());
    }
    // 33 leases held: the 33rd token is untracked, tracker overflowed.
    let pending_writer = shared.submit_write(objects[0]).unwrap();

    // Blocking single/batch/tx acquisition fails closed (no hang).
    assert_eq!(shared.read(objects[0]).unwrap_err(), Error::Conflict);
    assert_eq!(shared.write(objects[32]).unwrap_err(), Error::Conflict);
    assert_eq!(
        shared.borrow_many(ReadAccess(objects[0])).unwrap_err(),
        Error::Conflict
    );
    let delta_target = shared.insert(1i64).unwrap();
    assert_eq!(
        shared
            .tx_delta_and_stream_overwrite(delta_target, 1, stream, 0, b"x")
            .unwrap_err(),
        Error::Conflict
    );
    // Stream blocking entry points fail closed too (hole).
    let mut buf = [0u8; 5];
    assert_eq!(
        shared.stream_read(stream, 0, &mut buf).unwrap_err(),
        Error::Conflict
    );
    assert_eq!(
        shared.stream_overwrite(stream, 0, b"x").unwrap_err(),
        Error::Conflict
    );
    assert_eq!(
        shared.stream_append(stream, b"!").unwrap_err(),
        Error::Conflict
    );
    assert_eq!(
        shared.stream_insert(stream, 0, b"!").unwrap_err(),
        Error::Conflict
    );
    assert_eq!(
        shared.stream_remove(stream, 0, 1).unwrap_err(),
        Error::Conflict
    );
    assert_eq!(
        shared.stream_resize(stream, 3, b'.').unwrap_err(),
        Error::Conflict
    );
    // Non-blocking paths do not wait, so they stay available; the lease
    // they mint is untracked but compounds the fail-closed state.
    assert!(shared.try_read(objects[39]).is_ok());
    let deferred = shared.submit_read(objects[38]).unwrap();
    assert_eq!(
        shared.poll_request(deferred).unwrap(),
        pace::RequestStatus::Granted
    );
    drop(shared.try_accept_read(deferred, objects[38]).unwrap());
    shared.retire_request(deferred).unwrap();

    // Dropping the overflow lease restores blocking acquisition.
    drop(leases.pop().unwrap());
    let mut buf = [0u8; 5];
    shared.stream_read(stream, 0, &mut buf).unwrap();
    assert_eq!(&buf, b"hello");
    shared.stream_append(stream, b"!").unwrap();
    assert_eq!(shared.stream_len(stream).unwrap(), 6);

    shared.cancel_request(pending_writer).unwrap();
    shared.retire_request(pending_writer).unwrap();
    drop(leases);
    shared.stream_close(stream).unwrap();
    shared.destroy(delta_target).unwrap();
    for handle in objects {
        shared.destroy(handle).unwrap();
    }
    shared.try_close().unwrap();
}

#[test]
fn destructor_reentrant_access_respects_active_vs_closing_boundaries() {
    struct CleanupChild {
        root: Arc<SharedPace>,
        sibling: pace::Handle<u64>,
        self_check: Arc<AtomicUsize>,
    }
    impl Drop for CleanupChild {
        fn drop(&mut self) {
            // Sibling read allowed if root is Active; during Closing returns Closed or Conflict.
            if self.root.diagnostics().phase == LifecyclePhase::Active {
                let val = self.root.with_read(self.sibling, |v| *v).unwrap();
                self.self_check.store(val as usize, Ordering::SeqCst);
            } else {
                // Restricted cleanup admission during close: ordinary insert forbidden.
                assert_eq!(self.root.insert(99u8).unwrap_err().error, Error::Closed);
            }
        }
    }

    let root = Arc::new(SharedPace::new(Config::new(256 * 1024)).unwrap());
    let sibling = root.insert(77u64).unwrap();
    let observed = Arc::new(AtomicUsize::new(0));
    let child = root
        .insert(CleanupChild {
            root: Arc::clone(&root),
            sibling,
            self_check: Arc::clone(&observed),
        })
        .unwrap();

    // Active-phase destroy allows independent sibling read inside Drop.
    root.destroy(child).unwrap();
    assert_eq!(observed.load(Ordering::SeqCst), 77);

    // Closing-phase destroy rejects ordinary admission inside Drop cleanly.
    let child2 = root
        .insert(CleanupChild {
            root: Arc::clone(&root),
            sibling,
            self_check: Arc::clone(&observed),
        })
        .unwrap();
    let _ = child2;
    root.close_poll().unwrap();
    assert_eq!(root.diagnostics().phase, LifecyclePhase::Closed);
    assert_eq!((root.charged(), root.outstanding()), (0, 0));
}

#[cfg_attr(miri, ignore)]
#[test]
fn panic_isolation_quarantines_without_replay_and_reports_diagnostics() {
    let bomb_drops = Arc::new(AtomicUsize::new(0));
    #[derive(Debug)]
    struct PanicDrop(Arc<AtomicUsize>);
    impl Drop for PanicDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
            panic!("destructor failure");
        }
    }

    let pace = Arc::new(SharedPace::new(Config::new(256 * 1024)).unwrap());
    let bomb = pace.insert(PanicDrop(Arc::clone(&bomb_drops))).unwrap();
    let healthy = pace.insert(500u64).unwrap();

    // Panic in `bomb` drop is caught, quarantined, and NEVER replayed.
    assert_eq!(pace.destroy(bomb), Err(Error::Quarantined));
    assert_eq!(bomb_drops.load(Ordering::SeqCst), 1);
    assert_eq!(pace.destroy(bomb), Err(Error::Quarantined));
    assert_eq!(pace.read(bomb).unwrap_err(), Error::Quarantined);
    assert_eq!(bomb_drops.load(Ordering::SeqCst), 1);

    // Unaffected healthy sibling continues working normally.
    pace.with_write_unpin(healthy, |v| *v += 1).unwrap();
    assert_eq!(pace.with_read(healthy, |v| *v).unwrap(), 501);

    // Worker closure panic also caught cleanly without poisoning SharedPace.
    let job_entered = Arc::new(AtomicUsize::new(0));
    let je = Arc::clone(&job_entered);
    pace.submit_job(0, move |_| {
        je.fetch_add(1, Ordering::SeqCst);
        panic!("worker job failure");
    })
    .unwrap();
    while job_entered.load(Ordering::SeqCst) == 0 {
        thread::yield_now();
    }
    while pace.diagnostics().phase == LifecyclePhase::Active
        && pace.with_read(healthy, |v| *v).unwrap() != 501
    {
        thread::yield_now();
    }

    // Check diagnostics distinguish quarantine vs active obligations.
    let diag = pace.diagnostics();
    assert_eq!(diag.phase, LifecyclePhase::Active);
    assert_eq!(diag.quarantined_objects, 1);
    assert_eq!(diag.quarantined_pages, 1);
    assert!(diag.retained_charged_bytes > 0);

    // Wait until worker finishes unwinding & `close_poll()` has cleaned `healthy`.
    while pace.close_poll() == Err(Error::IncompleteClose) && pace.diagnostics().live_objects > 1 {
        thread::yield_now();
    }
    let diag_after = pace.diagnostics();
    assert_eq!(diag_after.phase, LifecyclePhase::Closing);
    assert_eq!(diag_after.quarantined_objects, 1);
    assert_eq!(diag_after.live_objects, 1); // only `bomb` retained, `healthy` was cleaned up!
    assert_eq!(bomb_drops.load(Ordering::SeqCst), 1);
}

#[test]
fn cross_object_multi_effect_nested_cycles_reject_before_waiting() {
    // a read lease on A plus a pending writer on A makes every
    // multi-effect blocking acquisition touching A (in either effect
    // order, and the cross-engine transaction) reject immediately
    // instead of registering and waiting on its own blocker.
    let shared = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let a = shared.insert(1u64).unwrap();
    let b = shared.insert(2u64).unwrap();
    let d = shared.insert(10i64).unwrap();
    let stream = shared.create_stream().unwrap();
    shared.stream_append(stream, b"x").unwrap();

    let read_a = shared.read(a).unwrap();
    let writer = shared.submit_write(a).unwrap();
    assert_eq!(
        shared
            .borrow_many((WriteAccess(b), ReadAccess(a)))
            .unwrap_err(),
        Error::Conflict
    );
    assert_eq!(
        shared
            .borrow_many((ReadAccess(a), WriteAccess(b)))
            .unwrap_err(),
        Error::Conflict
    );

    let read_d = shared.read(d).unwrap();
    assert_eq!(
        shared
            .tx_delta_and_stream_overwrite(d, 1, stream, 0, b"x")
            .unwrap_err(),
        Error::Conflict
    );

    shared.cancel_request(writer).unwrap();
    shared.retire_request(writer).unwrap();
    drop((read_a, read_d));
    shared.stream_close(stream).unwrap();
    shared.destroy(a).unwrap();
    shared.destroy(b).unwrap();
    shared.destroy(d).unwrap();
    shared.try_close().unwrap();
}

#[test]
fn batch_held_nesting_policy_is_pinned() {
    // pin: borrow_many leases mark their targets slow-queued, so
    // any nested acquisition of a batch-held target takes the slow
    // path and is rejected immediately, compatible reads included.
    // (A single fast-path lease on the same slot does not set the slow
    // bit, so its compatible nested read succeeds on the fast path;
    // see effect_aware_reentrancy_allows_independent_and_rejects_self_blocking.)
    // The blanket rejection is conservative by design: it never waits
    // with an own blocker, even though a queue-aware
    // check could admit the read when no writer is queued behind it.
    let shared = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let a = shared.insert(1u64).unwrap();
    let b = shared.insert(2u64).unwrap();
    let (read_a, write_b) = shared.borrow_many((ReadAccess(a), WriteAccess(b))).unwrap();

    assert_eq!(shared.with_read(a, |v| *v).unwrap_err(), Error::Conflict);
    assert_eq!(
        shared.borrow_many(ReadAccess(a)).unwrap_err(),
        Error::Conflict
    );
    assert_eq!(shared.write(b).unwrap_err(), Error::Conflict);
    assert_eq!(shared.read(b).unwrap_err(), Error::Conflict);

    drop((read_a, write_b));
    shared.try_close().unwrap();
}

#[test]
fn callback_cycles_inside_with_write_reject_self_conflicts() {
    // inside a with_write callback (same thread, lease held),
    // self-conflicting transaction/destroy/group-destroy calls reject
    // immediately while independent object destruction proceeds.
    let shared = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = shared.insert(5i64).unwrap();
    let idle = shared.insert(9u64).unwrap();
    let grouped = shared.insert(11u64).unwrap();
    let stream = shared.create_stream().unwrap();
    shared.stream_append(stream, b"x").unwrap();

    shared
        .with_write_unpin(h, |v| {
            *v += 1;
            assert_eq!(
                shared
                    .tx_delta_and_stream_overwrite(h, 1, stream, 0, b"x")
                    .unwrap_err(),
                Error::Conflict
            );
            assert_eq!(shared.destroy(h).unwrap_err(), Error::Conflict);
            assert_eq!(
                shared.group_destroy(&[h.any(), grouped.any()]).unwrap_err(),
                Error::Conflict
            );
            shared.destroy(idle).unwrap();
        })
        .unwrap();

    assert_eq!(shared.with_read(h, |v| *v).unwrap(), 6);
    shared.destroy(grouped).unwrap();
    shared.destroy(h).unwrap();
    shared.stream_close(stream).unwrap();
    shared.try_close().unwrap();
}

#[test]
fn destructor_callback_nested_cycles_record_conflicts() {
    // a destructor running on a thread that holds a read lease
    // with a pending writer behind it observes immediate Conflict for
    // nested read/write on the held slot, while an independent nested
    // read succeeds. Codes: 1 = Ok, 2 = Conflict, 3 = other error.
    struct Probe {
        pace: Arc<SharedPace>,
        a: pace::Handle<u64>,
        b: pace::Handle<u64>,
        read_a: Arc<AtomicUsize>,
        write_a: Arc<AtomicUsize>,
        read_b: Arc<AtomicUsize>,
    }
    fn code(result: Result<(), Error>) -> usize {
        match result {
            Ok(()) => 1,
            Err(Error::Conflict) => 2,
            Err(_) => 3,
        }
    }
    impl Drop for Probe {
        fn drop(&mut self) {
            let read_a = code(self.pace.read(self.a).map(|_| ()));
            self.read_a.store(read_a, Ordering::SeqCst);
            let write_a = code(self.pace.write(self.a).map(|_| ()));
            self.write_a.store(write_a, Ordering::SeqCst);
            let read_b = code(self.pace.read(self.b).map(|_| ()));
            self.read_b.store(read_b, Ordering::SeqCst);
        }
    }

    let pace = Arc::new(SharedPace::new(Config::new(256 * 1024)).unwrap());
    let a = pace.insert(1u64).unwrap();
    let b = pace.insert(2u64).unwrap();
    let read_a = Arc::new(AtomicUsize::new(0));
    let write_a = Arc::new(AtomicUsize::new(0));
    let read_b = Arc::new(AtomicUsize::new(0));
    let probe = pace
        .insert(Probe {
            pace: Arc::clone(&pace),
            a,
            b,
            read_a: Arc::clone(&read_a),
            write_a: Arc::clone(&write_a),
            read_b: Arc::clone(&read_b),
        })
        .unwrap();

    let held = pace.read(a).unwrap();
    let writer = pace.submit_write(a).unwrap();
    pace.destroy(probe).unwrap();

    assert_eq!(read_a.load(Ordering::SeqCst), 2);
    assert_eq!(write_a.load(Ordering::SeqCst), 2);
    assert_eq!(read_b.load(Ordering::SeqCst), 1);

    pace.cancel_request(writer).unwrap();
    pace.retire_request(writer).unwrap();
    drop(held);
    pace.destroy(a).unwrap();
    pace.destroy(b).unwrap();
    pace.close_poll().unwrap();
}

#[test]
fn close_poll_nested_inside_lease_callback_does_not_self_wait() {
    // shutdown schedule: close_poll from a thread holding a write
    // lease returns IncompleteClose immediately (the held object is
    // skipped, idle objects are destroyed), the lease stays usable,
    // and close completes once the lease drops.
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let held = pace.insert(1u64).unwrap();
    let other = pace.insert(2u64).unwrap();
    let mut lease = pace.write(held).unwrap();

    assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
    assert_eq!(pace.diagnostics().live_objects, 1);
    *lease = 42;

    drop(lease);
    pace.close_poll().unwrap();
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
    let _ = other;
}

#[test]
fn spawned_retained_lease_blocks_close_until_holder_thread_drops_it() {
    // a lease retained on a spawned thread keeps phase Closing
    // (idle objects still destroyed, new work Closed) until the holder
    // thread itself drops it; close then completes. Channel-synced, no
    // sleeps.
    let pace = Arc::new(SharedPace::new(Config::new(256 * 1024)).unwrap());
    let held = pace.insert(1u64).unwrap();
    let other = pace.insert(2u64).unwrap();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let holder = {
        let pace = Arc::clone(&pace);
        thread::spawn(move || {
            let lease = pace.write(held).unwrap();
            ready_tx.send(()).unwrap();
            resume_rx.recv().unwrap();
            // Closing rejects new work but the retained lease is usable
            // until dropped on this thread.
            assert_eq!(pace.read(other).unwrap_err(), Error::Closed);
            drop(lease);
        })
    };
    ready_rx.recv().unwrap();

    assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
    assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
    assert_eq!(pace.diagnostics().phase, LifecyclePhase::Closing);
    assert_eq!(pace.diagnostics().live_objects, 1);

    resume_tx.send(()).unwrap();
    holder.join().unwrap();
    pace.close_poll().unwrap();
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
}

#[test]
fn dual_close_poll_second_caller_returns_incomplete_immediately() {
    // while one close_poll caller is paused inside a destructor
    // (holding the close-progress claim), a concurrent close_poll
    // returns IncompleteClose immediately instead of blocking or
    // double-destroying; the first caller then completes the close.
    use std::time::Duration;

    struct GatedDrop {
        entered: std::sync::mpsc::Sender<()>,
        resume: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }
    impl Drop for GatedDrop {
        fn drop(&mut self) {
            let _ = self.entered.send(());
            let _ = self.resume.lock().unwrap().recv();
        }
    }

    let pace = Arc::new(SharedPace::new(Config::new(256 * 1024)).unwrap());
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    pace.insert(GatedDrop {
        entered: entered_tx,
        resume: std::sync::Mutex::new(resume_rx),
    })
    .unwrap();
    pace.insert(2u64).unwrap();

    let first = {
        let pace = Arc::clone(&pace);
        thread::spawn(move || pace.close_poll())
    };
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    let second_started = std::time::Instant::now();
    assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
    assert!(
        second_started.elapsed() < Duration::from_secs(5),
        "second close_poll caller blocked"
    );

    resume_tx.send(()).unwrap();
    assert_eq!(first.join().unwrap(), Ok(()));
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
}
