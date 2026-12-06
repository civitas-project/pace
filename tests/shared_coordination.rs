use std::sync::Barrier;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use pace::{Config, Error, ReadAccess, RequestStatus, SharedPace, WriteAccess};

#[test]
fn deferred_write_is_not_granted_while_fast_reader_holds_permission() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert(42u64).unwrap();
    let read = pace.read(h).unwrap();
    let writer = pace.submit_write(h).unwrap();
    assert_eq!(pace.poll_request(writer).unwrap(), RequestStatus::Pending);
    drop(read);
    assert_eq!(pace.poll_request(writer).unwrap(), RequestStatus::Granted);
    pace.cancel_request(writer).unwrap();
    pace.retire_request(writer).unwrap();
    pace.destroy(h).unwrap();
    pace.try_close().unwrap();
}

#[test]
fn wrong_target_accept_does_not_authorize_blocked_request() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let a = pace.insert(1u64).unwrap();
    let b = pace.insert(2u64).unwrap();
    let read = pace.read(a).unwrap();
    let writer = pace.submit_write(a).unwrap();
    assert_eq!(
        pace.try_accept_write(writer, b).unwrap_err(),
        Error::Conflict
    );
    pace.help_pending(128);
    assert_eq!(pace.poll_request(writer).unwrap(), RequestStatus::Pending);
    drop(read);
    pace.cancel_request(writer).unwrap();
    pace.retire_request(writer).unwrap();
    pace.destroy(a).unwrap();
    pace.destroy(b).unwrap();
    pace.try_close().unwrap();
}

#[test]
fn helping_grants_object_request_after_fast_reader_releases() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert(42u64).unwrap();
    let read = pace.read(h).unwrap();
    let writer = pace.submit_write(h).unwrap();
    assert_eq!(pace.help_pending(32), 0);
    drop(read);
    assert_eq!(pace.poll_request(writer).unwrap(), RequestStatus::Granted);
    pace.cancel_request(writer).unwrap();
    pace.retire_request(writer).unwrap();
    pace.destroy(h).unwrap();
    pace.try_close().unwrap();
}

#[test]
fn granted_deferred_read_blocks_fast_writer() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert(7u64).unwrap();
    let request = pace.submit_read(h).unwrap();
    assert_eq!(pace.poll_request(request).unwrap(), RequestStatus::Granted);
    assert_eq!(pace.try_write(h).unwrap_err(), Error::Conflict);
    let read = pace.try_accept_read(request, h).unwrap();
    assert_eq!(*read, 7);
    drop(read);
    pace.retire_request(request).unwrap();
    pace.destroy(h).unwrap();
    pace.try_close().unwrap();
}

#[test]
fn parallel_readers_concurrent_and_writer_exclusion() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert(42u64).unwrap();
    let readers = if cfg!(miri) { 3 } else { 4 };
    let barrier = Barrier::new(readers);

    thread::scope(|s| {
        for _ in 0..readers {
            s.spawn(|| {
                let lease = pace.read(h).unwrap();
                assert_eq!(*lease, 42);
                assert_eq!(pace.try_write(h).unwrap_err(), Error::Conflict);
                barrier.wait();
            });
        }
    });

    {
        let mut w = pace.write(h).unwrap();
        *w = 99;
        assert_eq!(pace.try_read(h).unwrap_err(), Error::Conflict);
        assert_eq!(pace.try_write(h).unwrap_err(), Error::Conflict);
    }

    assert_eq!(pace.with_read(h, |v| *v).unwrap(), 99);
    pace.try_close().unwrap();
}

#[test]
fn pending_writer_barrier_blocks_late_readers() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert(10usize).unwrap();
    let first_reader_holding = Barrier::new(2);
    let writer_finished_stage = AtomicUsize::new(0);

    thread::scope(|s| {
        let pace_ref = &pace;
        let barrier_ref = &first_reader_holding;
        let stage_ref = &writer_finished_stage;

        let t1 = s.spawn(move || {
            let r = pace_ref.read(h).unwrap();
            barrier_ref.wait();
            // Hold read lease until writer has blocked in the target queue.
            while pace_ref.try_read(h).is_ok() {
                // Spin briefly / yield until the writer request registers in TargetQueue
                // and enforces the pending-writer barrier.
                thread::yield_now();
            }
            assert_eq!(*r, 10);
            drop(r);
        });

        let t2 = s.spawn(move || {
            barrier_ref.wait();
            let mut w = pace_ref.write(h).unwrap();
            *w = 77;
            stage_ref.store(1, Ordering::Release);
        });

        t1.join().unwrap();
        t2.join().unwrap();
    });

    assert_eq!(writer_finished_stage.load(Ordering::Acquire), 1);
    assert_eq!(pace.with_read(h, |v| *v).unwrap(), 77);
    pace.try_close().unwrap();
}

#[test]
fn multi_resource_borrow_many_reverse_order_zero_deadlock() {
    let pace = SharedPace::new(Config::new(512 * 1024)).unwrap();
    let a = pace.insert(1u64).unwrap();
    let b = pace.insert(2u64).unwrap();

    // Intra-request conflict on same object rejected atomically.
    assert_eq!(
        pace.borrow_many((WriteAccess(a), ReadAccess(a)))
            .unwrap_err(),
        Error::Conflict
    );

    let iters = if cfg!(miri) { 8 } else { 40 };
    thread::scope(|s| {
        s.spawn(|| {
            for _ in 0..iters {
                let (mut la, mut lb) = pace.borrow_many((WriteAccess(a), WriteAccess(b))).unwrap();
                *la += 1;
                *lb += 1;
            }
        });
        s.spawn(|| {
            for _ in 0..iters {
                let (mut lb, mut la) = pace.borrow_many((WriteAccess(b), WriteAccess(a))).unwrap();
                *la += 2;
                *lb += 3;
            }
        });
    });

    assert_eq!(pace.with_read(a, |v| *v).unwrap(), 1 + 3 * iters);
    assert_eq!(pace.with_read(b, |v| *v).unwrap(), 2 + 4 * iters);
    pace.try_close().unwrap();
}

#[test]
fn deferred_request_submit_poll_cancel_accept_and_dep() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert(5u32).unwrap();

    let w1 = pace.submit_write(h).unwrap();
    assert_eq!(pace.poll_request(w1).unwrap(), RequestStatus::Granted);

    // Dependent read blocked until `w1` commits with success.
    let r_after = pace.submit_read_after(h, w1, true).unwrap();
    assert_eq!(pace.poll_request(r_after).unwrap(), RequestStatus::Pending);

    // Wrong access kind / wrong target rejected on try_accept.
    assert_eq!(pace.try_accept_read(w1, h).unwrap_err(), Error::Conflict);

    {
        let mut lease = pace.try_accept_write(w1, h).unwrap();
        assert_eq!(pace.poll_request(w1).unwrap(), RequestStatus::Accepted);
        // Accepted requests cannot be canceled.
        assert_eq!(pace.cancel_request(w1).unwrap_err(), Error::Conflict);
        *lease = 123;
    }

    assert_eq!(
        pace.poll_request(w1).unwrap(),
        RequestStatus::Committed(Ok(()))
    );
    assert_eq!(pace.poll_request(r_after).unwrap(), RequestStatus::Granted);
    {
        let r_lease = pace.try_accept_read(r_after, h).unwrap();
        assert_eq!(*r_lease, 123);
    }
    assert_eq!(
        pace.poll_request(r_after).unwrap(),
        RequestStatus::Committed(Ok(()))
    );

    // Canceling a granted request cascades to a dependent read requiring success.
    let w2 = pace.submit_write(h).unwrap();
    let r_dep = pace.submit_read_after(h, w2, true).unwrap();
    pace.cancel_request(w2).unwrap();
    assert_eq!(pace.poll_request(w2).unwrap(), RequestStatus::Canceled);
    assert_eq!(pace.poll_request(r_dep).unwrap(), RequestStatus::Canceled);

    pace.retire_request(w1).unwrap();
    pace.retire_request(r_after).unwrap();
    pace.retire_request(w2).unwrap();
    pace.retire_request(r_dep).unwrap();
    pace.destroy(h).unwrap();
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
    pace.try_close().unwrap();
}

#[test]
fn close_wakes_blocked_waiter_and_close_poll_completes_after_release() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert(55u64).unwrap();
    let holder_entered = Barrier::new(2);

    thread::scope(|s| {
        let mut w_opt = Some(pace.write(h).unwrap());
        let p_ref = &pace;
        let b_ref = &holder_entered;

        let waiter = s.spawn(move || {
            b_ref.wait();
            p_ref.read(h).map(|_| ())
        });

        holder_entered.wait();
        for _ in 0..8 {
            thread::yield_now();
        }
        #[cfg(not(miri))]
        thread::sleep(std::time::Duration::from_millis(5));
        // Now waiter is blocked or has queued a Pending read; closing wakes waiters.
        assert_eq!(p_ref.close_poll(), Err(Error::IncompleteClose));
        let w = w_opt.take().unwrap();
        assert_eq!(*w, 55);
        drop(w);

        assert_eq!(waiter.join().unwrap(), Err(Error::Closed));
    });

    pace.close_poll().unwrap();
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
}

#[cfg_attr(miri, ignore)]
#[test]
fn forgotten_shared_lease_blocks_close_and_retains_cleanly() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert(vec![1u8, 2, 3]).unwrap();
    let lease = pace.read(h).unwrap();
    assert_eq!(&*lease, &[1, 2, 3]);
    std::mem::forget(lease);

    let err = pace.try_close().unwrap_err();
    assert_eq!(err.error, Error::IncompleteClose);
    assert!(err.root.charged() > 0);
    drop(err.root);
}

#[cfg(not(miri))]
#[test]
fn compile_fail_guards_shared_send_sync_bounds() {
    use std::fs;
    use std::path::PathBuf;
    use std::process::Command;

    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let src_lib = manifest_dir.join("src/lib.rs");
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_owned());
    let work_dir = std::env::temp_dir().join(format!(
        "pace_m4a_cf_{}_{:?}",
        std::process::id(),
        thread::current().id()
    ));
    fs::create_dir_all(&work_dir).unwrap();
    let rlib_path = work_dir.join("libpace.rlib");

    let build = Command::new(&rustc)
        .arg("--edition=2024")
        .arg("--crate-type=lib")
        .arg("--crate-name=pace")
        .arg("-o")
        .arg(&rlib_path)
        .arg(&src_lib)
        .output()
        .unwrap();
    assert!(
        build.status.success(),
        "building libpace.rlib failed: {}",
        String::from_utf8_lossy(&build.stderr)
    );

    let cases: &[(&str, &str)] = &[
        (
            "reject_transfer_read_lease",
            r#"
            use pace::{Config, SharedPace};
            fn main() {
                let p = SharedPace::new(Config::new(65536)).unwrap();
                let h = p.insert(1u64).unwrap();
                let lease = p.read(h).unwrap();
                std::thread::scope(|s| { s.spawn(move || drop(lease)); });
            }
            "#,
        ),
        (
            "reject_transfer_write_lease",
            r#"
            use pace::{Config, SharedPace};
            fn main() {
                let p = SharedPace::new(Config::new(65536)).unwrap();
                let h = p.insert(1u64).unwrap();
                let lease = p.write(h).unwrap();
                std::thread::scope(|s| { s.spawn(move || drop(lease)); });
            }
            "#,
        ),
        (
            "reject_rc_in_shared_insert",
            r#"
            use std::rc::Rc;
            use pace::{Config, SharedPace};
            fn main() {
                let p = SharedPace::new(Config::new(65536)).unwrap();
                let _ = p.insert(Rc::new(1u8));
            }
            "#,
        ),
        (
            "reject_cell_not_sync_in_shared_insert",
            r#"
            use std::cell::Cell;
            use pace::{Config, SharedPace};
            fn main() {
                let p = SharedPace::new(Config::new(65536)).unwrap();
                let _ = p.insert(Cell::new(1u8));
            }
            "#,
        ),
        (
            "reject_rc_in_shared_insert_movable",
            r#"
            use std::rc::Rc;
            use pace::{Config, SharedPace};
            fn main() {
                let p = SharedPace::new(Config::new(65536)).unwrap();
                let _ = p.insert_movable(Rc::new(1u8));
            }
            "#,
        ),
        (
            "reject_deref_mut_on_pinned_shared_write_lease",
            r#"
            use std::marker::PhantomPinned;
            use pace::{Config, SharedPace};
            struct Pinned(u8, PhantomPinned);
            unsafe impl Send for Pinned {}
            unsafe impl Sync for Pinned {}
            fn main() {
                let p = SharedPace::new(Config::new(65536)).unwrap();
                let h = p.insert(Pinned(1, PhantomPinned)).unwrap();
                let mut w = p.write(h).unwrap();
                w.0 = 2;
            }
            "#,
        ),
    ];

    for (idx, (name, code)) in cases.iter().enumerate() {
        let src = work_dir.join(format!("cf_{idx}_{name}.rs"));
        let bin = work_dir.join(format!("cf_{idx}_{name}"));
        fs::write(&src, code).unwrap();
        let out = Command::new(&rustc)
            .arg("--edition=2024")
            .arg("--extern")
            .arg(format!("pace={}", rlib_path.display()))
            .arg("-o")
            .arg(&bin)
            .arg(&src)
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "compile-fail case {name} unexpectedly compiled!"
        );
    }

    let _ = fs::remove_dir_all(&work_dir);
}
