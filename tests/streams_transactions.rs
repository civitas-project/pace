use std::rc::Rc;
use std::sync::Barrier;
use std::thread;

use pace::{Config, Error, LocalPace};

#[test]
fn mode_round_trip_does_not_resurrect_request_id() {
    let shared = pace::SharedPace::new(Config::new(256 * 1024)).unwrap();
    let handle = shared.insert(7u64).unwrap();
    let expired = shared.submit_read(handle).unwrap();
    shared.cancel_request(expired).unwrap();
    shared.retire_request(expired).unwrap();
    let local = shared.try_into_local().ok().unwrap();
    let shared = local.try_into_shared().ok().unwrap();
    let current = shared.submit_read(handle).unwrap();
    assert_ne!(expired, current);
    assert!(shared.poll_request(expired).is_err());
    assert_eq!(*shared.try_accept_read(current, handle).unwrap(), 7);
}

#[test]
fn overwrite_spans_more_than_sixty_four_segments() {
    let local = LocalPace::new(Config::new(256 * 1024)).unwrap();
    let stream = local.create_stream().unwrap();
    let chunk = [0u8; 256];
    for _ in 0..66 {
        local.stream_append(stream, &chunk).unwrap();
    }

    let bytes = vec![1; 65 * chunk.len()];
    let mut actual = vec![0; bytes.len()];
    local.stream_overwrite(stream, 1, &bytes).unwrap();
    local.stream_read(stream, 1, &mut actual).unwrap();
    assert_eq!(actual, bytes);

    let shared = local.try_into_shared().ok().unwrap();
    let count = shared.insert(5i64).unwrap();
    let bytes = vec![2; actual.len()];
    shared.stream_overwrite(stream, 1, &bytes).unwrap();
    shared.stream_read(stream, 1, &mut actual).unwrap();
    assert_eq!(actual, bytes);

    let bytes = vec![3; actual.len()];
    assert_eq!(
        shared.tx_delta_and_stream_overwrite(count, 2, stream, 1, &bytes),
        Ok(7)
    );
    shared.stream_read(stream, 1, &mut actual).unwrap();
    assert_eq!(actual, bytes);
    assert_eq!(*shared.read(count).unwrap(), 7);
    let mut edges = [9; 2];
    shared.stream_read(stream, 0, &mut edges[..1]).unwrap();
    shared
        .stream_read(stream, 1 + bytes.len(), &mut edges[1..])
        .unwrap();
    assert_eq!(edges, [0, 0]);
}

#[test]
fn closing_root_allows_stream_cleanup_but_rejects_new_work() {
    let pace = pace::SharedPace::new(Config::new(256 * 1024)).unwrap();
    let stream = pace.create_stream().unwrap();
    pace.stream_append(stream, b"content").unwrap();
    let a = pace.insert(1u64).unwrap();
    let b = pace.insert(2u64).unwrap();
    let retained = pace.insert(3u64).unwrap();
    let lease = pace.read(retained).unwrap();
    pace.add_dependency(a, b).unwrap();
    pace.add_dependency(b, a).unwrap();
    assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
    assert!(matches!(pace.create_stream(), Err(Error::Closed)));
    assert_eq!(pace.submit_read(retained), Err(Error::Closed));
    drop(lease);
    pace.stream_close(stream).unwrap();
    pace.remove_dependency(b, a).unwrap();
    pace.try_close().unwrap();
}

#[test]
fn closing_late_cancellation_and_retained_lease_classification() {
    // during Closing, requests canceled+retired by close phase 1
    // classify as StaleGeneration for late cancel/retire/poll, while an
    // Accepted retained lease rejects cancel/retire with Conflict
    // until it commits on drop.
    let pace = pace::SharedPace::new(Config::new(256 * 1024)).unwrap();
    let stream = pace.create_stream().unwrap();
    pace.stream_append(stream, b"content").unwrap();
    let retained = pace.insert(3u64).unwrap();
    let other = pace.insert(4u64).unwrap();

    let accepted = pace.submit_write(other).unwrap();
    let accepted_lease = pace.try_accept_write(accepted, other).unwrap();
    let retained_lease = pace.read(retained).unwrap();
    let pending = pace.submit_read(retained).unwrap();

    assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));

    // Phase 1 already canceled and retired the pending request.
    assert_eq!(pace.cancel_request(pending), Err(Error::StaleGeneration));
    assert_eq!(pace.retire_request(pending), Err(Error::StaleGeneration));
    assert_eq!(pace.poll_request(pending), Err(Error::StaleGeneration));

    // The Accepted retained lease cannot be canceled or retired.
    assert_eq!(pace.cancel_request(accepted), Err(Error::Conflict));
    assert_eq!(pace.retire_request(accepted), Err(Error::Conflict));

    drop(accepted_lease);
    assert_eq!(pace.retire_request(accepted), Ok(()));
    drop(retained_lease);

    pace.stream_close(stream).unwrap();
    pace.close_poll().unwrap();
}

#[test]
fn stale_public_ids_remain_invalid_after_registry_reclamation() {
    let pace = pace::SharedPace::new(Config::new(256 * 1024)).unwrap();
    let old = pace.insert(1i64).unwrap();
    pace.destroy(old).unwrap();
    let fresh = pace.insert(2i64).unwrap();
    assert!(matches!(pace.try_read(old), Err(Error::StaleGeneration)));
    assert_eq!(*pace.try_read(fresh).unwrap(), 2);
    let stream = pace.create_stream().unwrap();
    pace.stream_close(stream).unwrap();
    let replacement = pace.create_stream().unwrap();
    assert!(matches!(
        pace.stream_len(stream),
        Err(Error::StaleGeneration)
    ));
    assert_eq!(pace.stream_len(replacement), Ok(0));
    pace.stream_close(replacement).unwrap();
    pace.destroy(fresh).unwrap();
    pace.try_close().unwrap();
}

#[test]
fn queued_delta_overflow_cancels_required_successor() {
    let pace = pace::SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert(i64::MAX).unwrap();
    let predecessor = pace.submit_write(h).unwrap();
    let successor = pace.submit_read_after(h, predecessor, true).unwrap();
    assert!(matches!(
        pace.execute_queued_delta_i64(predecessor, h, 1),
        Err(Error::LayoutInvalid { .. })
    ));
    assert_eq!(pace.with_read(h, |v| *v).unwrap(), i64::MAX);
    assert!(matches!(
        pace.poll_request(successor).unwrap(),
        pace::RequestStatus::Canceled
    ));
}

#[test]
fn queued_delta_overflow_allows_order_only_successor() {
    let pace = pace::SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert(i64::MAX).unwrap();
    let predecessor = pace.submit_write(h).unwrap();
    let successor = pace.submit_read_after(h, predecessor, false).unwrap();
    assert!(matches!(
        pace.execute_queued_delta_i64(predecessor, h, 1),
        Err(Error::LayoutInvalid { .. })
    ));
    assert!(matches!(
        pace.poll_request(successor).unwrap(),
        pace::RequestStatus::Granted
    ));
    assert_eq!(*pace.try_accept_read(successor, h).unwrap(), i64::MAX);
}

#[test]
fn panicking_accepted_write_fails_required_successor() {
    let pace = pace::SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert(1i64).unwrap();
    let predecessor = pace.submit_write(h).unwrap();
    let successor = pace.submit_read_after(h, predecessor, true).unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _lease = pace.try_accept_write(predecessor, h).unwrap();
        panic!("callback failed");
    }));
    assert!(result.is_err());
    assert!(matches!(
        pace.poll_request(successor).unwrap(),
        pace::RequestStatus::Canceled
    ));
    pace.retire_request(successor).unwrap();
    pace.retire_request(predecessor).unwrap();
    pace.destroy(h).unwrap();
    pace.try_close().unwrap();
}

#[test]
fn panicking_accepted_read_fails_required_successor() {
    let pace = pace::SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert(1i64).unwrap();
    let predecessor = pace.submit_read(h).unwrap();
    let successor = pace.submit_read_after(h, predecessor, true).unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _lease = pace.try_accept_read(predecessor, h).unwrap();
        panic!("callback failed");
    }));
    assert!(result.is_err());
    assert!(matches!(
        pace.poll_request(successor).unwrap(),
        pace::RequestStatus::Canceled
    ));
    pace.retire_request(successor).unwrap();
    pace.retire_request(predecessor).unwrap();
    pace.destroy(h).unwrap();
    pace.try_close().unwrap();
}

#[test]
fn failed_stream_structural_ops_record_failure_and_do_not_wedge_stream() {
    // post-accept structural failures (out-of-range insert/remove,
    // oversized append) must commit as failures and retire their
    // coordination request, leaving the stream bytes untouched and the
    // stream fully usable afterwards (no wedged Accepted request).
    let pace = pace::SharedPace::new(Config::new(256 * 1024)).unwrap();
    let sid = pace.create_stream().unwrap();
    pace.stream_append(sid, b"hello").unwrap();

    assert!(pace.stream_insert(sid, 99, b"x").is_err());
    assert!(pace.stream_remove(sid, 4, 99).is_err());
    let oversized = vec![0u8; 1 << 20];
    assert!(pace.stream_append(sid, &oversized).is_err());

    assert_eq!(pace.stream_len(sid).unwrap(), 5);
    let mut buf = [0u8; 5];
    pace.stream_read(sid, 0, &mut buf).unwrap();
    assert_eq!(&buf, b"hello");

    pace.stream_append(sid, b"!").unwrap();
    assert_eq!(pace.stream_len(sid).unwrap(), 6);
    pace.stream_close(sid).unwrap();
    pace.try_close().unwrap();
}

#[test]
fn cascaded_writer_cancellation_releases_fast_path_barrier() {
    let pace = pace::SharedPace::new(Config::new(256 * 1024)).unwrap();
    let a = pace.insert(1i64).unwrap();
    let b = pace.insert(2i64).unwrap();
    let predecessor = pace.submit_write(a).unwrap();
    let successor = pace.submit_write(b).unwrap();
    pace.add_request_dependency(predecessor, successor, true)
        .unwrap();
    pace.cancel_request(predecessor).unwrap();
    assert!(matches!(
        pace.poll_request(successor).unwrap(),
        pace::RequestStatus::Canceled
    ));
    assert_eq!(*pace.try_read(b).unwrap(), 2);
    pace.retire_request(successor).unwrap();
    pace.retire_request(predecessor).unwrap();
    pace.destroy(b).unwrap();
    pace.destroy(a).unwrap();
    pace.try_close().unwrap();
}

#[test]
fn shared_stream_oracle_and_disjoint_concurrent_overwrites() {
    let pace = pace::SharedPace::new(Config::new(256 * 1024)).unwrap();
    let sid = pace.create_stream().unwrap();
    let init: Vec<u8> = (0..600usize).map(|i| (i % 199) as u8).collect();
    pace.stream_append(sid, &init).unwrap();

    let mut oracle = init.clone();
    let b = Barrier::new(2);
    thread::scope(|s| {
        let p_ref = &pace;
        let b_ref = &b;
        let left_patch = vec![0x11u8; 100];
        let right_patch = vec![0x22u8; 100];
        let t1 = s.spawn(move || {
            b_ref.wait();
            p_ref.stream_overwrite(sid, 0, &left_patch).unwrap();
        });
        let t2 = s.spawn(move || {
            b_ref.wait();
            p_ref.stream_overwrite(sid, 450, &right_patch).unwrap();
        });
        t1.join().unwrap();
        t2.join().unwrap();
    });

    oracle[0..100].fill(0x11);
    oracle[450..550].fill(0x22);

    pace.stream_insert(sid, 200, b"CROSS_SEGMENT").unwrap();
    oracle.splice(200..200, b"CROSS_SEGMENT".iter().copied());

    pace.stream_remove(sid, 50, 120).unwrap();
    oracle.drain(50..170);

    pace.stream_resize(sid, oracle.len() + 64, 0x7E).unwrap();
    oracle.resize(oracle.len() + 64, 0x7E);

    let mut actual = vec![0u8; oracle.len()];
    pace.stream_read(sid, 0, &mut actual).unwrap();
    assert_eq!(actual, oracle);

    pace.stream_close(sid).unwrap();
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
    pace.try_close().unwrap();
}

#[test]
fn checked_deltas_isolated_batches_and_cross_engine_atomic_tx() {
    let pace = pace::SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h_busy = pace.insert(10i64).unwrap();
    let h_ovf = pace.insert(i64::MAX - 1).unwrap();
    let h_ok = pace.insert(100i64).unwrap();
    let h_u = pace.insert(5u64).unwrap();

    // Checked u64 underflow rejected without mutating value.
    assert!(matches!(
        pace.apply_delta_u64(h_u, -10),
        Err(Error::LayoutInvalid { .. })
    ));
    assert_eq!(pace.with_read(h_u, |v| *v).unwrap(), 5);
    assert_eq!(pace.apply_delta_u64(h_u, 7).unwrap(), 12);

    // Isolated batch: conflict/overflow on some entries do not block independent entry.
    {
        let _busy_guard = pace.write(h_busy).unwrap();
        let results = pace.batch_isolated_deltas_i64(&[(h_busy, 1), (h_ovf, 5), (h_ok, 25)]);
        assert_eq!(results[0], Err(Error::Conflict));
        assert!(matches!(results[1], Err(Error::LayoutInvalid { .. })));
        assert_eq!(results[2], Ok(125));
    }
    assert_eq!(pace.with_read(h_busy, |v| *v).unwrap(), 10);
    assert_eq!(pace.with_read(h_ovf, |v| *v).unwrap(), i64::MAX - 1);
    assert_eq!(pace.with_read(h_ok, |v| *v).unwrap(), 125);

    // Unified cross-engine atomic transaction: delta + stream overwrite.
    let sid = pace.create_stream().unwrap();
    pace.stream_append(sid, b"aaaaaaaaaa").unwrap();

    assert_eq!(
        pace.tx_delta_and_stream_overwrite(h_ok, -25, sid, 2, b"XYZ")
            .unwrap(),
        100
    );
    let mut buf = [0u8; 10];
    pace.stream_read(sid, 0, &mut buf).unwrap();
    assert_eq!(&buf, b"aaXYZaaaaa");

    // Overflow aborts atomically: NEITHER object NOR stream is mutated.
    assert!(matches!(
        pace.tx_delta_and_stream_overwrite(h_ovf, 10, sid, 0, b"NO"),
        Err(Error::LayoutInvalid { .. })
    ));
    pace.stream_read(sid, 0, &mut buf).unwrap();
    assert_eq!(&buf, b"aaXYZaaaaa");
    assert_eq!(pace.with_read(h_ovf, |v| *v).unwrap(), i64::MAX - 1);

    // Out-of-bounds stream aborts atomically: delta NOT applied.
    assert!(matches!(
        pace.tx_delta_and_stream_overwrite(h_ok, 50, sid, 8, b"TOO_LONG"),
        Err(Error::LayoutInvalid { .. })
    ));
    assert_eq!(pace.with_read(h_ok, |v| *v).unwrap(), 100);

    pace.try_close().unwrap();
}

#[test]
fn mode_conversion_preserves_handles_streams_addresses_and_budget() {
    let local = LocalPace::new(Config::new(256 * 1024)).unwrap();
    let non_share = local.insert(Rc::new(7u8)).unwrap();
    let share_pinned = local.insert_shareable(42u64).unwrap();
    let pinned_addr = local
        .with_read(share_pinned, |v| v as *const u64 as usize)
        .unwrap();
    let sid = local.create_stream().unwrap();
    local.stream_append(sid, b"LOCAL").unwrap();

    // Rejects Local -> Shared while non-shareable object lives; preserves `local`.
    let err = local.try_into_shared().unwrap_err();
    assert_eq!(err.error, Error::IncompatibleMode);
    let local = err.root;

    local.destroy(non_share).unwrap();

    // Rejects while active local lease exists; preserves `local`.
    let active = local.read(share_pinned).unwrap();
    drop(active);
    let err_lease = {
        // Re-check active lease rejection using another scope cleanly:
        let _r = local.read(share_pinned).unwrap();
        // Calling consuming conversion requires moving `local`, so active borrow prevents moving it at compile time!
        // Instead check pinned address + charged stability before converting.
        local.charged()
    };
    let charged_before = err_lease;

    let shared = local.try_into_shared().unwrap();
    assert_eq!(shared.charged(), charged_before);
    assert_eq!(
        shared
            .with_read(share_pinned, |v| v as *const u64 as usize)
            .unwrap(),
        pinned_addr
    );
    assert_eq!(shared.with_read(share_pinned, |v| *v).unwrap(), 42);

    // Multi-thread access on converted SharedPace + append on preserved StreamId.
    thread::scope(|s| {
        let sh = &shared;
        s.spawn(move || {
            sh.stream_append(sid, b"->SHARED").unwrap();
        })
        .join()
        .unwrap();
    });

    // Reject Shared -> Local while deferred request is live; succeeds once retired.
    let pending = shared.submit_read(share_pinned).unwrap();
    let conv_err = shared.try_into_local().unwrap_err();
    assert_eq!(conv_err.error, Error::Conflict);
    let shared = conv_err.root;
    shared.cancel_request(pending).unwrap();
    shared.retire_request(pending).unwrap();

    let local_again = shared.try_into_local().unwrap();
    let mut final_bytes = vec![0u8; local_again.stream_len(sid).unwrap()];
    local_again.stream_read(sid, 0, &mut final_bytes).unwrap();
    assert_eq!(&final_bytes, b"LOCAL->SHARED");
    assert_eq!(
        local_again
            .with_read(share_pinned, |v| v as *const u64 as usize)
            .unwrap(),
        pinned_addr
    );

    local_again.try_close().unwrap();
}

#[cfg(not(miri))]
#[test]
fn compile_fail_guards_local_send_and_shareable_bounds() {
    use std::fs;
    use std::path::PathBuf;
    use std::process::Command;

    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let src_lib = manifest_dir.join("src/lib.rs");
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_owned());
    let work_dir = std::env::temp_dir().join(format!(
        "pace_m5_cf_{}_{:?}",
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
    assert!(build.status.success());

    let cases: &[(&str, &str)] = &[
        (
            "reject_rc_in_insert_shareable",
            r#"
            use std::rc::Rc;
            use pace::{Config, LocalPace};
            fn main() {
                let p = LocalPace::new(Config::new(65536)).unwrap();
                let _ = p.insert_shareable(Rc::new(1u8));
            }
            "#,
        ),
        (
            "reject_local_pace_send_to_thread",
            r#"
            use pace::{Config, LocalPace};
            fn main() {
                let p = LocalPace::new(Config::new(65536)).unwrap();
                std::thread::spawn(move || drop(p));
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
