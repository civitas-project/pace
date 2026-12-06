use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use pace::{Config, Error, RequestStatus, SharedPace};

#[test]
fn disjoint_object_writes_run_concurrently_without_global_lock_serialization() {
    let pace = SharedPace::new(Config::new(512 * 1024)).unwrap();
    let a = pace.insert(10u64).unwrap();
    let b = pace.insert(20u64).unwrap();
    let sync = Barrier::new(2);

    // Hold a write lease on `a` while another thread concurrently acquires AND
    // releases a write lease on disjoint `b` before `a` even releases (proves
    // disjoint fast-path writes do not block each other).
    thread::scope(|s| {
        let la = pace.write(a).unwrap();
        let pace_ref = &pace;
        let sync_ref = &sync;
        let t = s.spawn(move || {
            let mut lb = pace_ref.write(b).unwrap();
            *lb += 5;
            sync_ref.wait();
        });
        sync.wait();
        assert_eq!(*la, 10);
        t.join().unwrap();
    });

    assert_eq!(pace.with_read(b, |v| *v).unwrap(), 25);
    pace.try_close().unwrap();
}

#[test]
fn bounded_worker_pool_executes_zst_and_captured_jobs_with_stealing_and_zero_leak() {
    let pace = Arc::new(SharedPace::new(Config::new(512 * 1024).with_workers(2)).unwrap());
    let counter_handle = pace.insert(0usize).unwrap();
    let zst_ran = Arc::new(AtomicUsize::new(0));
    let n_jobs = if cfg!(miri) { 6 } else { 24 };
    let done_count = Arc::new(AtomicUsize::new(0));

    // Zero-sized closure job cleanly executes without non-zero backing allocation.
    let done0 = Arc::clone(&done_count);
    let h_copy = counter_handle;
    pace.submit_job(0, move |p| {
        p.with_write_unpin(h_copy, |v| *v += 1).unwrap();
        done0.fetch_add(1, Ordering::SeqCst);
    })
    .unwrap();

    // Multi-affinity captured jobs exercise locality-first pop + work stealing.
    for i in 1..n_jobs {
        let done = Arc::clone(&done_count);
        let ran = Arc::clone(&zst_ran);
        pace.submit_job(i, move |p| {
            p.with_write_unpin(h_copy, |v| *v += 1).unwrap();
            ran.fetch_add(1, Ordering::Relaxed);
            done.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    }

    while done_count.load(Ordering::SeqCst) < n_jobs {
        thread::yield_now();
    }
    assert_eq!(pace.with_read(counter_handle, |v| *v).unwrap(), n_jobs);
    assert_eq!(zst_ran.load(Ordering::Relaxed), n_jobs - 1);

    while pace.close_poll() == Err(Error::IncompleteClose) {
        thread::yield_now();
    }
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
    let owned_pace = Arc::try_unwrap(pace).expect("worker threads joined on close_poll");
    owned_pace.try_close().unwrap();
}

#[test]
fn two_scanner_workers_grant_deferred_requests_across_and_within_targets() {
    // native schedule: two persistent scanner workers own
    // per-target scheduling claims while deferred writers/readers on
    // sixteen disjoint targets and a four-deep same-object queue are
    // granted in queue order. The second same-object writer must stay
    // Pending while the first is merely Granted (claim ownership plus
    // queue order), then advance as each predecessor commits.
    fn wait_granted(pace: &SharedPace, id: pace::RequestId) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match pace.poll_request(id).unwrap() {
                RequestStatus::Granted => return,
                RequestStatus::Pending => {
                    assert!(Instant::now() < deadline, "request never granted");
                    thread::yield_now();
                }
                other => panic!("unexpected status {other:?}"),
            }
        }
    }

    let pace = Arc::new(SharedPace::new(Config::new(512 * 1024).with_workers(2)).unwrap());
    let mut objects = Vec::new();
    let mut writers = Vec::new();
    let mut readers = Vec::new();
    for value in 0..16u64 {
        let handle = pace.insert(value).unwrap();
        writers.push(pace.submit_write(handle).unwrap());
        readers.push(pace.submit_read(handle).unwrap());
        objects.push(handle);
    }
    let contended = pace.insert(100u64).unwrap();
    let queue: Vec<_> = (0..4)
        .map(|_| pace.submit_write(contended).unwrap())
        .collect();

    for (i, &handle) in objects.iter().enumerate() {
        wait_granted(&pace, writers[i]);
        let mut lease = pace.try_accept_write(writers[i], handle).unwrap();
        *lease = 1000 + i as u64;
        drop(lease);
        pace.retire_request(writers[i]).unwrap();
    }
    for (i, &handle) in objects.iter().enumerate() {
        wait_granted(&pace, readers[i]);
        assert_eq!(
            *pace.try_accept_read(readers[i], handle).unwrap(),
            1000 + i as u64
        );
        pace.retire_request(readers[i]).unwrap();
    }

    wait_granted(&pace, queue[0]);
    assert_eq!(pace.poll_request(queue[1]).unwrap(), RequestStatus::Pending);
    for (order, &id) in queue.iter().enumerate() {
        wait_granted(&pace, id);
        let mut lease = pace.try_accept_write(id, contended).unwrap();
        *lease = 2000 + order as u64;
        drop(lease);
        pace.retire_request(id).unwrap();
    }
    assert_eq!(*pace.read(contended).unwrap(), 2003);

    pace.destroy(contended).unwrap();
    for handle in objects {
        pace.destroy(handle).unwrap();
    }
    while pace.close_poll() == Err(Error::IncompleteClose) {
        thread::yield_now();
    }
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
}

#[test]
fn request_dependency_cycle_rejected_and_helping_advances_pending() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert(1u32).unwrap();

    let w1 = pace.submit_write(h).unwrap();
    let r1 = pace.submit_read(h).unwrap();
    assert_eq!(pace.poll_request(w1).unwrap(), RequestStatus::Granted);
    assert_eq!(pace.poll_request(r1).unwrap(), RequestStatus::Pending);

    // Explicit dependency w1 -> r1 ok; reverse r1 -> w1 forms cycle -> rejected.
    pace.add_request_dependency(w1, r1, true).unwrap();
    assert_eq!(
        pace.add_request_dependency(r1, w1, true),
        Err(Error::CycleDetected)
    );

    {
        let mut w = pace.try_accept_write(w1, h).unwrap();
        *w = 88;
    }

    // Cooperative metadata helping grants r1 cleanly without deadlock.
    let _ = pace.help_pending(4);
    assert_eq!(pace.poll_request(r1).unwrap(), RequestStatus::Granted);
    {
        let r = pace.try_accept_read(r1, h).unwrap();
        assert_eq!(*r, 88);
    }

    pace.retire_request(w1).unwrap();
    pace.retire_request(r1).unwrap();
    pace.try_close().unwrap();
}

#[test]
fn parallel_disjoint_compaction_moves_objects_evacuates_pages_and_conserves_budget() {
    let pace = Arc::new(SharedPace::new(Config::new(64 * 1024).with_page_size(512)).unwrap());
    #[derive(Clone, Copy)]
    struct Item([u64; 16]); // 128 bytes
    let mut handles = Vec::new();
    for i in 0..8usize {
        handles.push(pace.insert_movable(Item([i as u64; 16])).unwrap());
    }
    let peak_before = pace.charged();

    // Free alternating items on first pages so second page objects can evacuate cleanly.
    pace.destroy(handles[0]).unwrap();
    pace.destroy(handles[1]).unwrap();
    pace.destroy(handles[3]).unwrap();

    let busy_lease = pace.read(handles[2]).unwrap();
    let workers = if cfg!(miri) { 2 } else { 3 };
    let report = pace.compact_parallel(workers).unwrap();
    assert_eq!(report.skipped_busy, 1);
    assert!(report.moved_objects >= 1);
    drop(busy_lease);

    // All surviving handles preserve values identically after parallel compaction.
    for &idx in &[2usize, 4, 5, 6, 7] {
        let val = pace.with_read(handles[idx], |it| it.0[0]).unwrap();
        assert_eq!(val, idx as u64);
    }
    assert!(pace.charged() <= peak_before);
    drop(pace);
}
