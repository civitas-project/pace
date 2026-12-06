use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;

use pace::{
    Config, Error, LifecyclePhase, LocalPace, ReadAccess, RequestStatus, SharedPace, WriteAccess,
};

#[test]
fn multi_effect_registration_9_to_16_on_empty_partial_and_free_list() {
    let pace = SharedPace::new(Config::new(512 * 1024).with_page_size(512)).unwrap();
    let handles: Vec<_> = (0..16usize)
        .map(|i| pace.insert(i as u64).unwrap())
        .collect();

    // Test 7, 8, 9, 15, and 16 simultaneous effects starting on an EMPTY CoordEngine
    // (fixes overlapping multi-chunk SlotTable::prepare across leaf/depth transitions).
    {
        let arr: [_; 7] = std::array::from_fn(|i| WriteAccess(handles[i]));
        let leases = pace.borrow_many(arr).unwrap();
        assert_eq!(leases.len(), 7);
    }
    {
        let arr: [_; 8] = std::array::from_fn(|i| WriteAccess(handles[i]));
        let leases = pace.borrow_many(arr).unwrap();
        assert_eq!(leases.len(), 8);
    }
    {
        let arr: [_; 9] = std::array::from_fn(|i| WriteAccess(handles[i]));
        let leases = pace.borrow_many(arr).unwrap();
        assert_eq!(leases.len(), 9);
    }
    {
        let arr: [_; 15] = std::array::from_fn(|i| ReadAccess(handles[i]));
        let leases = pace.borrow_many(arr).unwrap();
        assert_eq!(leases.len(), 15);
    }
    {
        let arr: [_; 16] = std::array::from_fn(|i| WriteAccess(handles[i]));
        let mut leases = pace.borrow_many(arr).unwrap();
        for (i, l) in leases.iter_mut().enumerate() {
            **l += i as u64;
        }
    }

    // Partially occupied leaves + free-list reuse + crossing radix depth (depth 1 -> 2, >64 slots).
    let mut retired_pool = Vec::new();
    for i in 0..70 {
        let req = pace.submit_read(handles[i % 16]).unwrap();
        pace.cancel_request(req).unwrap();
        retired_pool.push(req);
    }
    // Free half to seed free-list, leave partial leaf occupancy across leaves 0..8, then borrow 16!
    for req in retired_pool.into_iter().step_by(2) {
        pace.retire_request(req).unwrap();
    }
    {
        let arr: [_; 16] = std::array::from_fn(|i| WriteAccess(handles[i]));
        let leases = pace.borrow_many(arr).unwrap();
        assert_eq!(leases.len(), 16);
    }

    for (i, &h) in handles.iter().enumerate() {
        assert_eq!(pace.with_read(h, |v| *v).unwrap(), (2 * i) as u64);
    }
    pace.try_close().unwrap();
}

#[test]
fn dependency_before_grant_after_grant_after_accept_duplicates_and_combined_cycles() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h1 = pace.insert(1u64).unwrap();
    let h2 = pace.insert(2u64).unwrap();
    let h3 = pace.insert(3u64).unwrap();

    // 1. Auto-granted independent requests: adding pred -> succ invalidates `succ`'s grant back to Pending!
    let p_w = pace.submit_write(h1).unwrap();
    let s_r = pace.submit_read(h2).unwrap();
    assert_eq!(pace.poll_request(p_w).unwrap(), RequestStatus::Granted);
    assert_eq!(pace.poll_request(s_r).unwrap(), RequestStatus::Granted);

    // Late dependency before acceptance invalidates `s_r` grant cleanly.
    pace.add_request_dependency(p_w, s_r, true).unwrap();
    assert_eq!(pace.poll_request(s_r).unwrap(), RequestStatus::Pending);
    assert_eq!(pace.try_accept_read(s_r, h2).unwrap_err(), Error::Conflict);

    // Duplicate dependency edge rejected cleanly without inflating unresolved_deps.
    assert!(matches!(
        pace.add_request_dependency(p_w, s_r, true),
        Err(Error::LayoutInvalid { .. })
    ));

    // Late dependency onto an ALREADY Accepted predecessor or successor:
    // - adding dependency onto an Accepted successor (`succ`) MUST be rejected!
    let mut acc_lease = pace.try_accept_write(p_w, h1).unwrap();
    let other = pace.submit_read(h3).unwrap();
    assert_eq!(
        pace.add_request_dependency(other, p_w, true),
        Err(Error::Conflict)
    );
    *acc_lease = 99;
    drop(acc_lease);
    pace.cancel_request(other).unwrap();
    pace.retire_request(other).unwrap();

    // Once `p_w` commits, `s_r` grants & accepts cleanly.
    let _ = pace.help_pending(8);
    assert_eq!(pace.poll_request(s_r).unwrap(), RequestStatus::Granted);
    {
        let r = pace.try_accept_read(s_r, h2).unwrap();
        assert_eq!(*r, 2);
    }
    pace.retire_request(p_w).unwrap();
    pace.retire_request(s_r).unwrap();

    // 2. Combined queue-ordering + semantic cycle rejected!
    // `q1` precedes `q2` in `h1`'s queue with conflicting writes (`q1 ->_order q2`).
    let q1 = pace.submit_write(h1).unwrap();
    let q2 = pace.submit_write(h1).unwrap();
    // Adding `q2 -> q1` creates deadlock cycle (`q1 ->_order q2 ->_dep q1`) -> CycleDetected!
    assert_eq!(
        pace.add_request_dependency(q2, q1, true),
        Err(Error::CycleDetected)
    );
    // 3-hop combined ordering/semantic cycle: `q1 ->_order q2` and `q2 ->_dep q3`; reject `q3 -> q1`.
    let q3 = pace.submit_read(h3).unwrap();
    pace.add_request_dependency(q2, q3, true).unwrap();
    assert_eq!(
        pace.add_request_dependency(q3, q1, true),
        Err(Error::CycleDetected)
    );

    // Predecessor cancellation failure cascades cleanly even across invalidated grants.
    pace.cancel_request(q1).unwrap();
    let _ = pace.help_pending(8);
    // `q2` (no dep on q1, was unblocked behind q1) accepts then cancels or wait: add dep from failing q1:
    let d_pred = pace.submit_write(h2).unwrap();
    let d_succ = pace.submit_read(h3).unwrap();
    pace.add_request_dependency(d_pred, d_succ, true).unwrap();
    pace.cancel_request(d_pred).unwrap();
    assert_eq!(pace.poll_request(d_succ).unwrap(), RequestStatus::Canceled);

    pace.cancel_request(q2).unwrap();
    pace.retire_request(q1).unwrap();
    pace.retire_request(q2).unwrap();
    pace.retire_request(q3).unwrap();
    pace.retire_request(d_pred).unwrap();
    pace.retire_request(d_succ).unwrap();
    pace.try_close().unwrap();
}

#[test]
fn permission_acquired_before_accepted_and_partial_rollback_on_conflict() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert(77u64).unwrap();

    // A fast-path reader blocks the deferred writer's grant.
    let fast_r = pace.read(h).unwrap();
    let w = pace.submit_write(h).unwrap();
    assert_eq!(pace.poll_request(w).unwrap(), RequestStatus::Pending);

    // Trying to accept `w` while `fast_r` is held MUST fail WITHOUT publishing `Accepted`!
    assert_eq!(pace.try_accept_write(w, h).unwrap_err(), Error::Conflict);
    assert_eq!(pace.poll_request(w).unwrap(), RequestStatus::Pending);

    // Proof it did NOT publish Accepted: canceling `w` works cleanly, OR releasing `fast_r` lets `w` succeed!
    drop(fast_r);
    {
        let mut wl = pace.try_accept_write(w, h).unwrap();
        *wl = 88;
    }
    pace.retire_request(w).unwrap();
    assert_eq!(pace.with_read(h, |v| *v).unwrap(), 88);

    // Same proof with cancellation after failed accept:
    let fast_w = pace.write(h).unwrap();
    let r = pace.submit_read(h).unwrap();
    assert_eq!(pace.poll_request(r).unwrap(), RequestStatus::Pending);
    assert_eq!(pace.try_accept_read(r, h).unwrap_err(), Error::Conflict);
    assert_eq!(pace.poll_request(r).unwrap(), RequestStatus::Pending);
    pace.cancel_request(r).unwrap();
    assert_eq!(pace.poll_request(r).unwrap(), RequestStatus::Canceled);
    pace.retire_request(r).unwrap();
    drop(fast_w);

    pace.try_close().unwrap();
}

#[test]
fn failed_conversion_preserves_active_and_retries_cleanly() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert_movable(10u64).unwrap();

    // Failed conversion from Active due to live request keeps Active cleanly.
    let pending = pace.submit_read(h).unwrap();
    let err = pace.try_into_local().unwrap_err();
    assert_eq!(err.error, Error::Conflict);
    let pace = err.root;
    assert_eq!(pace.diagnostics().phase, LifecyclePhase::Active);
    pace.cancel_request(pending).unwrap();
    pace.retire_request(pending).unwrap();

    // Retry conversion cleanly succeeds once live request is retired.
    let local = pace.try_into_local().unwrap();
    assert_eq!(local.with_read(h, |v| *v).unwrap(), 10);
    local.try_close().unwrap();
}

#[cfg_attr(miri, ignore)]
#[test]
fn closing_root_never_reopens_on_failed_conversion_and_failed_conversion_preserves_active() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let h = pace.insert_movable(10u64).unwrap();

    // 1. Failed conversion from Active due to live request keeps Active cleanly.
    let pending = pace.submit_read(h).unwrap();
    let err = pace.try_into_local().unwrap_err();
    assert_eq!(err.error, Error::Conflict);
    let pace = err.root;
    assert_eq!(pace.diagnostics().phase, LifecyclePhase::Active);
    pace.cancel_request(pending).unwrap();
    pace.retire_request(pending).unwrap();

    // 2. Incomplete close marks ClosingPermanent; subsequent failed try_into_local MUST NOT reopen!
    let leaked_handle_lease = pace.read(h).unwrap();
    std::mem::forget(leaked_handle_lease);
    assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
    assert_eq!(pace.diagnostics().phase, LifecyclePhase::Closing);

    let conv_err = pace.try_into_local().unwrap_err();
    assert_eq!(conv_err.error, Error::Closed);
    let pace = conv_err.root;
    // Root stayed Closing (NEVER reverted to Active), rejecting ordinary new operations.
    assert_eq!(pace.diagnostics().phase, LifecyclePhase::Closing);
    assert_eq!(pace.insert(1u64).unwrap_err().error, Error::Closed);
    assert_eq!(pace.read(h).unwrap_err(), Error::Closed);
}

#[test]
fn credit_quiescence_refill_spend_steal_vs_close_conserves_exact_budget() {
    let rounds = if cfg!(miri) { 3 } else { 12 };
    for r in 0..rounds {
        let limit = 16 * 1024;
        let pace = Arc::new(SharedPace::new(Config::new(limit).with_page_size(512)).unwrap());
        pace.preallocate_credit(0, 8192);
        let h = pace.insert(42u64).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let b = Barrier::new(4);

        thread::scope(|s| {
            // Refiller thread
            {
                let p = Arc::clone(&pace);
                let br = &b;
                let st = Arc::clone(&stop);
                s.spawn(move || {
                    br.wait();
                    while !st.load(Ordering::Relaxed) {
                        let _ = p.preallocate_credit(1, 512);
                    }
                });
            }
            // Spender / stealer thread (stream + objects on shard 3 != 0/1)
            {
                let p = Arc::clone(&pace);
                let br = &b;
                let st = Arc::clone(&stop);
                s.spawn(move || {
                    br.wait();
                    while !st.load(Ordering::Relaxed) {
                        if let Ok(x) = p.insert(99u64) {
                            let _ = p.destroy(x);
                        }
                    }
                });
            }
            // Reader thread
            {
                let p = Arc::clone(&pace);
                let br = &b;
                let st = Arc::clone(&stop);
                s.spawn(move || {
                    br.wait();
                    while !st.load(Ordering::Relaxed) {
                        let _ = p.with_read(h, |v| *v);
                    }
                });
            }
            b.wait();
            if r % 2 == 0 {
                thread::yield_now();
            }
            stop.store(true, Ordering::Relaxed);
            while pace.close_poll() == Err(Error::IncompleteClose) {
                thread::yield_now();
            }
        });

        assert_eq!(pace.diagnostics().phase, LifecyclePhase::Closed);
        assert_eq!(pace.credits(), 0);
        assert_eq!(pace.charged(), 0);
        assert_eq!(pace.outstanding(), 0);
        assert_eq!(pace.available(), limit);
        // Repeated close_poll is idempotent cleanly.
        assert_eq!(pace.close_poll(), Ok(()));
    }

    // Verify preallocated credits are spendable directly across streams/coord when U == 0!
    let pace2 = SharedPace::new(Config::new(8192).with_page_size(512)).unwrap();
    let all_avail = pace2.available();
    assert_eq!(pace2.preallocate_credit(0, all_avail), all_avail);
    assert_eq!(pace2.available(), 0);
    let sid = pace2.create_stream().unwrap();
    pace2.stream_append(sid, b"CREDIT_BACKED_STREAM").unwrap();
    let obj = pace2.insert(5u64).unwrap();
    let req = pace2.submit_read(obj).unwrap();
    pace2.cancel_request(req).unwrap();
    pace2.retire_request(req).unwrap();
    pace2.try_close().unwrap();
}

#[cfg_attr(miri, ignore)]
#[test]
fn blocked_dependency_not_quarantined_across_chain_diamond_star_mixed_page_and_independent() {
    struct Bomb(Arc<AtomicUsize>);
    impl Drop for Bomb {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
            panic!("intentional destructor panic");
        }
    }
    struct Guard(usize, Arc<Mutex<Vec<usize>>>);
    impl Drop for Guard {
        fn drop(&mut self) {
            self.1.lock().unwrap().push(self.0);
        }
    }

    // SharedPace parallel test: diamond + mixed-page + independent sibling!
    let log = Arc::new(Mutex::new(Vec::new()));
    // Page size 256: Bomb + Guard live on page 0 while BigIndep uses Dedicated pages.
    let pace = SharedPace::new(Config::new(256 * 1024).with_page_size(256)).unwrap();
    let bomb_drops = Arc::new(AtomicUsize::new(0));
    let bomb = pace.insert(Bomb(Arc::clone(&bomb_drops))).unwrap();
    let b1 = pace.insert(Guard(1, Arc::clone(&log))).unwrap();
    let b2 = pace.insert(Guard(2, Arc::clone(&log))).unwrap();
    let d_tail = pace.insert(Guard(3, Arc::clone(&log))).unwrap();
    // Large independent object placed in Dedicated page (strictly separate page from Bomb!).
    struct BigIndep([u8; 512], Arc<AtomicUsize>);
    impl Drop for BigIndep {
        fn drop(&mut self) {
            let _ = self.0[0];
            self.1.fetch_add(1, Ordering::SeqCst);
        }
    }
    let indep_drops = Arc::new(AtomicUsize::new(0));
    let indep = pace
        .insert(BigIndep([0u8; 512], Arc::clone(&indep_drops)))
        .unwrap();
    // Another separate Dedicated page object blocked by `bomb` (`blocked_on_own_page -> bomb`).
    let blocked_own_page = pace
        .insert(BigIndep([1u8; 512], Arc::clone(&indep_drops)))
        .unwrap();

    // Diamond: bomb -> b1, bomb -> b2, b1 -> d_tail, b2 -> d_tail, AND blocked_own_page -> bomb
    pace.add_dependency(bomb, b1).unwrap();
    pace.add_dependency(bomb, b2).unwrap();
    pace.add_dependency(b1, d_tail).unwrap();
    pace.add_dependency(b2, d_tail).unwrap();
    pace.add_dependency(bomb, blocked_own_page).unwrap();

    let pace = Arc::new(pace);
    let res = pace.group_destroy_parallel(
        &[
            bomb.any(),
            b1.any(),
            b2.any(),
            d_tail.any(),
            indep.any(),
            blocked_own_page.any(),
        ],
        2,
    );
    assert_eq!(res, Err(Error::Quarantined));
    assert_eq!(bomb_drops.load(Ordering::SeqCst), 1);
    // Independent object's destructor ran cleanly and was freed!
    assert_eq!(indep_drops.load(Ordering::SeqCst), 1);
    assert!(log.lock().unwrap().is_empty());

    let diag = pace.diagnostics();
    // ONLY `bomb` itself quarantined (1 object, 1 page), NEVER the 4 blocked intact objects or `blocked_own_page`'s page!
    assert_eq!(diag.quarantined_objects, 1);
    assert_eq!(diag.blocked_objects, 4);
    assert_eq!(diag.quarantined_pages, 1);
    assert_eq!(diag.live_objects, 5); // bomb + 4 blocked intact objects remain, `indep` freed!

    // Destroying a blocked-by-dependency object reports DependencyFailed (NOT Quarantined)!
    assert_eq!(pace.destroy(b1), Err(Error::DependencyFailed));
    assert_eq!(pace.destroy(blocked_own_page), Err(Error::DependencyFailed));
    assert_eq!(pace.destroy(bomb), Err(Error::Quarantined));

    // retry matrix: every recovery attempt classifies by its first
    // invalid endpoint, never replays the panicking destructor, and
    // leaves retained downstream payloads untouched. Edge removal is
    // conservatively denied for Blocked/Quarantined endpoints
    // (hold blockers until safe release is proven), unlike
    // Alive-cycle cleanup during Closing.
    let charged_before = (pace.charged(), pace.outstanding());
    assert_eq!(
        pace.group_destroy_parallel(&[bomb.any(), b1.any()], 2),
        Err(Error::Quarantined)
    );
    assert_eq!(
        pace.group_destroy_parallel(&[b1.any(), bomb.any()], 2),
        Err(Error::DependencyFailed)
    );
    assert_eq!(
        pace.group_destroy_parallel(&[d_tail.any()], 2),
        Err(Error::DependencyFailed)
    );
    assert_eq!(
        pace.group_destroy(&[bomb.any(), b1.any()]),
        Err(Error::Quarantined)
    );
    assert_eq!(
        pace.group_destroy(&[b1.any(), bomb.any()]),
        Err(Error::DependencyFailed)
    );
    assert!(matches!(pace.read(bomb), Err(Error::Quarantined)));
    assert!(matches!(pace.read(b1), Err(Error::DependencyFailed)));
    assert!(matches!(pace.try_write(bomb), Err(Error::Quarantined)));
    assert_eq!(pace.remove_dependency(bomb, b1), Err(Error::Quarantined));
    assert_eq!(
        pace.remove_dependency(b1, d_tail),
        Err(Error::DependencyFailed)
    );
    assert_eq!(bomb_drops.load(Ordering::SeqCst), 1);
    assert_eq!(indep_drops.load(Ordering::SeqCst), 1);
    assert!(log.lock().unwrap().is_empty());
    assert_eq!((pace.charged(), pace.outstanding()), charged_before);
    let rediag = pace.diagnostics();
    assert_eq!(rediag.quarantined_objects, 1);
    assert_eq!(rediag.blocked_objects, 4);
    assert_eq!(rediag.live_objects, 5);

    assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
    drop(pace);
    assert_eq!(indep_drops.load(Ordering::SeqCst), 1);
    assert!(log.lock().unwrap().is_empty());

    // LocalPace star + chain test:
    let log2 = Arc::new(Mutex::new(Vec::new()));
    let local = LocalPace::new(Config::new(256 * 1024)).unwrap();
    let lbomb = local.insert(Bomb(Arc::clone(&bomb_drops))).unwrap();
    let s1 = local.insert(Guard(10, Arc::clone(&log2))).unwrap();
    let s2 = local.insert(Guard(11, Arc::clone(&log2))).unwrap();
    let chain = local.insert(Guard(12, Arc::clone(&log2))).unwrap();
    let lindep = local.insert(Guard(13, Arc::clone(&log2))).unwrap();

    local.add_dependency(lbomb, s1).unwrap();
    local.add_dependency(lbomb, s2).unwrap();
    local.add_dependency(s1, chain).unwrap();

    assert_eq!(
        local.group_destroy(&[lbomb.any(), s1.any(), s2.any(), chain.any(), lindep.any()]),
        Err(Error::Quarantined)
    );
    assert_eq!(*log2.lock().unwrap(), vec![13]); // ONLY lindep ran
    let ldiag = local.diagnostics();
    assert_eq!(ldiag.quarantined_objects, 1);
    assert_eq!(ldiag.blocked_objects, 3);
    assert_eq!(local.destroy(chain), Err(Error::DependencyFailed));
    // Local retry classification mirrors the shared matrix: no replay,
    // edge removal denied at Blocked/Quarantined endpoints.
    assert_eq!(local.destroy(lbomb), Err(Error::Quarantined));
    assert_eq!(
        local.group_destroy(&[lbomb.any(), s1.any()]),
        Err(Error::Quarantined)
    );
    assert_eq!(
        local.group_destroy(&[s1.any(), lbomb.any()]),
        Err(Error::DependencyFailed)
    );
    assert_eq!(local.remove_dependency(lbomb, s1), Err(Error::Quarantined));
    assert_eq!(
        local.remove_dependency(s1, chain),
        Err(Error::DependencyFailed)
    );
    assert_eq!(bomb_drops.load(Ordering::SeqCst), 2);
    assert_eq!(*log2.lock().unwrap(), vec![13]);
    let _ = local.try_close().unwrap_err();
}

#[cfg_attr(miri, ignore)]
#[test]
fn close_poll_interrupted_mid_parallel_group_destroy_retries_without_replay() {
    use std::time::Duration;

    struct GatedBomb {
        entered: std::sync::mpsc::Sender<()>,
        resume: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for GatedBomb {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
            let _ = self.entered.send(());
            let _ = self
                .resume
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10));
            panic!("gated destructor panic");
        }
    }
    struct Guard(Arc<AtomicUsize>);
    impl Drop for Guard {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let pace = Arc::new(SharedPace::new(Config::new(256 * 1024).with_workers(2)).unwrap());
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let bomb_drops = Arc::new(AtomicUsize::new(0));
    let downstream_drops = Arc::new(AtomicUsize::new(0));
    let indep_drops = Arc::new(AtomicUsize::new(0));
    let bomb = pace
        .insert(GatedBomb {
            entered: entered_tx,
            resume: std::sync::Mutex::new(resume_rx),
            drops: Arc::clone(&bomb_drops),
        })
        .unwrap();
    let downstream = pace.insert(Guard(Arc::clone(&downstream_drops))).unwrap();
    let indep = pace.insert(Guard(Arc::clone(&indep_drops))).unwrap();
    pace.add_dependency(bomb, downstream).unwrap();

    thread::scope(|scope| {
        let batch = scope
            .spawn(|| pace.group_destroy_parallel(&[bomb.any(), downstream.any(), indep.any()], 2));
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // Close interruption mid-group: phase flips to Closing and the
        // poll reports Incomplete without disturbing the claimed work.
        assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
        assert_eq!(pace.diagnostics().phase, LifecyclePhase::Closing);

        resume_tx.send(()).unwrap();
        assert_eq!(batch.join().unwrap(), Err(Error::Quarantined));
    });

    let diag = pace.diagnostics();
    assert_eq!(diag.quarantined_objects, 1);
    assert_eq!(diag.blocked_objects, 1);
    assert_eq!(bomb_drops.load(Ordering::SeqCst), 1);
    assert_eq!(downstream_drops.load(Ordering::SeqCst), 0);
    assert_eq!(indep_drops.load(Ordering::SeqCst), 1);

    // Retries after the interruption classify identically and never
    // replay the panicking destructor or touch the blocked payload.
    // Phase is Closing, so ordinary operations report Closed (the
    // restricted-cleanup contract) rather than the Active-phase
    // Quarantined/DependencyFailed classifications.
    assert_eq!(
        pace.group_destroy_parallel(&[bomb.any(), downstream.any()], 2),
        Err(Error::Closed)
    );
    assert_eq!(pace.destroy(downstream), Err(Error::Closed));
    assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
    assert_eq!(bomb_drops.load(Ordering::SeqCst), 1);
    assert_eq!(downstream_drops.load(Ordering::SeqCst), 0);
    let _ = downstream;
}

#[cfg_attr(miri, ignore)]
#[test]
fn close_path_quarantine_retains_downstream_without_replay() {
    struct Bomb(Arc<AtomicUsize>);
    impl Drop for Bomb {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
            panic!("close-path destructor panic");
        }
    }
    struct Guard(Arc<AtomicUsize>);
    impl Drop for Guard {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let local = LocalPace::new(Config::new(256 * 1024)).unwrap();
    let bomb_drops = Arc::new(AtomicUsize::new(0));
    let downstream_drops = Arc::new(AtomicUsize::new(0));
    let bomb = local.insert(Bomb(Arc::clone(&bomb_drops))).unwrap();
    let downstream = local.insert(Guard(Arc::clone(&downstream_drops))).unwrap();
    local.add_dependency(bomb, downstream).unwrap();

    // Close destroys the dependency first; its panic quarantines it
    // and the dependent payload stays retained (never dropped).
    let err = local.try_close().unwrap_err();
    assert_eq!(err.error, Error::IncompleteClose);
    let local = err.root;
    assert_eq!(bomb_drops.load(Ordering::SeqCst), 1);
    assert_eq!(downstream_drops.load(Ordering::SeqCst), 0);
    let diag = local.diagnostics();
    assert_eq!(diag.quarantined_objects, 1);
    // The close path never transitions the dependent to the Blocked
    // state (that classification belongs to group finish), so the
    // state-based counter stays zero while in-degree retains it.
    assert_eq!(diag.blocked_objects, 0);

    // Phase is Closing: ordinary destroy reports Closed, while the
    // authorized cleanup path (dependency removal) still reaches the
    // endpoint classification and denies the Quarantined endpoint.
    assert_eq!(local.destroy(bomb), Err(Error::Closed));
    assert_eq!(
        local.remove_dependency(bomb, downstream),
        Err(Error::Quarantined)
    );
    let err = local.try_close().unwrap_err();
    assert_eq!(err.error, Error::IncompleteClose);
    drop(err.root);
    assert_eq!(bomb_drops.load(Ordering::SeqCst), 1);
    assert_eq!(downstream_drops.load(Ordering::SeqCst), 0);
}

#[cfg_attr(miri, ignore)]
#[test]
fn d_worker_dropping_last_arc_never_self_joins() {
    let pace = Arc::new(SharedPace::new(Config::new(256 * 1024).with_workers(2)).unwrap());
    let done = Arc::new(AtomicBool::new(false));
    let done_c = Arc::clone(&done);
    let b = Arc::new(Barrier::new(2));
    let b_c = Arc::clone(&b);

    pace.submit_job(0, move |p| {
        let h = p.insert(123u64).unwrap();
        assert_eq!(p.with_read(h, |v| *v).unwrap(), 123);
        p.destroy(h).unwrap();
        b_c.wait();
        // Give external owner a moment to drop its Arc while worker still holds transient Arc!
        thread::yield_now();
        done_c.store(true, Ordering::SeqCst);
    })
    .unwrap();

    b.wait();
    drop(pace);
    while !done.load(Ordering::SeqCst) {
        thread::yield_now();
    }
}
