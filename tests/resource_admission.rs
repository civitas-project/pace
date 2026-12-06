use std::sync::Barrier;
use std::thread;

use pace::{Config, Error, SharedPace};

#[test]
fn concurrent_budget_snapshots_conserve_capacity() {
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
    let barrier = Barrier::new(3);
    thread::scope(|scope| {
        for _ in 0..2 {
            let pace = &pace;
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                for _ in 0..1000 {
                    let h = pace.insert([0u8; 128]).unwrap();
                    pace.destroy(h).unwrap();
                }
            });
        }
        barrier.wait();
        for _ in 0..5000 {
            let stats = pace.stats();
            assert_eq!(
                stats.available + stats.credits + stats.reserved + stats.charged,
                stats.limit
            );
        }
    });
    pace.try_close().unwrap();
}

#[test]
fn warm_page_retention_reuses_empty_pages_and_trims_under_budget_pressure() {
    let pace = SharedPace::new(Config::new(4096).with_page_size(512).with_warm_pages(2)).unwrap();

    let h1 = pace.insert([1u64; 16]).unwrap();
    let peak_after_one = pace.charged();
    pace.destroy(h1).unwrap();

    // Empty page is retained warm (`warm_pages_retained == 1`) until trim or pressure.
    // Its object/extent slots are freed, leaving the warm page backing + pool directory charged.
    assert_eq!(pace.warm_pages_retained(), 1);
    assert!(pace.charged() > 0 && pace.charged() < peak_after_one);

    // Re-insert reuses the warm page cleanly without increasing peak.
    let h2 = pace.insert([2u64; 16]).unwrap();
    assert_eq!(pace.warm_pages_retained(), 0);
    assert_eq!(pace.peak(), peak_after_one);
    pace.destroy(h2).unwrap();
    assert_eq!(pace.warm_pages_retained(), 1);

    // Tight capacity pressure with a second page kind automatically trims warm pages!
    let tight = SharedPace::new(Config::new(3072).with_page_size(512).with_warm_pages(2)).unwrap();
    let a = tight.insert([7u64; 32]).unwrap();
    tight.destroy(a).unwrap();
    assert_eq!(tight.warm_pages_retained(), 1);
    assert!(tight.charged() > 0);

    // Request a movable allocation larger than pinned page (needs new movable page),
    // which would exceed limit 2048 unless warm pinned page trims back to U.
    let m = tight.insert_movable([9u64; 32]).unwrap();
    assert_eq!(tight.warm_pages_retained(), 0);
    assert_eq!(tight.with_read(m, |v| v[0]).unwrap(), 9);
    assert_eq!(tight.trim_warm_pages(), 0);
    tight.try_close().unwrap();

    // Explicit trim frees retained warm page cleanly back to zero.
    assert_eq!(pace.trim_warm_pages(), 1);
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
    pace.try_close().unwrap();
}

#[test]
fn hybrid_credits_conserve_budget_and_reclaim_on_shortage_and_close() {
    let limit = 4096usize;
    let pace = SharedPace::new(Config::new(limit).with_page_size(512)).unwrap();

    // Move unassigned capacity U into local credit shard 0 (`U + C + R + A = L`).
    let granted = pace.preallocate_credit(0, 3584);
    assert_eq!(granted, 3584);
    assert_eq!(pace.credits(), 3584);
    assert_eq!(pace.shard_credit(0), 3584);
    assert_eq!(
        pace.available() + pace.credits() + pace.charged(),
        pace.stats().limit
    );

    // An insert that needs more than `available()` automatically triggers the
    // shortage path reclaiming unspent credits before failing.
    let h = pace.insert([42u64; 32]).unwrap();
    assert_eq!(
        pace.available() + pace.credits() + pace.charged(),
        pace.stats().limit
    );
    assert_eq!(pace.with_read(h, |v| v[0]).unwrap(), 42);

    // Reclaim any remaining credits explicitly and verify close returns everything to zero.
    pace.reclaim_credits();
    assert_eq!(pace.credits(), 0);
    pace.try_close().unwrap();
}

#[test]
fn exhausted_budget_cleanup_and_concurrent_admission_close_handshake() {
    let pace = SharedPace::new(Config::new(8192).with_page_size(512)).unwrap();
    let h = pace.insert(123u64).unwrap();

    // Drain remaining unassigned U into credit shard 1 so U == 0.
    let avail = pace.available();
    assert_eq!(pace.preallocate_credit(1, avail), avail);
    assert_eq!(pace.available(), 0);

    // Releasing leases, reclaiming credits, destroying, and closing allocate nothing.
    {
        let r = pace.read(h).unwrap();
        assert_eq!(*r, 123);
    }
    pace.destroy(h).unwrap();
    assert_eq!(pace.reclaim_credits(), avail);
    assert_eq!(
        (pace.charged(), pace.credits(), pace.outstanding()),
        (0, 0, 0)
    );
    pace.try_close().unwrap();

    // Concurrent admission handshake against nonblocking close_poll.
    let rounds = if cfg!(miri) { 4 } else { 15 };
    for _ in 0..rounds {
        let p = SharedPace::new(Config::new(65536).with_page_size(512)).unwrap();
        let x = p.insert(1u64).unwrap();
        let b = Barrier::new(3);
        thread::scope(|s| {
            for _ in 0..2 {
                let pr = &p;
                let br = &b;
                s.spawn(move || {
                    br.wait();
                    for _ in 0..8 {
                        if let Ok(r) = pr.read(x) {
                            assert_eq!(*r, 1);
                        }
                    }
                });
            }
            b.wait();
            while p.close_poll() == Err(Error::IncompleteClose) {
                thread::yield_now();
            }
        });
        assert_eq!(p.read(x).unwrap_err(), Error::Closed);
        assert_eq!(p.insert(2u64).unwrap_err().error, Error::Closed);
        assert_eq!((p.charged(), p.outstanding()), (0, 0));
    }
}
