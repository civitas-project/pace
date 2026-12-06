//! Serial relocation & compaction integration tests.
//!
//! Covers reserve-first relocation, stable home handles, pinned rejection,
//! busy-lease conflict handling, exact-once destructors, alignment, tight-budget
//! rollback, and multi-page compaction with page reclamation.

use std::marker::PhantomPinned;
use std::sync::atomic::{AtomicUsize, Ordering};

use pace::{Config, Error, LocalPace};

#[test]
fn relocate_preserves_handle_bytes_alignment_and_runs_drop_once() {
    static DROPS: AtomicUsize = AtomicUsize::new(0);

    #[repr(align(32))]
    struct Payload {
        tag: u64,
        bytes: [u8; 64],
    }
    impl Drop for Payload {
        fn drop(&mut self) {
            DROPS.fetch_add(1, Ordering::SeqCst);
        }
    }

    DROPS.store(0, Ordering::SeqCst);
    let pace = LocalPace::new(
        Config::new(65536)
            .with_page_size(256)
            .with_max_alignment(64),
    )
    .unwrap();

    let mut pattern = [0u8; 64];
    for (i, b) in pattern.iter_mut().enumerate() {
        *b = (i as u8).wrapping_mul(7).wrapping_add(3);
    }

    let h = pace
        .insert_movable(Payload {
            tag: 0xDEAD_BEEF_CAFE_BABEu64,
            bytes: pattern,
        })
        .unwrap();
    let old_addr = pace
        .with_read(h, |p| (p as *const Payload) as usize)
        .unwrap();
    assert_eq!(old_addr % 32, 0);

    // Relocate several times; handle stays valid, Drop must NOT run on move!
    for _ in 0..3 {
        pace.relocate(h).unwrap();
        assert_eq!(DROPS.load(Ordering::SeqCst), 0);
        let guard = pace.read(h).unwrap();
        let addr = (&*guard as *const Payload) as usize;
        assert_eq!(addr % 32, 0);
        assert_eq!(guard.tag, 0xDEAD_BEEF_CAFE_BABEu64);
        assert_eq!(guard.bytes, pattern);
    }

    pace.destroy(h).unwrap();
    assert_eq!(DROPS.load(Ordering::SeqCst), 1);
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
    pace.try_close().unwrap();
}

#[test]
fn pinned_object_rejected_for_relocate_even_when_unpin() {
    let pace = LocalPace::new(Config::new(16384)).unwrap();
    let pinned_u64 = pace.insert(42u64).unwrap();
    let pinned_unpin = pace.insert(PhantomPinned).unwrap();
    let pinned_shareable = pace.insert_shareable(7u64).unwrap();

    assert_eq!(pace.relocate(pinned_u64).unwrap_err(), Error::NotMovable);
    assert_eq!(pace.relocate(pinned_unpin).unwrap_err(), Error::NotMovable);
    assert_eq!(
        pace.relocate(pinned_shareable).unwrap_err(),
        Error::NotMovable
    );
    assert_eq!(*pace.read(pinned_u64).unwrap(), 42);
    assert_eq!(*pace.read(pinned_shareable).unwrap(), 7);
    pace.try_close().unwrap();
}

#[test]
fn busy_leased_object_rejected_for_relocate_and_skipped_by_compact() {
    let pace = LocalPace::new(Config::new(65536).with_page_size(256)).unwrap();
    let h1 = pace.insert_movable([1u8; 128]).unwrap();
    let h2 = pace.insert_movable([2u8; 128]).unwrap();
    let h3 = pace.insert_movable([3u8; 128]).unwrap();
    let h4 = pace.insert_movable([4u8; 128]).unwrap();

    // Free h1 to create [0..128) free on page 0 while h2 is at [128..256), and
    // hold leases on h3 + h4 so page 1 has 0 free bytes.
    pace.destroy(h1).unwrap();

    {
        let _r3 = pace.read(h3).unwrap();
        let _r4 = pace.read(h4).unwrap();
        assert_eq!(pace.relocate(h3).unwrap_err(), Error::Conflict);
        let report = pace.compact().unwrap();
        assert_eq!(report.skipped_busy, 2);
        assert_eq!(report.reclaimed_pages, 0);
        // h2 packed down to [0..128) on page 0.
        assert_eq!(report.moved_objects, 1);
    }

    // Free h4 and drop leases: `compact` evacuates h3 into page 0 and reclaims page 1!
    pace.destroy(h4).unwrap();
    let report = pace.compact().unwrap();
    assert_eq!(report.skipped_busy, 0);
    assert_eq!(report.moved_objects, 1);
    assert_eq!(report.reclaimed_pages, 1);
    assert!(pace.read(h2).unwrap().iter().all(|&b| b == 2));
    assert!(pace.read(h3).unwrap().iter().all(|&b| b == 3));
    pace.try_close().unwrap();
}

#[test]
fn compact_evacuates_sparse_pages_and_reclaims_budget() {
    let pace = LocalPace::new(Config::new(65536).with_page_size(512)).unwrap();

    // Insert 8 x 128-byte objects => spans 2 pages (4 per page).
    let mut handles = Vec::new();
    for i in 0..8u8 {
        handles.push((i, pace.insert_movable([i; 128]).unwrap()));
    }
    let peak_charged = pace.charged();

    // Destroy 3 from page 0 and 3 from page 1, leaving 2 sparse objects across 2 pages.
    for idx in [0usize, 1, 2, 4, 5, 6] {
        pace.destroy(handles[idx].1).unwrap();
    }
    let fragmented_charged = pace.charged();
    assert!(fragmented_charged > 0);

    let report = pace.compact().unwrap();
    assert!(report.moved_objects >= 1);
    assert_eq!(report.reclaimed_pages, 1);
    assert!(pace.charged() < fragmented_charged);
    assert!(pace.charged() < peak_charged);
    assert_eq!(pace.charged(), pace.outstanding());

    // Remaining handles still hold exact oracle bytes.
    assert!(pace.read(handles[3].1).unwrap().iter().all(|&b| b == 3));
    assert!(pace.read(handles[7].1).unwrap().iter().all(|&b| b == 7));
    pace.destroy(handles[3].1).unwrap();
    pace.destroy(handles[7].1).unwrap();
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
    pace.try_close().unwrap();
}

#[test]
fn relocate_tight_budget_failure_rolls_back_cleanly() {
    let probe = LocalPace::new(Config::new(65536).with_page_size(256)).unwrap();
    let _p = probe.insert_movable([0xAAu8; 200]).unwrap();
    let one_obj_charge = probe.charged();
    let one_obj_peak = probe.peak();
    probe.try_close().unwrap();

    let limit = one_obj_peak.max(one_obj_charge);
    let pace = LocalPace::new(Config::new(limit).with_page_size(256)).unwrap();
    let h = pace.insert_movable([0xAAu8; 200]).unwrap();
    assert_eq!(pace.charged(), one_obj_charge);

    // Relocating needs a second 256-byte page since the only page has only 56 bytes free.
    assert!(matches!(pace.relocate(h), Err(Error::LimitExceeded { .. })));
    assert_eq!(pace.charged(), one_obj_charge);
    assert_eq!(pace.outstanding(), one_obj_charge);
    assert!(pace.read(h).unwrap().iter().all(|&b| b == 0xAA));
    pace.try_close().unwrap();
}
