//! External consumer integration & compile-fail tests for `LocalPace`.
//!
//! Covers , , , , ,
//! .., /R02/R03, ZSTs, pinning, heterogeneous borrow_many,
//! destructor panic quarantine, forgotten leases, and compile-fail boundaries.

use std::cell::Cell;
use std::marker::PhantomPinned;
#[cfg(not(miri))]
use std::mem::size_of;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[cfg(not(miri))]
use pace::Handle;
use pace::{BudgetStats, Config, Error, InsertError, LocalPace, ReadAccess, WriteAccess};

#[test]
fn basic_typed_insert_read_write_destroy_and_close() {
    let pace = LocalPace::new(Config::new(65536)).unwrap();
    let stats: BudgetStats = pace.stats();
    assert_eq!(stats.limit, 65536);
    assert_eq!(stats.charged, 0);
    assert_eq!(stats.bootstrap_bytes, LocalPace::bootstrap_size());

    let h_int = pace.insert(42u64).unwrap();
    let h_str = pace.insert_movable(String::from("hello")).unwrap();
    assert!(pace.charged() > 0);
    assert_eq!(pace.charged(), pace.outstanding());

    assert_eq!(*pace.read(h_int).unwrap(), 42);
    *pace.write(h_str).unwrap() = String::from("world");
    assert_eq!(&*pace.read(h_str).unwrap(), "world");

    pace.with_read(h_str, |s| assert_eq!(s, "world")).unwrap();
    pace.with_write_unpin(h_int, |n| *n += 8).unwrap();
    assert_eq!(*pace.read(h_int).unwrap(), 50);

    pace.destroy(h_int).unwrap();
    // Stale handle is rejected after destroy.
    assert_eq!(pace.read(h_int).unwrap_err(), Error::StaleGeneration);
    assert_eq!(pace.write(h_int).unwrap_err(), Error::StaleGeneration);
    assert_eq!(pace.destroy(h_int).unwrap_err(), Error::StaleGeneration);

    pace.destroy(h_str).unwrap();
    // All objects destroyed -> empty pages reclaimed, charged returns to 0.
    assert_eq!(pace.charged(), 0);
    assert_eq!(pace.outstanding(), 0);
    pace.try_close().unwrap();
}

#[test]
fn disjoint_same_page_mutable_leases_and_aliasing_rules() {
    let pace = LocalPace::new(Config::new(65536)).unwrap();
    let a = pace.insert(10u64).unwrap();
    let b = pace.insert(20u64).unwrap();
    let c = pace.insert(30u32).unwrap();

    // Two disjoint objects on the same page can be mutably borrowed simultaneously!
    {
        let mut wa = pace.write(a).unwrap();
        let mut wb = pace.write(b).unwrap();
        *wa += 5;
        *wb += 7;
        // Same-object write or read while write lease is live fails with Conflict.
        assert_eq!(pace.read(a).unwrap_err(), Error::Conflict);
        assert_eq!(pace.write(a).unwrap_err(), Error::Conflict);
        assert_eq!(pace.destroy(a).unwrap_err(), Error::Conflict);
    }

    // Multiple shared readers on the same object succeed, while writer/destroy fails.
    {
        let r1 = pace.read(a).unwrap();
        let r2 = pace.read(a).unwrap();
        assert_eq!((*r1, *r2), (15, 15));
        assert_eq!(pace.write(a).unwrap_err(), Error::Conflict);
        assert_eq!(pace.destroy(a).unwrap_err(), Error::Conflict);
    }

    // Heterogeneous borrow_many: all-or-none validation.
    {
        let (ra, mut wb, mut wc) = pace
            .borrow_many((ReadAccess(a), WriteAccess(b), WriteAccess(c)))
            .unwrap();
        assert_eq!(*ra, 15);
        *wb *= 2;
        *wc += 1;
    }
    assert_eq!((*pace.read(b).unwrap(), *pace.read(c).unwrap()), (54, 31));

    // Duplicate read in borrow_many succeeds.
    {
        let [r1, r2] = pace.borrow_many([ReadAccess(a), ReadAccess(a)]).unwrap();
        assert_eq!((*r1, *r2), (15, 15));
    }

    // Conflicting duplicate write or read+write in borrow_many fails cleanly with no partial locks.
    assert_eq!(
        pace.borrow_many((ReadAccess(a), WriteAccess(a)))
            .err()
            .unwrap(),
        Error::Conflict
    );
    assert_eq!(
        pace.borrow_many([WriteAccess(a), WriteAccess(a)])
            .err()
            .unwrap(),
        Error::Conflict
    );
    // Verify no lease remained stuck after failed borrow_many!
    *pace.write(a).unwrap() = 99;
    assert_eq!(*pace.read(a).unwrap(), 99);

    pace.try_close().unwrap();
}

#[test]
fn pinned_not_unpin_stability_and_pin_mut_projection() {
    struct PinnedSelfRef {
        value: u64,
        self_addr: usize,
        _pin: PhantomPinned,
    }

    let pace = LocalPace::new(Config::new(65536)).unwrap();
    let h = pace
        .insert(PinnedSelfRef {
            value: 1,
            self_addr: 0,
            _pin: PhantomPinned,
        })
        .unwrap();

    let recorded_addr;
    {
        let mut lease = pace.write(h).unwrap();
        let mut pinned: Pin<&mut PinnedSelfRef> = lease.as_pin_mut();
        let addr = (&*pinned as *const PinnedSelfRef) as usize;
        // SAFETY: updating non-structural `self_addr` / `value` inside Pin<&mut T>.
        unsafe {
            let inner = Pin::get_unchecked_mut(pinned.as_mut());
            inner.self_addr = addr;
            inner.value = 77;
        }
        recorded_addr = addr;
    }

    pace.with_write(h, |mut p| {
        let cur_addr = (&*p as *const PinnedSelfRef) as usize;
        assert_eq!(cur_addr, recorded_addr);
        assert_eq!(p.value, 77);
        unsafe {
            Pin::get_unchecked_mut(p.as_mut()).value = 88;
        }
    })
    .unwrap();

    let r = pace.read(h).unwrap();
    let r_pin: Pin<&PinnedSelfRef> = r.as_pin();
    assert_eq!((&*r_pin as *const PinnedSelfRef) as usize, recorded_addr);
    assert_eq!(r_pin.value, 88);
    drop(r);

    pace.try_close().unwrap();
}

#[test]
fn zst_exact_once_drop_high_align_and_aliasing_exclusion() {
    static ZST_DROPS: AtomicUsize = AtomicUsize::new(0);

    #[repr(align(256))]
    #[derive(Debug)]
    struct HighAlignZst {
        _pin: PhantomPinned,
    }
    impl Drop for HighAlignZst {
        fn drop(&mut self) {
            ZST_DROPS.fetch_add(1, Ordering::SeqCst);
        }
    }

    ZST_DROPS.store(0, Ordering::SeqCst);
    let pace = LocalPace::new(Config::new(4096)).unwrap();
    let h1 = pace
        .insert(HighAlignZst {
            _pin: PhantomPinned,
        })
        .unwrap();
    let h2 = pace
        .insert(HighAlignZst {
            _pin: PhantomPinned,
        })
        .unwrap();

    // Even ZSTs enforce exclusive write vs read/write exclusion!
    {
        let w1 = pace.write(h1).unwrap();
        let p: *const HighAlignZst = &*w1.as_pin();
        assert_eq!((p as usize) % 256, 0);
        assert_eq!(pace.read(h1).unwrap_err(), Error::Conflict);
        // Distinct ZST h2 can still be accessed simultaneously.
        let r2 = pace.read(h2).unwrap();
        assert_eq!(((&*r2 as *const HighAlignZst) as usize) % 256, 0);
    }

    pace.destroy(h1).unwrap();
    assert_eq!(ZST_DROPS.load(Ordering::SeqCst), 1);
    pace.try_close().unwrap();
    assert_eq!(ZST_DROPS.load(Ordering::SeqCst), 2);
}

#[test]
fn oversized_and_high_alignment_dedicated_pages() {
    #[repr(align(256))]
    struct HighAlign([u8; 64]);

    let pace = LocalPace::new(
        Config::new(65536)
            .with_page_size(256)
            .with_max_alignment(32),
    )
    .unwrap();
    let h_big = pace.insert([0xABu8; 1024]).unwrap();
    let h_hi = pace.insert(HighAlign([0x5Cu8; 64])).unwrap();

    {
        let r_big = pace.read(h_big).unwrap();
        assert_eq!(r_big.len(), 1024);
        assert!(r_big.iter().all(|&b| b == 0xAB));
        let r_hi = pace.read(h_hi).unwrap();
        assert_eq!(((&*r_hi as *const HighAlign) as usize) % 256, 0);
        assert!(r_hi.0.iter().all(|&b| b == 0x5C));
    }

    pace.destroy(h_big).unwrap();
    pace.destroy(h_hi).unwrap();
    assert_eq!(pace.charged(), 0);
    assert_eq!(pace.outstanding(), 0);
}

#[test]
fn wrong_type_and_cross_instance_handles_rejected() {
    let pace1 = LocalPace::new(Config::new(16384)).unwrap();
    let pace2 = LocalPace::new(Config::new(16384)).unwrap();

    let h1 = pace1.insert(123u64).unwrap();
    assert_eq!(pace2.read(h1).unwrap_err(), Error::CrossInstance);
    assert_eq!(pace2.write(h1).unwrap_err(), Error::CrossInstance);
    assert_eq!(pace2.destroy(h1).unwrap_err(), Error::CrossInstance);

    // Same size & alignment (u64 vs i64) must still fail WrongType after slot reuse
    // or across distinct types (same layout != same type).
    let h_u64 = pace1.insert(1u64).unwrap();
    pace1.destroy(h_u64).unwrap();
    let h_i64 = pace1.insert(2i64).unwrap();
    // h_u64 might point to the reused slot; stale generation or wrong type rejects it!
    assert!(matches!(
        pace1.read(h_u64),
        Err(Error::StaleGeneration | Error::WrongType)
    ));
    assert_eq!(*pace1.read(h_i64).unwrap(), 2i64);
}

#[test]
fn insert_failure_preserves_caller_value_and_rolls_back_metadata() {
    struct OwnedFlag(Rc<Cell<bool>>);
    impl Drop for OwnedFlag {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    let pace = LocalPace::new(Config::new(0)).unwrap();
    let flag = Rc::new(Cell::new(false));
    let err: InsertError<OwnedFlag> = pace.insert(OwnedFlag(Rc::clone(&flag))).unwrap_err();
    assert!(matches!(err.error, Error::LimitExceeded { .. }));
    assert!(
        !flag.get(),
        "caller value must not be dropped on insert failure"
    );
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
    drop(err);
    assert!(flag.get());

    // Exact capacity conservation when a second object overflows budget:
    // preexisting object and capacity stay intact, newly acquired page rolls back!
    let pace_p = LocalPace::new(Config::new(65536).with_page_size(512)).unwrap();
    let _first = pace_p.insert([0u8; 400]).unwrap();
    let charge_for_one = pace_p.charged();
    let exact_pace = LocalPace::new(Config::new(charge_for_one).with_page_size(512)).unwrap();
    let first = exact_pace.insert([1u8; 400]).unwrap();
    assert_eq!(exact_pace.charged(), charge_for_one);
    let flag2 = Rc::new(Cell::new(false));
    let err2 = exact_pace
        .insert(([2u8; 400], OwnedFlag(Rc::clone(&flag2))))
        .unwrap_err();
    assert!(matches!(err2.error, Error::LimitExceeded { .. }));
    assert!(!flag2.get());
    assert_eq!(exact_pace.charged(), charge_for_one);
    assert_eq!(exact_pace.outstanding(), charge_for_one);
    assert!(exact_pace.read(first).unwrap().iter().all(|&b| b == 1));
    drop(err2);
    assert!(flag2.get());
    exact_pace.try_close().unwrap();
}

#[test]
fn drop_exact_once_on_destroy_and_close() {
    static DROPS: AtomicUsize = AtomicUsize::new(0);
    struct Counter(#[allow(dead_code)] u64);
    impl Drop for Counter {
        fn drop(&mut self) {
            DROPS.fetch_add(1, Ordering::SeqCst);
        }
    }

    DROPS.store(0, Ordering::SeqCst);
    let pace = LocalPace::new(Config::new(16384)).unwrap();
    let a = pace.insert(Counter(1)).unwrap();
    let _b = pace.insert(Counter(2)).unwrap();
    let _c = pace.insert(Counter(3)).unwrap();
    pace.destroy(a).unwrap();
    assert_eq!(DROPS.load(Ordering::SeqCst), 1);
    pace.try_close().unwrap();
    assert_eq!(DROPS.load(Ordering::SeqCst), 3);
}

#[test]
#[cfg_attr(miri, ignore)]
fn destructor_panic_quarantines_never_replays_and_blocks_close() {
    static PANIC_DROPS: AtomicUsize = AtomicUsize::new(0);
    #[derive(Debug)]
    struct Bomb(u64);
    impl Drop for Bomb {
        fn drop(&mut self) {
            PANIC_DROPS.fetch_add(1, Ordering::SeqCst);
            if self.0 == 1 {
                panic!("destructor boom");
            }
        }
    }

    PANIC_DROPS.store(0, Ordering::SeqCst);
    let pace = LocalPace::new(Config::new(16384)).unwrap();
    let bomb = pace.insert(Bomb(1)).unwrap();
    let ok = pace.insert(Bomb(2)).unwrap();

    assert_eq!(pace.destroy(bomb).unwrap_err(), Error::Quarantined);
    assert_eq!(PANIC_DROPS.load(Ordering::SeqCst), 1);

    // Quarantined object cannot be accessed or re-dropped!
    assert_eq!(pace.read(bomb).unwrap_err(), Error::Quarantined);
    assert_eq!(pace.write(bomb).unwrap_err(), Error::Quarantined);
    assert_eq!(pace.destroy(bomb).unwrap_err(), Error::Quarantined);
    assert_eq!(PANIC_DROPS.load(Ordering::SeqCst), 1);

    // Unrelated object on the same page can still be read/destroyed.
    assert_eq!(pace.read(ok).unwrap().0, 2);
    pace.destroy(ok).unwrap();
    assert_eq!(PANIC_DROPS.load(Ordering::SeqCst), 2);

    // `try_close` reports incomplete close and retains quarantined backing charged!
    let close_err = pace.try_close().unwrap_err();
    assert_eq!(close_err.error, Error::IncompleteClose);
    assert!(close_err.root.charged() > 0);
    assert!(close_err.root.outstanding() > 0);
    assert_eq!(PANIC_DROPS.load(Ordering::SeqCst), 2);
    drop(close_err.root);
    assert_eq!(PANIC_DROPS.load(Ordering::SeqCst), 2);
}

#[test]
#[cfg_attr(miri, ignore)]
fn forgotten_lease_retains_charge_blocks_destroy_and_close_soundly() {
    static DROPS: AtomicUsize = AtomicUsize::new(0);
    struct Guarded(#[allow(dead_code)] u64);
    impl Drop for Guarded {
        fn drop(&mut self) {
            DROPS.fetch_add(1, Ordering::SeqCst);
        }
    }

    DROPS.store(0, Ordering::SeqCst);
    let pace = LocalPace::new(Config::new(16384)).unwrap();
    let h = pace.insert(Guarded(9)).unwrap();
    let other = pace.insert(Guarded(10)).unwrap();

    let lease = pace.read(h).unwrap();
    std::mem::forget(lease);

    // Leaked lease keeps `h` busy; `destroy(h)` fails cleanly without UB.
    assert_eq!(pace.destroy(h).unwrap_err(), Error::Conflict);
    // `other` can still be destroyed normally.
    pace.destroy(other).unwrap();
    assert_eq!(DROPS.load(Ordering::SeqCst), 1);

    // `try_close` cannot reclaim page with forgotten lease.
    let err = pace.try_close().unwrap_err();
    assert_eq!(err.error, Error::IncompleteClose);
    assert!(err.root.charged() > 0);
    assert!(err.root.outstanding() > 0);
    // Dropping incomplete root must NOT drop `h` or free its backing!
    drop(err.root);
    assert_eq!(DROPS.load(Ordering::SeqCst), 1);
}

#[cfg(not(miri))]
#[test]
fn compile_fail_guards_pin_and_thread_bounds() {
    use std::fs;
    use std::process::Command;

    let work_dir = std::env::temp_dir().join(format!("pace-m2-cf-{}", std::process::id()));
    fs::create_dir_all(&work_dir).unwrap();
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let rlib = work_dir.join("libpace.rlib");
    let build_lib = Command::new("rustc")
        .args(["--edition=2024", "--crate-type=lib", "--crate-name=pace"])
        .arg(format!("{manifest_dir}/src/lib.rs"))
        .arg("-o")
        .arg(&rlib)
        .output()
        .unwrap();
    assert!(
        build_lib.status.success(),
        "failed to compile pace rlib: {}",
        String::from_utf8_lossy(&build_lib.stderr)
    );

    let cases = [
        (
            "read_ref_escape",
            r#"
            use pace::{Config, LocalPace};
            fn main() {
                let p = LocalPace::new(Config::new(4096)).unwrap();
                let h = p.insert(1u64).unwrap();
                let r: &u64 = {
                    let lease = p.read(h).unwrap();
                    &*lease
                };
                let _ = r;
            }
            "#,
            "does not live long enough",
        ),
        (
            "write_ref_escape",
            r#"
            use pace::{Config, LocalPace};
            fn main() {
                let p = LocalPace::new(Config::new(4096)).unwrap();
                let h = p.insert_movable(1u64).unwrap();
                let r: &mut u64 = {
                    let mut lease = p.write(h).unwrap();
                    &mut *lease
                };
                let _ = r;
            }
            "#,
            "does not live long enough",
        ),
        (
            "with_read_escape",
            r#"
            use pace::{Config, LocalPace};
            fn main() {
                let p = LocalPace::new(Config::new(4096)).unwrap();
                let h = p.insert(1u64).unwrap();
                let r: &u64 = p.with_read(h, |v| v).unwrap();
                let _ = r;
            }
            "#,
            "lifetime may not live long enough",
        ),
        (
            "not_unpin_insert_movable",
            r#"
            use std::marker::PhantomPinned;
            use pace::{Config, LocalPace};
            fn main() {
                let p = LocalPace::new(Config::new(4096)).unwrap();
                let _ = p.insert_movable(PhantomPinned);
            }
            "#,
            "cannot be unpinned",
        ),
        (
            "not_unpin_write_lease_deref_mut",
            r#"
            use std::marker::PhantomPinned;
            use pace::{Config, LocalPace};
            fn main() {
                let p = LocalPace::new(Config::new(4096)).unwrap();
                let h = p.insert(PhantomPinned).unwrap();
                let mut lease = p.write(h).unwrap();
                let _m: &mut PhantomPinned = &mut *lease;
            }
            "#,
            "cannot borrow data in dereference",
        ),
        (
            "local_pace_not_send_or_sync",
            r#"
            use pace::LocalPace;
            fn assert_send<T: Send>() {}
            fn main() {
                assert_send::<LocalPace>();
            }
            "#,
            "cannot be sent between threads safely",
        ),
        (
            "read_lease_not_send",
            r#"
            use pace::ReadLease;
            fn assert_send<T: Send>() {}
            fn main() {
                assert_send::<ReadLease<'static, u64>>();
            }
            "#,
            "cannot be sent between threads safely",
        ),
        (
            "handle_invariant_in_t",
            r#"
            use pace::Handle;
            fn coerce(h: Handle<for<'a> fn(&'a u8)>) -> Handle<fn(&'static u8)> { h }
            fn main() { let _ = coerce; }
            "#,
            "mismatched types",
        ),
    ];

    for (name, code, expected) in cases {
        let src = work_dir.join(format!("{name}.rs"));
        let out_bin = work_dir.join(name);
        fs::write(&src, code).unwrap();
        let output = Command::new("rustc")
            .args(["--edition=2024", "--crate-type=bin"])
            .arg("--extern")
            .arg(format!("pace={}", rlib.display()))
            .arg(&src)
            .arg("-o")
            .arg(&out_bin)
            .output()
            .unwrap();
        assert!(
            !output.status.success(),
            "compile-fail case `{name}` unexpectedly compiled!"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains(expected),
            "compile-fail case `{name}` failed with unexpected error:\n{stderr}"
        );
        let _ = fs::remove_file(&src);
        let _ = fs::remove_file(&out_bin);
    }

    let _ = fs::remove_file(&rlib);
    let _ = fs::remove_dir(&work_dir);
    assert!(size_of::<Handle<u64>>() > 0);
}
