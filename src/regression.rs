//! Resource-level primitive tests, plus identity exhaustion.

use crate::{
    CheckedLayout, Instance, Ledger,
    backend::{FailSchedule, FallibleBackend},
};

const PAGE: usize = 4096;

#[test]
fn reservation_and_charge_are_distinct() {
    let ledger = Ledger::new(10);
    let reservation = ledger.reserve(7).unwrap();
    assert_eq!(ledger.charged(), 0);
    let charge = reservation.commit();
    assert_eq!(ledger.charged(), 7);
    drop(charge);
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn independently_constructed_issuers_share_instance_namespace() {
    let first = Instance::new().issue().unwrap();
    let second = Instance::new().issue().unwrap();
    assert_ne!(first, second);
}

#[test]
fn backing_owns_charge_until_actual_deallocation_and_rolls_back_failure() {
    let layout = CheckedLayout::from_size_align(31, 16).unwrap();
    let size = layout.padded_size();
    let ledger = Ledger::new(size);
    let backend = FallibleBackend::new();
    backend.set_schedule(FailSchedule::FailNth(1));
    assert!(backend.allocate(&ledger, layout).is_err());
    assert_eq!(
        (
            ledger.reserved(),
            ledger.charged(),
            backend.stats().outstanding
        ),
        (0, 0, 0)
    );
    let allocation = backend.allocate(&ledger, layout).unwrap();
    assert_eq!(
        (
            ledger.reserved(),
            ledger.charged(),
            backend.stats().outstanding
        ),
        (0, size, size)
    );
    assert!(backend.allocate(&ledger, layout).is_err());
    drop(allocation);
    assert_eq!((ledger.available(), backend.stats().outstanding), (size, 0));
}

#[test]
fn failed_multi_acquisition_restores_real_backing_and_ledger() {
    let layout = CheckedLayout::from_size_align(47, 16).unwrap();
    let size = layout.padded_size();
    for fail in 2..=4 {
        let ledger = Ledger::new(size * 4);
        let backend = FallibleBackend::new();
        let retained = backend.allocate(&ledger, layout).unwrap();
        backend.set_schedule(FailSchedule::FailNth(fail));
        let result = (|| {
            let _a = backend.allocate(&ledger, layout)?;
            let _b = backend.allocate(&ledger, layout)?;
            let _c = backend.allocate(&ledger, layout)?;
            Ok::<_, crate::Error>(())
        })();
        assert!(result.is_err());
        assert_eq!(
            (
                ledger.reserved(),
                ledger.charged(),
                backend.stats().outstanding
            ),
            (0, size, size)
        );
        drop(retained);
        assert_eq!(
            (ledger.available(), backend.stats().outstanding),
            (size * 4, 0)
        );
    }
}

#[test]
fn r02_metadata_and_payload_charged_within_hard_limit() {
    let ledger = Ledger::new(PAGE);
    let backend = FallibleBackend::new();

    // Page descriptor (metadata) charged separately from the payload, both
    // inside the same limit (fixture mirrors the 4096-byte page).
    let descriptor = CheckedLayout::from_size_align(96, 8).unwrap();
    let payload = CheckedLayout::from_size_align(4000, 16).unwrap();
    assert_eq!(descriptor.padded_size() + payload.padded_size(), PAGE);

    let r_desc = ledger.reserve(descriptor.padded_size()).unwrap();
    let r_payload = ledger.reserve(payload.padded_size()).unwrap();
    assert_eq!(ledger.available(), 0);
    assert_eq!(ledger.reserved(), PAGE);
    assert_eq!(ledger.charged(), 0);

    let _charge_desc = r_desc.commit();
    let _charge_payload = r_payload.commit();
    assert_eq!(ledger.available(), 0);
    assert_eq!(ledger.charged(), PAGE);

    // No byte remains: one byte over the limit is rejected.
    assert!(ledger.reserve(1).is_none());

    // Backend observes the actual controlled allocation separately.
    let backing_ledger = Ledger::new(PAGE);
    let alloc = backend.allocate(&backing_ledger, payload).unwrap();
    assert_eq!(backend.stats().outstanding, payload.padded_size());
    assert_eq!(backend.stats().peak, payload.padded_size());
    drop(alloc);
    assert_eq!(backend.stats().outstanding, 0);
    assert_eq!(backend.stats().peak, payload.padded_size()); // peak retains history

    // Release charges -> ledger fully restored.
    drop(_charge_desc);
    drop(_charge_payload);
    assert_eq!(ledger.available(), PAGE);
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn r02_limit_boundary_exact_and_one_byte_short() {
    // Exact limit succeeds; one byte over fails.
    let ledger = Ledger::new(PAGE);
    let _reservation = ledger.reserve(PAGE).unwrap();
    assert!(ledger.reserve(1).is_none());

    // One byte short succeeds.
    let ledger = Ledger::new(PAGE);
    let _reservation = ledger.reserve(PAGE - 1).unwrap();
    assert_eq!(ledger.available(), 1);
    assert!(ledger.reserve(2).is_none());
}

#[test]
fn r03_fail_after_every_acquisition_including_first_rolls_back() {
    let ledger = Ledger::new(PAGE);
    let backend = FallibleBackend::new();
    let layout = CheckedLayout::from_size_align(512, 64).unwrap();
    let padded = layout.padded_size();

    assert_eq!(ledger.available(), PAGE);
    assert_eq!(backend.stats().outstanding, 0);

    // Fail acquisition k for k = 1 (first), 2, 3: prestate and newly acquired
    // capacity restored each time; nothing retained.
    for attempt in 1..=3usize {
        let backend = FallibleBackend::new();
        let backing_ledger = Ledger::new(PAGE);
        backend.set_schedule(FailSchedule::FailNth(attempt));
        let mut acquired = Vec::new();
        for _ in 1..attempt {
            let reservation = ledger.reserve(padded).unwrap();
            let allocation = backend.allocate(&backing_ledger, layout).unwrap();
            acquired.push((allocation, reservation));
        }
        let reservation = ledger.reserve(padded).unwrap();
        assert!(backend.allocate(&backing_ledger, layout).is_err());
        drop(reservation);
        drop(acquired);
        assert_eq!(
            ledger.available(),
            PAGE,
            "attempt {attempt}: prestate restored"
        );
        assert_eq!(
            backend.stats().outstanding,
            0,
            "attempt {attempt}: no new capacity retained"
        );
    }

    // Schedule cleared: acquisition succeeds and backend records it.
    backend.set_schedule(FailSchedule::None);
    let _reservation = ledger.reserve(padded).unwrap();
    let backing_ledger = Ledger::new(PAGE);
    let alloc = backend.allocate(&backing_ledger, layout).unwrap();
    assert_eq!(backend.stats().outstanding, padded);
    drop(alloc);
    drop(_reservation);
    assert_eq!(backend.stats().outstanding, 0);
    assert_eq!(ledger.available(), PAGE);
}

#[test]
fn r03_preexisting_capacity_retained_during_failure() {
    let ledger = Ledger::new(PAGE);
    let backend = FallibleBackend::new();
    let layout = CheckedLayout::from_size_align(256, 64).unwrap();
    let padded = layout.padded_size();

    let backing_ledger = Ledger::new(PAGE);
    let retained = backend.allocate(&backing_ledger, layout).unwrap(); // existing retained capacity
    let available_before = ledger.available();
    let outstanding_before = backend.stats().outstanding;

    for attempt in 1..=2usize {
        // One preexisting allocation plus one failed call per preceding iteration.
        backend.set_schedule(FailSchedule::FailNth(attempt + 1));
        let reservation = ledger.reserve(padded).unwrap();
        assert!(backend.allocate(&backing_ledger, layout).is_err());
        drop(reservation);
        assert_eq!(
            ledger.available(),
            available_before,
            "attempt {attempt}: logical prestate restored"
        );
        assert_eq!(
            backend.stats().outstanding,
            outstanding_before,
            "attempt {attempt}: existing retained capacity unchanged"
        );
    }

    backend.set_schedule(FailSchedule::None);
    let _reservation = ledger.reserve(padded).unwrap();
    let _alloc = backend.allocate(&backing_ledger, layout).unwrap();
    assert_eq!(backend.stats().outstanding, outstanding_before + padded);
    drop(retained);
    drop(_alloc);
    assert_eq!(backend.stats().outstanding, 0);
}

#[test]
fn instance_issues_sequential_non_unset_ids() {
    let instance = Instance::new();
    let id1 = instance.issue().unwrap();
    let id2 = instance.issue().unwrap();
    assert_ne!(id1, crate::InstanceId::unset());
    assert!(id2.raw() > id1.raw());
}
