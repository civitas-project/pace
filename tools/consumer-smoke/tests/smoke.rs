use std::sync::Arc;

use pace::{Config, Error, LifecyclePhase, LocalPace, ReadAccess, SharedPace, WriteAccess};

#[test]
fn external_consumer_end_to_end_and_error_contracts() {
    let local = LocalPace::new(Config::new(128 * 1024).with_page_size(512)).unwrap();
    let local_only = local.insert(std::rc::Rc::new(1u8)).unwrap();
    let share_ok = local.insert_shareable_movable(10i64).unwrap();

    // Cannot convert while non-shareable object exists.
    let err = local.try_into_shared().unwrap_err();
    assert_eq!(err.error, Error::IncompatibleMode);
    let local = err.root;
    local.destroy(local_only).unwrap();

    let shared = local.try_into_shared().unwrap();
    assert_eq!(shared.apply_delta_i64(share_ok, 15).unwrap(), 25);
    assert!(matches!(
        shared.apply_delta_i64(share_ok, i64::MAX),
        Err(Error::LayoutInvalid { .. })
    ));

    // Reentrant independent borrow succeeds; conflicting batch fails cleanly.
    shared
        .with_read(share_ok, |v| {
            assert_eq!(*v, 25);
            assert_eq!(shared.write(share_ok).unwrap_err(), Error::Conflict);
        })
        .unwrap();

    let sid = shared.create_stream().unwrap();
    shared.stream_append(sid, b"hello").unwrap();
    let mut out = [0u8; 5];
    shared.stream_read(sid, 0, &mut out).unwrap();
    assert_eq!(&out, b"hello");

    let shared_arc = Arc::new(shared);
    let job_ok = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let jok = Arc::clone(&job_ok);
    shared_arc
        .submit_job(0, move |p| {
            assert_eq!(
                p.borrow_many((WriteAccess(share_ok), ReadAccess(share_ok)))
                    .unwrap_err(),
                Error::Conflict
            );
            jok.store(true, std::sync::atomic::Ordering::SeqCst);
        })
        .unwrap();
    while !job_ok.load(std::sync::atomic::Ordering::SeqCst) {
        std::thread::yield_now();
    }

    let h2 = shared_arc.insert(99u64).unwrap();
    shared_arc.add_dependency(h2, share_ok).unwrap();
    assert_eq!(shared_arc.destroy(share_ok), Err(Error::DependencyFailed));

    while shared_arc.close_poll() == Err(Error::IncompleteClose) {
        std::thread::yield_now();
    }
    assert_eq!(shared_arc.diagnostics().phase, LifecyclePhase::Closed);
    assert_eq!((shared_arc.charged(), shared_arc.outstanding()), (0, 0));

    let s2 = SharedPace::new(Config::new(64 * 1024)).unwrap();
    s2.try_close().unwrap();
}
