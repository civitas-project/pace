use std::marker::PhantomPinned;
use std::pin::Pin;
use std::sync::Arc;
use std::thread;

use pace::{Config, Error, LifecyclePhase, LocalPace, ReadAccess, WriteAccess};

struct PinnedCounter {
    val: u64,
    _pin: PhantomPinned,
}

impl PinnedCounter {
    fn bump(self: Pin<&mut Self>, delta: u64) {
        // SAFETY: structural field update only; `self` is never moved out.
        let this = unsafe { self.get_unchecked_mut() };
        this.val += delta;
    }
}

fn main() {
    // 1. Local lifecycle + pinned object + stream + shareable conversion to SharedPace
    let local = LocalPace::new(Config::new(256 * 1024).with_warm_pages(2)).unwrap();
    let p_handle = local
        .insert_shareable(PinnedCounter {
            val: 10,
            _pin: PhantomPinned,
        })
        .unwrap();
    let count_h = local.insert_shareable_movable(0i64).unwrap();
    let sid = local.create_stream().unwrap();
    local.stream_append(sid, b"PACE-LOCAL").unwrap();

    local.with_write(p_handle, |p| p.bump(5)).unwrap();
    assert_eq!(local.with_read(p_handle, |p| p.val).unwrap(), 15);

    let shared = Arc::new(local.try_into_shared().unwrap());

    // 2. Concurrent multi-thread operations + cross-engine tx + dependency graph
    let dep_leaf = shared.insert(100u64).unwrap();
    let dep_child = shared.insert(200u64).unwrap();
    shared.add_dependency(dep_child, dep_leaf).unwrap();

    thread::scope(|s| {
        let sh = &shared;
        s.spawn(move || {
            sh.stream_append(sid, b"-SHARED").unwrap();
        });
        s.spawn(move || {
            let (mut l_cnt, mut l_leaf) = sh
                .borrow_many((WriteAccess(count_h), WriteAccess(dep_leaf)))
                .unwrap();
            *l_cnt += 7;
            *l_leaf += 1;
        });
    });

    shared
        .tx_delta_and_stream_overwrite(count_h, 3, sid, 0, b"RUST")
        .unwrap();
    assert_eq!(shared.with_read(count_h, |v| *v).unwrap(), 10);

    assert_eq!(
        shared.group_destroy_parallel(&[dep_leaf.any(), dep_child.any()], 2),
        Ok(2)
    );
    shared.stream_close(sid).unwrap();

    let (r_p, r_c) = shared
        .borrow_many((ReadAccess(p_handle), ReadAccess(count_h)))
        .unwrap();
    assert_eq!((r_p.val, *r_c), (15, 10));
    drop((r_p, r_c));

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match shared.close_poll() {
            Ok(()) => break,
            Err(Error::IncompleteClose) if std::time::Instant::now() < deadline => {
                thread::yield_now()
            }
            Err(error) => panic!("close failed: {error:?}"),
        }
    }
    assert_eq!(shared.diagnostics().phase, LifecyclePhase::Closed);
    assert_eq!((shared.charged(), shared.outstanding()), (0, 0));
    println!("pace_consumer_smoke OK");
}
