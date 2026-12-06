use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use pace::{Config, Error, SharedPace};

const DEADLINE: Duration = Duration::from_secs(5);

#[test]
fn parallel_compaction_keeps_pinned_address_and_drops_each_value_once() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Value {
        bytes: [u8; 112],
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Value {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    let pace = Arc::new(
        SharedPace::new(Config::new(256 * 1024).with_workers(2).with_page_size(512)).unwrap(),
    );
    let counters = std::array::from_fn::<_, 9, _>(|_| Arc::new(AtomicUsize::new(0)));
    let value = |i: usize| Value {
        bytes: [i as u8; 112],
        drops: Arc::clone(&counters[i]),
    };
    let items: [_; 8] = std::array::from_fn(|i| pace.insert_movable(value(i)).unwrap());
    let pinned = pace.insert(value(8)).unwrap();
    let address = pace.with_read(pinned, std::ptr::from_ref).unwrap();
    for &item in &items[..3] {
        pace.destroy(item).unwrap();
    }
    assert!(pace.compact_parallel(2).unwrap().moved_objects >= 2);
    assert_eq!(pace.with_read(pinned, std::ptr::from_ref).unwrap(), address);
    for (i, &item) in items.iter().enumerate().skip(3) {
        assert_eq!(
            pace.with_read(item, |value| value.bytes).unwrap(),
            [i as u8; 112]
        );
        assert_eq!(counters[i].load(Ordering::Relaxed), 0);
        pace.destroy(item).unwrap();
    }
    pace.destroy(pinned).unwrap();
    assert!(
        counters
            .iter()
            .all(|counter| counter.load(Ordering::Relaxed) == 1)
    );
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
}

#[test]
fn saturated_pool_rejects_batch_before_marking_objects() {
    let pace = Arc::new(SharedPace::new(Config::new(256 * 1024).with_workers(1)).unwrap());
    let item = pace.insert(17_u32).unwrap();
    let (started, ready) = mpsc::channel();
    let (release, hold) = mpsc::channel();
    pace.submit_job(0, move |_| {
        started.send(()).unwrap();
        let _ = hold.recv_timeout(DEADLINE);
    })
    .unwrap();
    ready.recv_timeout(DEADLINE).unwrap();
    let result = pace.group_destroy_parallel(&[item.into()], 1);
    let _ = release.send(());
    assert_eq!(result, Err(Error::Conflict));
    assert_eq!(*pace.read(item).unwrap(), 17);
}

#[test]
fn worker_rejects_nested_parallel_batch_before_marking_objects() {
    let pace = Arc::new(SharedPace::new(Config::new(256 * 1024).with_workers(1)).unwrap());
    let item = pace.insert(17_u32).unwrap();
    let weak = Arc::downgrade(&pace);
    let (result, completed) = mpsc::channel();
    pace.submit_job(0, move |_| {
        let pace = weak.upgrade().unwrap();
        let _ = result.send(pace.group_destroy_parallel(&[item.into()], 1));
    })
    .unwrap();
    assert_eq!(
        completed.recv_timeout(DEADLINE).unwrap(),
        Err(Error::Conflict)
    );
    assert_eq!(*pace.read(item).unwrap(), 17);
    pace.destroy(item).unwrap();
}

#[test]
fn worker_rejects_nested_parallel_compaction_before_moving() {
    // callback schedule: a worker job that calls compact_parallel
    // is rejected before any move is staged (same batch-reservation
    // guard as nested group destruction).
    let pace = Arc::new(
        SharedPace::new(Config::new(256 * 1024).with_workers(1).with_page_size(512)).unwrap(),
    );
    let items: [_; 4] = std::array::from_fn(|i| pace.insert_movable([i as u8; 128]).unwrap());
    let weak = Arc::downgrade(&pace);
    let (result, completed) = mpsc::channel();
    pace.submit_job(0, move |_| {
        let pace = weak.upgrade().unwrap();
        let _ = result.send(pace.compact_parallel(1).map(|report| report.moved_objects));
    })
    .unwrap();
    assert_eq!(
        completed.recv_timeout(DEADLINE).unwrap(),
        Err(Error::Conflict)
    );
    for (i, &handle) in items.iter().enumerate() {
        assert_eq!(*pace.read(handle).unwrap(), [i as u8; 128]);
        pace.destroy(handle).unwrap();
    }
}

#[test]
fn successor_runs_while_unrelated_destructor_is_blocked() {
    struct Notify {
        started: mpsc::Sender<thread::ThreadId>,
        release: Option<Mutex<mpsc::Receiver<()>>>,
    }

    impl Drop for Notify {
        fn drop(&mut self) {
            let _ = self.started.send(thread::current().id());
            if let Some(release) = &self.release {
                let _ = release.lock().unwrap().recv_timeout(DEADLINE * 2);
            }
        }
    }

    let pace = Arc::new(SharedPace::new(Config::new(256 * 1024).with_workers(2)).unwrap());
    let (slow_started, slow) = mpsc::channel();
    let (release, hold) = mpsc::channel();
    let slow_handle = pace
        .insert(Notify {
            started: slow_started,
            release: Some(Mutex::new(hold)),
        })
        .unwrap();
    let predecessor = pace.insert(1_u32).unwrap();
    let outside = pace.insert(2_u32).unwrap();
    let (successor_started, successor) = mpsc::channel();
    let successor_handle = pace
        .insert(Notify {
            started: successor_started,
            release: None,
        })
        .unwrap();
    pace.add_dependency(predecessor, successor_handle).unwrap();

    thread::scope(|scope| {
        let batch = scope.spawn(|| {
            let caller = thread::current().id();
            let result = pace.group_destroy_parallel(
                &[
                    slow_handle.into(),
                    predecessor.into(),
                    successor_handle.into(),
                ],
                2,
            );
            (caller, result)
        });
        let slow_worker = slow.recv_timeout(DEADLINE);
        let successor_worker = successor.recv_timeout(DEADLINE);
        let graph_edit = pace.add_dependency(outside, slow_handle);
        let closing = pace.close_poll();
        let _ = release.send(());
        let (caller, result) = batch.join().unwrap();
        assert_eq!(result, Ok(3));
        assert!(
            graph_edit.is_err(),
            "a claimed destructor cannot gain an incoming edge"
        );
        assert_eq!(closing, Err(Error::IncompleteClose));
        let slow_worker = slow_worker.unwrap();
        let successor_worker = successor_worker.expect("unrelated branch must not delay successor");
        assert_ne!(slow_worker, caller);
        assert_ne!(successor_worker, caller);
        assert_ne!(successor_worker, slow_worker);
    });
}

#[test]
#[ignore = "run in release with --ignored --nocapture for comparative timings"]
fn crossover_group_destroy_serial_and_parallel_sizes() {
    // size sweep: identical independent items, serial versus
    // parallel group destroy, five paired samples per size (alternating
    // order). Setup is outside the timed region.
    const SIZES: [usize; 4] = [4, 16, 32, 64];
    const SAMPLES: usize = 5;
    for &size in &SIZES {
        let mut timings = [[0u128; 2]; SAMPLES];
        for (sample, times) in timings.iter_mut().enumerate() {
            for mode in [sample % 2, 1 - sample % 2] {
                let pace = Arc::new(
                    SharedPace::new(
                        Config::new(1024 * 1024)
                            .with_workers(4)
                            .with_page_size(4096),
                    )
                    .unwrap(),
                );
                let items: Vec<_> = (0..size).map(|i| pace.insert(i as u64).unwrap()).collect();
                let erased: Vec<_> = items.iter().map(|h| (*h).into()).collect();
                let now = std::time::Instant::now();
                let count = if mode == 0 {
                    pace.group_destroy(&erased).unwrap()
                } else {
                    pace.group_destroy_parallel(&erased, 4).unwrap()
                };
                times[mode] = now.elapsed().as_nanos();
                assert_eq!(count, size);
            }
        }
        for (mode, label) in [(0, "serial"), (1, "parallel")] {
            let mut times = timings.map(|sample| sample[mode]);
            times.sort_unstable();
            println!(
                "group_destroy {label} n={size}: median {} ns",
                times[SAMPLES / 2]
            );
        }
    }
}
