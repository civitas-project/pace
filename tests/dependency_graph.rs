use std::sync::{Arc, Mutex};

use pace::{Config, Error, LocalPace, SharedPace};

struct LogDrop {
    name: &'static str,
    log: Arc<Mutex<Vec<&'static str>>>,
}

impl Drop for LogDrop {
    fn drop(&mut self) {
        self.log.lock().unwrap().push(self.name);
    }
}

#[test]
fn dependency_enforces_destruction_order_multiplicity_and_reverse_close() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();

    // Insert `B` BEFORE `A`, then make `A` depend on `B`: `try_close` MUST still
    // destroy `A` BEFORE `B` (despite slot index ordering).
    let b = pace
        .insert(LogDrop {
            name: "B",
            log: Arc::clone(&log),
        })
        .unwrap();
    let a = pace
        .insert(LogDrop {
            name: "A",
            log: Arc::clone(&log),
        })
        .unwrap();

    // Add duplicate dependency edges (multiplicity = 2).
    pace.add_dependency(a, b).unwrap();
    pace.add_dependency(a, b).unwrap();

    // Self-edge rejected immediately.
    assert_eq!(pace.add_dependency(a, a), Err(Error::CycleDetected));

    // Destroying `B` while `A -> B` exists is rejected cleanly (`DependencyFailed`).
    assert_eq!(pace.destroy(b), Err(Error::DependencyFailed));

    // Removing one multiplicity leaves the edge active (`B` still protected).
    pace.remove_dependency(a, b).unwrap();
    assert_eq!(pace.destroy(b), Err(Error::DependencyFailed));

    // `try_close` destroys `A` first, then `B`, returning budget to zero!
    pace.try_close().unwrap();
    assert_eq!(*log.lock().unwrap(), vec!["A", "B"]);
}

#[test]
fn group_destroy_rejects_outside_edges_and_cycles_then_destroys_parallel_waves() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();

    // Diamond + outside leaf:
    //   outside -> a1
    //   a1 -> mid, a2 -> mid
    //   mid -> root_dep
    let root_dep = pace
        .insert(LogDrop {
            name: "root_dep",
            log: Arc::clone(&log),
        })
        .unwrap();
    let mid = pace
        .insert(LogDrop {
            name: "mid",
            log: Arc::clone(&log),
        })
        .unwrap();
    let a1 = pace
        .insert(LogDrop {
            name: "a1",
            log: Arc::clone(&log),
        })
        .unwrap();
    let a2 = pace
        .insert(LogDrop {
            name: "a2",
            log: Arc::clone(&log),
        })
        .unwrap();
    let outside = pace
        .insert(LogDrop {
            name: "outside",
            log: Arc::clone(&log),
        })
        .unwrap();

    pace.add_dependency(outside, a1).unwrap();
    pace.add_dependency(a1, mid).unwrap();
    pace.add_dependency(a2, mid).unwrap();
    pace.add_dependency(mid, root_dep).unwrap();

    // Sub-group missing `outside` has external incoming edge -> rejected atomically!
    assert_eq!(
        pace.group_destroy(&[a1.any(), a2.any(), mid.any(), root_dep.any()]),
        Err(Error::DependencyFailed)
    );
    // Objects remained Alive (not partially marked Destroying).
    assert_eq!(pace.with_read(a1, |v| v.name).unwrap(), "a1");

    // Introduce a cycle `root_dep -> outside` -> full group rejects cleanly with `CycleDetected`.
    pace.add_dependency(root_dep, outside).unwrap();
    assert_eq!(
        pace.group_destroy(&[outside.any(), a1.any(), a2.any(), mid.any(), root_dep.any()]),
        Err(Error::CycleDetected)
    );
    // Break cycle via `remove_dependency`.
    pace.remove_dependency(root_dep, outside).unwrap();

    let pace = Arc::new(pace);
    // Ready nodes execute on workers in dependency order.
    let workers = if cfg!(miri) { 2 } else { 3 };
    let count = pace
        .group_destroy_parallel(
            &[root_dep.any(), mid.any(), a2.any(), a1.any(), outside.any()],
            workers,
        )
        .unwrap();
    assert_eq!(count, 5);
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));

    let order = log.lock().unwrap();
    assert_eq!(order.len(), 5);
    let pos = |name: &str| order.iter().position(|&x| x == name).unwrap();
    assert!(pos("outside") < pos("a1"));
    assert!(pos("a1") < pos("mid"));
    assert!(pos("a2") < pos("mid"));
    assert!(pos("mid") < pos("root_dep"));
    drop(order);
}

#[test]
fn strict_cycle_retains_safely_across_try_close_until_explicit_break() {
    let pace = LocalPace::new(Config::new(256 * 1024)).unwrap();
    let x = pace.insert(10u64).unwrap();
    let y = pace.insert(20u64).unwrap();
    pace.add_dependency(x, y).unwrap();
    pace.add_dependency(y, x).unwrap();

    // Strict cycle cannot be ordered safely on close -> returns IncompleteClose cleanly.
    let err = pace.try_close().unwrap_err();
    assert_eq!(err.error, Error::IncompleteClose);
    let pace = err.root;

    // Breaking one edge makes DAG valid -> try_close succeeds to 0 bytes charged.
    pace.remove_dependency(y, x).unwrap();
    pace.try_close().unwrap();
}

#[cfg_attr(miri, ignore)]
#[test]
fn shared_close_allows_dependency_cleanup() {
    let pace = pace::SharedPace::new(Config::new(256 * 1024)).unwrap();
    let x = pace.insert(1u64).unwrap();
    let y = pace.insert(2u64).unwrap();
    pace.add_dependency(x, y).unwrap();
    pace.add_dependency(y, x).unwrap();
    let err = pace.try_close().unwrap_err();
    assert_eq!(err.error, Error::IncompleteClose);
    let pace = err.root;
    pace.remove_dependency(y, x).unwrap();
    pace.try_close().unwrap();
}

#[cfg_attr(miri, ignore)]
#[test]
fn panicking_dependent_destructor_quarantines_and_protects_dependency_target() {
    struct Bomb;
    impl Drop for Bomb {
        fn drop(&mut self) {
            panic!("boom during dependent drop");
        }
    }

    let drops = Arc::new(Mutex::new(0usize));
    struct Target(Arc<Mutex<usize>>);
    impl Drop for Target {
        fn drop(&mut self) {
            *self.0.lock().unwrap() += 1;
        }
    }

    let pace = LocalPace::new(Config::new(256 * 1024)).unwrap();
    let dep = pace.insert(Bomb).unwrap();
    let target = pace.insert(Target(Arc::clone(&drops))).unwrap();
    pace.add_dependency(dep, target).unwrap();

    // `group_destroy` runs `dep` first -> panics & quarantines `dep`, and MUST NOT
    // destroy `target` while `dep`'s destructor quarantined.
    let res = pace.group_destroy(&[dep.any(), target.any()]);
    assert_eq!(res, Err(Error::Quarantined));
    assert_eq!(*drops.lock().unwrap(), 0);

    // `try_close` retains quarantined & dependency-protected objects cleanly.
    let err = pace.try_close().unwrap_err();
    assert_eq!(err.error, Error::IncompleteClose);
    drop(err.root);
    assert_eq!(*drops.lock().unwrap(), 0);
}
