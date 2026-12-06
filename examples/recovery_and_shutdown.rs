//! Recovery and shutdown: a live lease blocks close with
//! `IncompleteClose` (never a forced revoke). Dropping the holder lets a
//! bounded retry complete the close; diagnostics show the phase change.
//!
//! Run with `cargo run --example recovery_and_shutdown`.

use pace::{Config, Error, LifecyclePhase, SharedPace};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pace = SharedPace::new(Config::new(256 * 1024))?;
    let held = pace.insert(1u64)?;
    pace.insert(2u64)?;

    let lease = pace.read(held)?;
    assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
    let during = pace.diagnostics();
    assert_eq!(during.phase, LifecyclePhase::Closing);
    assert!(during.active_leases >= 1);
    println!(
        "closing with live lease: live_objects={} active_leases={}",
        during.live_objects, during.active_leases
    );

    drop(lease);
    for _ in 0..100 {
        match pace.close_poll() {
            Ok(()) => break,
            Err(Error::IncompleteClose) => std::thread::yield_now(),
            Err(error) => return Err(Box::new(error)),
        }
    }
    assert_eq!(pace.diagnostics().phase, LifecyclePhase::Closed);
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
    println!("recovery_and_shutdown OK");
    Ok(())
}
