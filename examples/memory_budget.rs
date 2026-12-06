//! Hard-budget accounting: fill the root until insertion fails with
//! `LimitExceeded` (the value is returned intact), inspect `stats`, then
//! destroy everything and close.
//!
//! Run with `cargo run --example memory_budget`.

use pace::{Config, Error, LocalPace};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pace = LocalPace::new(Config::new(256 * 1024))?;
    println!("initial stats: {:?}", pace.stats());

    let mut handles = Vec::new();
    loop {
        match pace.insert_movable(999u64) {
            Ok(handle) => handles.push(handle),
            Err(err) => {
                // The caller's value is preserved on pre-insert failure.
                match err.error {
                    Error::LimitExceeded {
                        requested,
                        available,
                    } => println!(
                        "limit reached: requested {requested} bytes with {available} available"
                    ),
                    other => panic!("unexpected insert error: {other:?}"),
                }
                assert_eq!(err.value, 999);
                break;
            }
        }
    }
    println!(
        "after {} inserts: charged={} available={} limit={}",
        handles.len(),
        pace.charged(),
        pace.available(),
        pace.stats().limit
    );

    for handle in handles {
        pace.destroy(handle)?;
    }
    // Released pages may be retained warm for reuse; explicit close is
    // what guarantees full release.
    println!("after destroy: charged={}", pace.charged());

    pace.try_close()?;
    println!("memory_budget OK");
    Ok(())
}
