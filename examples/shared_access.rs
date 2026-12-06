//! Shared access from two scoped threads on disjoint objects, joined
//! deterministically before close.
//!
//! Run with `cargo run --example shared_access`.

use std::sync::Arc;
use std::thread;

use pace::{Config, Error, SharedPace};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pace = Arc::new(SharedPace::new(Config::new(256 * 1024))?);
    let left = pace.insert(0u64)?;
    let right = pace.insert(0u64)?;

    thread::scope(|scope| {
        let left_pace = Arc::clone(&pace);
        scope.spawn(move || {
            left_pace
                .with_write_unpin(left, |value| *value += 1)
                .unwrap();
        });
        let right_pace = Arc::clone(&pace);
        scope.spawn(move || {
            right_pace
                .with_write_unpin(right, |value| *value += 10)
                .unwrap();
        });
    });

    assert_eq!(pace.with_read(left, |value| *value)?, 1);
    assert_eq!(pace.with_read(right, |value| *value)?, 10);

    pace.destroy(left)?;
    pace.destroy(right)?;
    while pace.close_poll() == Err(Error::IncompleteClose) {
        thread::yield_now();
    }
    println!("shared_access OK");
    Ok(())
}
