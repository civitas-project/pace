//! Minimal local lifecycle: insert a movable value, update it through
//! scoped leases, destroy it, and close the root.
//!
//! Run with `cargo run --example quick_start`.

use pace::{Config, LocalPace};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pace = LocalPace::new(Config::new(256 * 1024))?;
    let counter = pace.insert_movable(0i64)?;
    pace.with_write_unpin(counter, |value| *value += 1)?;
    assert_eq!(pace.with_read(counter, |value| *value)?, 1);
    pace.destroy(counter)?;
    pace.try_close()?;
    println!("quick_start OK");
    Ok(())
}
