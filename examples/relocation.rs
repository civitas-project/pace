//! Relocation: pinned objects reject moves with `NotMovable`; explicitly
//! movable objects keep their stable handle and value across a move.
//! No lease is live while relocation runs.
//!
//! Run with `cargo run --example relocation`.

use pace::{Config, Error, LocalPace};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pace = LocalPace::new(Config::new(256 * 1024))?;
    let pinned = pace.insert([7u8; 64])?;
    let movable = pace.insert_movable([9u8; 64])?;

    assert_eq!(pace.relocate(pinned), Err(Error::NotMovable));

    pace.relocate(movable)?;
    assert_eq!(pace.with_read(movable, |value| *value)?, [9u8; 64]);
    assert_eq!(pace.with_read(pinned, |value| *value)?, [7u8; 64]);

    pace.destroy(movable)?;
    pace.destroy(pinned)?;
    pace.try_close()?;
    println!("relocation OK");
    Ok(())
}
