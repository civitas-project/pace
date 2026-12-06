//! Parallel execution on the persistent worker pool: one bounded
//! compaction batch moves eligible objects concurrently. Correctness of
//! values and handles is asserted; no speedup is claimed.
//!
//! Run with `cargo run --example parallel_execution`.

use std::sync::Arc;

use pace::{Config, SharedPace};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pace = Arc::new(SharedPace::new(
        Config::new(256 * 1024).with_workers(2).with_page_size(512),
    )?);
    let handles: [_; 8] = std::array::from_fn(|i| pace.insert_movable([i as u8; 128]).unwrap());
    for &handle in &handles[..3] {
        pace.destroy(handle)?;
    }

    let report = pace.compact_parallel(2)?;
    println!(
        "moved={} reclaimed_pages={} skipped_busy={}",
        report.moved_objects, report.reclaimed_pages, report.skipped_busy
    );
    for (i, &handle) in handles.iter().enumerate().skip(3) {
        assert_eq!(*pace.read(handle).unwrap(), [i as u8; 128]);
    }

    for &handle in &handles[3..] {
        pace.destroy(handle)?;
    }
    while pace.close_poll().is_err() {
        std::thread::yield_now();
    }
    println!("parallel_execution OK");
    Ok(())
}
