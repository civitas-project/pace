//! Deferred requests: submit a write behind a held read lease, observe
//! `Pending`, release the holder, poll (bounded) until `Granted`, accept
//! it, and cancel a second deferred request explicitly.
//!
//! Run with `cargo run --example deferred_requests`.

use pace::{Config, RequestStatus, SharedPace};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pace = SharedPace::new(Config::new(256 * 1024))?;
    let cell = pace.insert(1u64)?;

    let holder = pace.read(cell)?;
    let writer = pace.submit_write(cell)?;
    assert_eq!(pace.poll_request(writer)?, RequestStatus::Pending);
    drop(holder);

    let mut granted = false;
    for _ in 0..100 {
        if pace.poll_request(writer)? == RequestStatus::Granted {
            granted = true;
            break;
        }
        std::thread::yield_now();
    }
    assert!(granted, "writer was not granted after the holder released");

    let mut lease = pace.try_accept_write(writer, cell)?;
    *lease = 2;

    let reader = pace.submit_read(cell)?;
    pace.cancel_request(reader)?;
    assert_eq!(pace.poll_request(reader)?, RequestStatus::Canceled);
    pace.retire_request(reader)?;

    drop(lease);
    pace.retire_request(writer)?;
    assert_eq!(pace.with_read(cell, |value| *value)?, 2);

    pace.destroy(cell)?;
    pace.try_close()?;
    println!("deferred_requests OK");
    Ok(())
}
