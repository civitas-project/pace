//! Cross-engine transaction: a checked delta on a typed counter and a
//! byte-range overwrite on a stream commit together under one request.
//! Checked-overflow and out-of-bounds failures leave both sides unchanged.
//!
//! Run with `cargo run --example cross_engine_transaction`.

use pace::{Config, SharedPace};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pace = SharedPace::new(Config::new(256 * 1024))?;
    let counter = pace.insert(10i64)?;
    let stream = pace.create_stream()?;
    pace.stream_append(stream, b"hello")?;

    assert_eq!(
        pace.tx_delta_and_stream_overwrite(counter, 5, stream, 0, b"HI")?,
        15
    );
    let mut out = [0u8; 5];
    pace.stream_read(stream, 0, &mut out)?;
    assert_eq!(&out, b"HIllo");

    // Checked overflow: neither the counter nor the stream changes.
    assert!(
        pace.tx_delta_and_stream_overwrite(counter, i64::MAX, stream, 0, b"XX")
            .is_err()
    );
    assert_eq!(pace.with_read(counter, |value| *value)?, 15);
    pace.stream_read(stream, 0, &mut out)?;
    assert_eq!(&out, b"HIllo");

    pace.stream_close(stream)?;
    pace.destroy(counter)?;
    pace.try_close()?;
    println!("cross_engine_transaction OK");
    Ok(())
}
