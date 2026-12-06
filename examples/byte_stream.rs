//! Segmented byte streams: append, read into a caller buffer, overwrite
//! in place, and close. There is no contiguous slice view; all access
//! goes through the stream operations below.
//!
//! Run with `cargo run --example byte_stream`.

use pace::{Config, LocalPace};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pace = LocalPace::new(Config::new(256 * 1024))?;
    let stream = pace.create_stream()?;

    pace.stream_append(stream, b"hello")?;
    pace.stream_overwrite(stream, 0, b"H")?;
    assert_eq!(pace.stream_len(stream)?, 5);

    let mut out = [0u8; 5];
    pace.stream_read(stream, 0, &mut out)?;
    assert_eq!(&out, b"Hello");

    pace.stream_close(stream)?;
    pace.try_close()?;
    println!("byte_stream OK");
    Ok(())
}
