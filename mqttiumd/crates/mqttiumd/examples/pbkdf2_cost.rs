//! The time of one `$7$` password check at a given iteration count.
//!
//! `cargo run --release -p mqttiumd --example pbkdf2_cost -- <iterations> [repetitions]`
//! prints one line per hash, in milliseconds. The iteration ceiling of
//! `password_file` (`auth::passwd::MAX_ITERATIONS`) is the largest count
//! whose single hash takes at most 250 ms on the target board.

use std::hint::black_box;
use std::process::ExitCode;
use std::time::Instant;

use mqttiumd::auth::passwd::pbkdf2_sha512;

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let Some(Ok(iterations)) = args.next().map(|a| a.parse::<u32>()) else {
        eprintln!("usage: pbkdf2_cost <iterations> [repetitions]");
        return ExitCode::from(2);
    };
    let repetitions = args.next().and_then(|a| a.parse::<u32>().ok()).unwrap_or(1);
    for _ in 0..repetitions {
        let started = Instant::now();
        black_box(pbkdf2_sha512(
            black_box(b"cost-probe"),
            &[7; 64],
            black_box(iterations.max(1)),
        ));
        let ms = started.elapsed().as_secs_f64() * 1e3;
        println!("{iterations} iterations: {ms:.1} ms");
    }
    ExitCode::SUCCESS
}
