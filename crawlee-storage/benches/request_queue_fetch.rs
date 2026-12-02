//! Per-call cost of the request queue hot path at different queue sizes.
//!
//! Run with `cargo bench -p crawlee-storage --bench request_queue_fetch`.
//! `QUEUE_SIZES` (comma-separated pending counts, default `1000,100000`) and
//! `ITERATIONS` (default `200`) tune the run.
//!
//! Each call should cost the same regardless of how many requests are pending.

use std::time::{Duration, Instant};

use crawlee_storage::request_queue::FileSystemRequestQueueClient;
use serde_json::{json, Value};
use tempfile::TempDir;

const SEED_BATCH: usize = 1000;

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn request(i: usize) -> Value {
    json!({
        "uniqueKey": format!("https://example.com/{i}"),
        "url": format!("https://example.com/{i}"),
        "method": "GET",
    })
}

fn micros(total: Duration, iterations: usize) -> f64 {
    total.as_secs_f64() * 1e6 / iterations as f64
}

async fn bench_size(pending: usize, iterations: usize) {
    let dir = TempDir::new().unwrap();
    let client = FileSystemRequestQueueClient::open(None, None, None, dir.path())
        .await
        .unwrap();

    let seed_start = Instant::now();
    // `iterations` extra requests so the queue still holds `pending` at the end.
    let total = pending + iterations;
    for start in (0..total).step_by(SEED_BATCH) {
        let batch = (start..(start + SEED_BATCH).min(total))
            .map(request)
            .collect();
        client.add_batch_of_requests(batch, false).await.unwrap();
    }
    let seed = seed_start.elapsed();

    let (mut fetch, mut handled, mut is_empty, mut is_finished) = (
        Duration::ZERO,
        Duration::ZERO,
        Duration::ZERO,
        Duration::ZERO,
    );

    for _ in 0..iterations {
        let t = Instant::now();
        let fetched = client.fetch_next_request().await.unwrap().unwrap();
        fetch += t.elapsed();

        let t = Instant::now();
        client.mark_request_as_handled(fetched).await.unwrap();
        handled += t.elapsed();

        let t = Instant::now();
        assert!(!client.is_empty().await);
        is_empty += t.elapsed();

        let t = Instant::now();
        assert!(!client.is_finished().await);
        is_finished += t.elapsed();
    }

    println!(
        "{pending:>8} pending | fetch {:>9.1} µs | mark_handled {:>7.1} µs | is_empty {:>9.1} µs | is_finished {:>9.1} µs | seed {:.1} s",
        micros(fetch, iterations),
        micros(handled, iterations),
        micros(is_empty, iterations),
        micros(is_finished, iterations),
        seed.as_secs_f64(),
    );
}

#[tokio::main]
async fn main() {
    let sizes = env_or("QUEUE_SIZES", "1000,100000".to_string());
    let iterations = env_or("ITERATIONS", 200);

    for size in sizes.split(',').filter_map(|s| s.trim().parse().ok()) {
        bench_size(size, iterations).await;
    }
}
