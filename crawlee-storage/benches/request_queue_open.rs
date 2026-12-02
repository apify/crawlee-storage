//! Times reopening a large file-system request queue (the `rebuild_index` path).
//!
//! Run with `cargo bench -p crawlee-storage --bench request_queue_open`.
//!
//! - `RQ_BENCH_REQUESTS`: queue size (default 200000).
//! - `RQ_BENCH_OPENS`: number of timed reopens (default 3).
//! - `RQ_BENCH_DIR`: storage dir to reuse across runs, so two builds can be
//!   compared on the same files without reseeding. Defaults to a temp dir.

use std::path::Path;
use std::time::Instant;

use crawlee_storage::request_queue::FileSystemRequestQueueClient;
use serde_json::{json, Value};

const QUEUE_NAME: &str = "bench";
const SEED_BATCH_SIZE: usize = 1000;

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn request(i: usize) -> Value {
    json!({
        "url": format!("https://example.com/category/{}/item/{i}?ref=bench", i % 97),
        "uniqueKey": format!("https://example.com/category/{}/item/{i}", i % 97),
        "method": "GET",
        "headers": {},
        "userData": { "label": "DETAIL", "depth": i % 5 },
        "retryCount": 0,
        "errorMessages": [],
        "noRetry": false,
    })
}

async fn open(storage_dir: &Path) -> FileSystemRequestQueueClient {
    FileSystemRequestQueueClient::open(None, Some(QUEUE_NAME.to_string()), None, storage_dir)
        .await
        .expect("open request queue")
}

#[tokio::main]
async fn main() {
    let total = env_usize("RQ_BENCH_REQUESTS", 200_000);
    let opens = env_usize("RQ_BENCH_OPENS", 3);

    let temp_dir;
    let storage_dir = match std::env::var_os("RQ_BENCH_DIR") {
        Some(dir) => std::path::PathBuf::from(dir),
        None => {
            temp_dir = tempfile::TempDir::new().expect("create temp dir");
            temp_dir.path().to_path_buf()
        }
    };

    let client = open(&storage_dir).await;
    let existing = client.get_metadata().await.total_request_count;
    if existing < total {
        let started = Instant::now();
        for start in (existing..total).step_by(SEED_BATCH_SIZE) {
            let batch = (start..total.min(start + SEED_BATCH_SIZE))
                .map(request)
                .collect();
            client
                .add_batch_of_requests(batch, false)
                .await
                .expect("seed requests");
        }
        println!(
            "seeded {} requests in {:.2?}",
            total - existing,
            started.elapsed()
        );
    }
    drop(client);

    for run in 1..=opens {
        let started = Instant::now();
        let client = open(&storage_dir).await;
        let elapsed = started.elapsed();
        let metadata = client.get_metadata().await;
        println!(
            "open #{run}: {elapsed:.2?} ({} requests)",
            metadata.total_request_count
        );
    }
}
