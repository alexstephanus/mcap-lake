//! Batch ingest: read every MCAP in the `mcap` bucket and commit it to Iceberg.

use std::env;

use ingest_core::ingest::{BYTES_PER_MB, FileIngestStats, ingest_object, mbps};
use ingest_core::storage::{StorageConfig, list_all};

/// Aggregate across every file in the batch, for the closing summary line. The
/// per-file work and logging live in ingest-core (shared with the worker); this
/// roll-up is batch-only (the worker is long-running and has no "batch" to total).
#[derive(Default)]
struct IngestStats {
    n_mcaps: usize,
    mcap_bytes: u64,
    parquet_bytes: u64,
    read_seconds: f64,
    transform_seconds: f64,
    write_seconds: f64,
}

impl IngestStats {
    fn record(&mut self, file: &FileIngestStats) {
        self.n_mcaps += 1;
        self.mcap_bytes += file.mcap_bytes;
        self.parquet_bytes += file.parquet_bytes;
        self.read_seconds += file.read_seconds;
        self.transform_seconds += file.transform_seconds;
        self.write_seconds += file.write_seconds;
    }

    fn log_summary(&self) {
        if self.n_mcaps == 0 {
            println!("ingestion finished: no mcaps to ingest");
            return;
        }
        let mcap_mb = self.mcap_bytes as f64 / BYTES_PER_MB;
        let parquet_mb = self.parquet_bytes as f64 / BYTES_PER_MB;
        let ratio = self.parquet_bytes as f64 / self.mcap_bytes as f64;
        let total = self.read_seconds + self.transform_seconds + self.write_seconds;
        println!("ingestion finished: {} mcap(s) ingested", self.n_mcaps);
        println!(
            "transform: {:.1} MB/s per core ({mcap_mb:.1} MB mcap in {:.1}s)",
            mbps(mcap_mb, self.transform_seconds),
            self.transform_seconds,
        );
        println!(
            "  i/o: read {:.1} MB/s, write {:.1} MB/s | {ratio:.2}x size, wall total {total:.1}s",
            mbps(mcap_mb, self.read_seconds),
            mbps(parquet_mb, self.write_seconds),
        );
    }
}

#[tokio::main]
async fn main() {
    let catalog_uri =
        env::var("ICEBERG_CATALOG_URI").unwrap_or_else(|_| "http://localhost:8181".to_string());
    let warehouse = env::var("ICEBERG_WAREHOUSE").unwrap_or_else(|_| "s3://warehouse".to_string());
    let namespace = env::var("ICEBERG_NAMESPACE").unwrap_or_else(|_| "mcap".to_string());

    let storage = StorageConfig::from_env();
    let mcap_store = storage.build_store("mcap");
    let catalog = storage.build_catalog(&catalog_uri, &warehouse).await;

    let prefix = env::var("INGEST_PREFIX").unwrap_or_default();
    let objects = list_all(mcap_store.as_ref(), None).await;
    let mcaps: Vec<_> = objects
        .into_iter()
        .filter(|o| o.location.filename().is_some_and(|f| f.ends_with(".mcap")))
        .filter(|o| o.location.as_ref().starts_with(&prefix))
        .collect();
    println!("found {} mcap objects in bucket", mcaps.len());

    let mut stats = IngestStats::default();
    for obj in &mcaps {
        println!("ingesting {} ({} bytes)", obj.location, obj.size);
        let file_stats = ingest_object(&catalog, mcap_store.as_ref(), &namespace, obj).await;
        file_stats.log();
        stats.record(&file_stats);
    }

    stats.log_summary();
}
