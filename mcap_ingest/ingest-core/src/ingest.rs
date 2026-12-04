//! Single-file ingest: read one MCAP object, commit its topic groups to Iceberg,
//! and report per-file measurements. Both the batch driver and the worker call
//! `ingest_object`; the only difference is how they discover the object to ingest
//! (listing the bucket vs. reacting to a notification).

use std::time::Instant;

use iceberg_catalog_rest::RestCatalog;
use object_store::{ObjectMeta, ObjectStore};

use crate::iceberg_commit::commit_mcap;
use crate::mcap_reader::{decode_mcap, load_mcap_bytes};
use crate::parquet::{log_date_from_path, mcap_id_from_path};
use crate::topics::group_by_base_topic;

pub const BYTES_PER_MB: f64 = (1024 * 1024) as f64;

pub fn mbps(mb: f64, seconds: f64) -> f64 {
    if seconds > 0.0 { mb / seconds } else { 0.0 }
}

/// Per-file measurements for one ingested MCAP: sizes, topic count, and the
/// read/transform/write timing split used for throughput reporting.
pub struct FileIngestStats {
    pub mcap_id: String,
    pub mcap_bytes: u64,
    pub parquet_bytes: u64,
    pub n_topics: usize,
    pub read_seconds: f64,
    pub transform_seconds: f64,
    pub write_seconds: f64,
}

impl FileIngestStats {
    pub fn total_seconds(&self) -> f64 {
        self.read_seconds + self.transform_seconds + self.write_seconds
    }

    /// Log this file's throughput line. transform MB/s is per-core (single-threaded
    /// per file), which is the capacity-planning number we care about.
    pub fn log(&self) {
        let mcap_mb = self.mcap_bytes as f64 / BYTES_PER_MB;
        let parquet_mb = self.parquet_bytes as f64 / BYTES_PER_MB;
        let ratio = self.parquet_bytes as f64 / self.mcap_bytes as f64;
        println!(
            "  ingested mcap_id={}: {mcap_mb:.1} MB mcap -> {parquet_mb:.1} MB parquet, {ratio:.2}x | \
             transform {:.1} MB/s | read {:.1}, write {:.1} MB/s | total {:.1}s ({} topics)",
            self.mcap_id,
            mbps(mcap_mb, self.transform_seconds),
            mbps(mcap_mb, self.read_seconds),
            mbps(parquet_mb, self.write_seconds),
            self.total_seconds(),
            self.n_topics,
        );
    }
}

/// Read one MCAP object from storage, decode + group it, and commit the groups to
/// Iceberg, returning per-file measurements. Timing splits: read = object download,
/// transform = proto decode + arrow encode, write = parquet write + Iceberg commit.
pub async fn ingest_object(
    catalog: &RestCatalog,
    store: &dyn ObjectStore,
    namespace: &str,
    object: &ObjectMeta,
) -> FileIngestStats {
    let mcap_id = mcap_id_from_path(&object.location);
    let log_date = log_date_from_path(&object.location);

    let read_start = Instant::now();
    let mcap_bytes = load_mcap_bytes(store, &object.location).await;
    let read_seconds = read_start.elapsed().as_secs_f64();

    let decode_start = Instant::now();
    let messages = decode_mcap(&mcap_bytes);
    let groups = group_by_base_topic(messages);
    let n_topics = groups.len();
    let decode_seconds = decode_start.elapsed().as_secs_f64();

    let commit = commit_mcap(catalog, namespace, &mcap_id, log_date, groups).await;

    FileIngestStats {
        mcap_id,
        mcap_bytes: object.size,
        parquet_bytes: commit.parquet_bytes,
        n_topics,
        read_seconds,
        transform_seconds: decode_seconds + commit.transform_seconds,
        write_seconds: commit.write_seconds,
    }
}
