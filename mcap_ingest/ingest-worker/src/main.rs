//! Worker ingest: backfill the `mcap` bucket once on startup, then ingest new
//! mcaps as MinIO object-created notifications arrive over NATS JetStream. The
//! per-file ingest + logging is shared with ingest-batch via ingest_core::ingest.
//!
//! KNOWN GAP (see README): ingestion is not yet idempotent. Iceberg appends are
//! not deduplicated, so the startup backfill re-ingests every mcap on each restart
//! (duplicate rows), and the rare crash between commit and ack causes a redelivery
//! that also duplicates. The durable consumer's persisted ack floor prevents normal
//! re-delivery across restarts. A dedup check is deferred to a follow-up PR.

use std::env;
use std::time::Duration;

use async_nats::jetstream::consumer::{AckPolicy, pull};
use futures_util::StreamExt;
use ingest_core::ingest::ingest_object;
use ingest_core::storage::{StorageConfig, list_all};
use object_store::{ObjectStore, path::Path};
use percent_encoding::percent_decode_str;
use serde::Deserialize;

const STREAM: &str = "MINIO_EVENTS";
// The stream also carries ulog events on minio.ulog.created; we filter to mcap puts.
const SUBJECT: &str = "minio.mcap.created";
const DURABLE: &str = "ingestor";
// Generous ack deadline so a large mcap isn't redelivered mid-commit.
// Would make sense as an env variable later
const ACK_WAIT: Duration = Duration::from_secs(600);

/// The slice of the MinIO/S3 event notification we care about: the object key.
/// This and the nested definitions below might already by defined somewhere that I just haven't found
#[derive(Deserialize)]
struct S3Event {
    #[serde(rename = "Records")]
    records: Vec<S3Record>,
}

#[derive(Deserialize)]
struct S3Record {
    s3: S3Entity,
}

#[derive(Deserialize)]
struct S3Entity {
    object: S3Object,
}

#[derive(Deserialize)]
struct S3Object {
    key: String,
}

#[tokio::main]
async fn main() {
    let catalog_uri =
        env::var("ICEBERG_CATALOG_URI").unwrap_or_else(|_| "http://localhost:8181".to_string());
    let warehouse = env::var("ICEBERG_WAREHOUSE").unwrap_or_else(|_| "s3://warehouse".to_string());
    let namespace = env::var("ICEBERG_NAMESPACE").unwrap_or_else(|_| "mcap".to_string());
    let nats_url = env::var("NATS_URL").unwrap_or_else(|_| "nats://nats:4222".to_string());

    let storage = StorageConfig::from_env();
    let mcap_store = storage.build_store("mcap");
    let catalog = storage.build_catalog(&catalog_uri, &warehouse).await;

    // Backfill: ingest everything already in the bucket. NOT idempotent yet
    // (see the module-level KNOWN GAP note) -- restarts re-ingest these.
    let objects = list_all(mcap_store.as_ref(), None).await;
    let mcaps: Vec<_> = objects
        .into_iter()
        .filter(|o| o.location.filename().is_some_and(|f| f.ends_with(".mcap")))
        .collect();
    println!("[backfill] {} mcap object(s)", mcaps.len());
    for obj in &mcaps {
        println!("ingesting {}", obj.location);
        ingest_object(&catalog, mcap_store.as_ref(), &namespace, obj)
            .await
            .log();
    }

    // Subscribe for new arrivals via a durable pull consumer on the shared stream.
    let client = async_nats::connect(&nats_url)
        .await
        .expect("failed to connect to NATS");
    let jetstream = async_nats::jetstream::new(client);
    let consumer = jetstream
        .get_stream(STREAM)
        .await
        .expect("failed to get stream")
        .get_or_create_consumer(
            DURABLE,
            pull::Config {
                durable_name: Some(DURABLE.to_string()),
                filter_subject: SUBJECT.to_string(),
                ack_policy: AckPolicy::Explicit,
                ack_wait: ACK_WAIT,
                ..Default::default()
            },
        )
        .await
        .expect("failed to create consumer");
    println!("[worker] subscribed to {SUBJECT} (stream {STREAM}), waiting for events");

    let mut messages = consumer
        .messages()
        .await
        .expect("failed to open message stream");
    while let Some(message) = messages.next().await {
        let message = message.expect("failed to read message");
        let event: S3Event =
            serde_json::from_slice(&message.payload).expect("failed to parse event JSON");
        for record in &event.records {
            // MinIO URL-encodes the object key in the event (e.g. '/' -> '%2F').
            let key = percent_decode_str(&record.s3.object.key)
                .decode_utf8_lossy()
                .into_owned();
            if !key.ends_with(".mcap") {
                continue;
            }
            // The event carries only the key; head the object for its ObjectMeta (size).
            let object = mcap_store
                .head(&Path::from(key))
                .await
                .expect("failed to head mcap object");
            println!("ingesting {}", object.location);
            ingest_object(&catalog, mcap_store.as_ref(), &namespace, &object)
                .await
                .log();
        }
        message.ack().await.expect("failed to ack message");
    }
}
