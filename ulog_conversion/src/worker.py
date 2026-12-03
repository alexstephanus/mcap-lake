import asyncio
import json
import os
from urllib.parse import unquote_plus

import nats
from nats.js.api import ConsumerConfig

from convert import convert_filename_to_mcap, convert_object
from storage import ObjectStore

# Connection config comes from the environment, like the AWS_* vars boto3 reads.
_NATS_URL = os.environ.get("NATS_URL", "nats://nats:4222")

_STREAM = "MINIO_EVENTS"
# We only want ulog puts; the stream also carries mcap events on minio.mcap.created.
_SUBJECT = "minio.ulog.created"
_DURABLE = "converter"

# A single large .ulg conversion can take a while, and JetStream must not redeliver
# the message mid-conversion (that would start a duplicate conversion of the same
# file before the destination exists to short-circuit it). We give a generous ack
# deadline rather than heartbeating with msg.in_progress().  Can revisit.
_ACK_WAIT_SECONDS = 600


def _backfill(store: ObjectStore, source_bucket: str, dest_bucket: str) -> None:
    """Convert anything already sitting in the source bucket that hasn't been
    converted yet. Closes the gap for files that landed while the worker was down;
    files already converted are skipped by convert_object's dest-exists check.
    Mirrors main.batch_convert intentionally, kept here so the worker is self-contained."""
    keys = list(store.list_ulg_keys(source_bucket))
    print(f"[backfill] {len(keys)} .ulg object(s) in {source_bucket}")
    for i, source_key in enumerate(keys):
        dest_key = convert_filename_to_mcap(source_key)
        result = convert_object(store, source_bucket, dest_bucket, source_key, dest_key, False)
        route = f"s3://{source_bucket}/{source_key} -> s3://{dest_bucket}/{dest_key}"
        result.log_conversion(i + 1, len(keys), route)


async def _handle_event(msg, store: ObjectStore, source_bucket: str, dest_bucket: str) -> None:
    event = json.loads(msg.data)
    for record in event.get("Records", []):
        # MinIO URL-encodes the object key in the event (e.g. '/' -> '%2F').
        print(record["s3"]["object"]["key"])
        source_key = unquote_plus(record["s3"]["object"]["key"])
        if not source_key.endswith(".ulg"):
            continue
        dest_key = convert_filename_to_mcap(source_key)
        # convert_object is still synchronous, so we run it off the
        # event loop to keep ack/heartbeat-ing during long conversions.
        result = await asyncio.to_thread(
            convert_object, store, source_bucket, dest_bucket, source_key, dest_key, False
        )
        route = f"s3://{source_bucket}/{source_key} -> s3://{dest_bucket}/{dest_key}"
        result.log_conversion(1, 1, route)
    await msg.ack()


async def run(source_bucket: str, dest_bucket: str) -> None:
    store = ObjectStore()

    # Backfill first, then subscribe. There's no gap between the two: events that
    # arrive during backfill are durably held in the stream and consumed once we
    # subscribe post-backfill
    _backfill(store, source_bucket, dest_bucket)

    nc = await nats.connect(_NATS_URL)
    js = nc.jetstream()
    psub = await js.pull_subscribe(
        _SUBJECT,
        durable=_DURABLE,
        stream=_STREAM,
        config=ConsumerConfig(ack_wait=_ACK_WAIT_SECONDS),
    )
    print(f"[worker] subscribed to {_SUBJECT} (stream {_STREAM}), waiting for events")

    try:
        while True:
            try:
                msgs = await psub.fetch(batch=1, timeout=5)
            except nats.errors.TimeoutError:
                continue
            for msg in msgs:
                try:
                    await _handle_event(msg, store, source_bucket, dest_bucket)
                except Exception as e:
                    print(f"[worker] conversion failed, will retry: {e}")
                    await msg.nak()
    finally:
        await nc.close()
