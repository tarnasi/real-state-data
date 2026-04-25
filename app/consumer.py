"""
consumer.py
-----------
Reads messages from Kafka topic 'listings' and writes them to MinIO
as Parquet files in the raw zone (Bronze layer).

Storage layout in MinIO bucket 'uae-realestate-raw':
    listings/year=YYYY/month=MM/day=DD/batch_<timestamp>.parquet

Usage:
    python consumer.py

Environment variables (or edit CONFIG below):
    KAFKA_BROKER    default: localhost:29092
    KAFKA_TOPIC     default: listings
    KAFKA_GROUP     default: consumer-raw-group
    MINIO_ENDPOINT  default: localhost:9000
    MINIO_ACCESS    default: minioadmin
    MINIO_SECRET    default: minioadmin123
    BATCH_SIZE      default: 1000  (rows per Parquet file)
    BATCH_TIMEOUT   default: 30    (seconds, flush even if batch not full)
"""

import json
import os
import io
import time
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaError, KafkaException
from minio import Minio
from minio.error import S3Error


# ─── Config ──────────────────────────────────────────────────────────────────

CONFIG = {
    "kafka_broker":   os.getenv("KAFKA_BROKER",   "localhost:29092"),
    "kafka_topic":    os.getenv("KAFKA_TOPIC",    "listings"),
    "kafka_group":    os.getenv("KAFKA_GROUP",    "consumer-raw-group"),
    "minio_endpoint": os.getenv("MINIO_ENDPOINT", "localhost:9000"),
    "minio_access":   os.getenv("MINIO_ACCESS",   "minioadmin"),
    "minio_secret":   os.getenv("MINIO_SECRET",   "minioadmin123"),
    "minio_bucket":   "uae-realestate-raw",
    "batch_size":     int(os.getenv("BATCH_SIZE",    "1000")),
    "batch_timeout":  int(os.getenv("BATCH_TIMEOUT", "30")),
}


# ─── MinIO client ─────────────────────────────────────────────────────────────

def get_minio_client() -> Minio:
    client = Minio(
        CONFIG["minio_endpoint"],
        access_key=CONFIG["minio_access"],
        secret_key=CONFIG["minio_secret"],
        secure=False,
    )
    # Ensure bucket exists
    bucket = CONFIG["minio_bucket"]
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
        print(f"[INFO] Created bucket: {bucket}")
    return client


# ─── Write a batch of rows to MinIO as Parquet ───────────────────────────────

def write_parquet_to_minio(client: Minio, rows: list[dict]) -> str:
    """
    Converts a list of dicts to a Parquet file and uploads to MinIO.
    Returns the MinIO object path.
    """
    now = datetime.now(timezone.utc)
    object_path = (
        f"listings/"
        f"year={now.year}/"
        f"month={now.month:02d}/"
        f"day={now.day:02d}/"
        f"batch_{int(now.timestamp())}.parquet"
    )

    # Convert rows → Arrow table → Parquet bytes
    # All values are strings at this stage — PySpark will cast types in Phase 3
    table = pa.Table.from_pylist(rows)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    buffer.seek(0)
    size = buffer.getbuffer().nbytes

    client.put_object(
        bucket_name=CONFIG["minio_bucket"],
        object_name=object_path,
        data=buffer,
        length=size,
        content_type="application/octet-stream",
    )

    print(f"[MINIO] Wrote {len(rows):,} rows → {object_path} ({size/1024:.1f} KB)")
    return object_path


# ─── Main consumer loop ───────────────────────────────────────────────────────

def main():
    print("[INFO] Starting consumer...")
    print(f"[INFO] Kafka broker: {CONFIG['kafka_broker']}")
    print(f"[INFO] Topic:        {CONFIG['kafka_topic']}")
    print(f"[INFO] Group:        {CONFIG['kafka_group']}")
    print(f"[INFO] Batch size:   {CONFIG['batch_size']} rows")
    print(f"[INFO] Batch timeout:{CONFIG['batch_timeout']}s")
    print("-" * 60)

    minio_client = get_minio_client()
    print("[INFO] MinIO connected.")

    consumer = Consumer({
        "bootstrap.servers":  CONFIG["kafka_broker"],
        "group.id":           CONFIG["kafka_group"],
        "auto.offset.reset":  "earliest",        # read from beginning if new group
        "enable.auto.commit": False,              # we commit manually after writing
        "fetch.min.bytes":    1024,
        "fetch.wait.max.ms":  500,
    })
    consumer.subscribe([CONFIG["kafka_topic"]])
    print(f"[INFO] Subscribed to topic: {CONFIG['kafka_topic']}")

    batch: list[dict] = []
    batch_start = time.time()
    total_written = 0
    files_written = 0

    try:
        while True:
            # Poll with 1s timeout
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                # No new message — check if timeout flush is needed
                elapsed = time.time() - batch_start
                if batch and elapsed >= CONFIG["batch_timeout"]:
                    print(f"[INFO] Timeout flush ({elapsed:.0f}s elapsed, {len(batch)} rows)")
                    write_parquet_to_minio(minio_client, batch)
                    consumer.commit()
                    total_written += len(batch)
                    files_written += 1
                    batch = []
                    batch_start = time.time()
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # End of partition — normal, keep polling
                    print(f"[INFO] Reached end of partition {msg.partition()}")
                else:
                    raise KafkaException(msg.error())
                continue

            # Decode message
            try:
                row = json.loads(msg.value().decode("utf-8"))
                batch.append(row)
            except json.JSONDecodeError as e:
                print(f"[WARN] Could not decode message: {e}")
                continue

            # Flush when batch is full
            if len(batch) >= CONFIG["batch_size"]:
                write_parquet_to_minio(minio_client, batch)
                consumer.commit()          # commit offset only after successful write
                total_written += len(batch)
                files_written += 1
                batch = []
                batch_start = time.time()
                print(f"[STATS] Total written: {total_written:,} rows across {files_written} files")

    except KeyboardInterrupt:
        print("\n[INFO] Shutting down consumer...")
        if batch:
            print(f"[INFO] Flushing final batch of {len(batch)} rows...")
            write_parquet_to_minio(minio_client, batch)
            consumer.commit()
            total_written += len(batch)
            files_written += 1

    finally:
        consumer.close()
        print(f"\n[DONE] Total rows written: {total_written:,} across {files_written} files")


if __name__ == "__main__":
    main()