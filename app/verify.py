"""
verify.py
---------
Sanity check script for Phase 1.
Run this after producer + consumer to confirm everything worked.

    python verify.py
"""

from confluent_kafka.admin import AdminClient, ConfigResource
from confluent_kafka import Consumer, TopicPartition
from minio import Minio
import json


BROKER   = "localhost:29092"
TOPIC    = "listings"
MINIO_EP = "localhost:9000"
BUCKET   = "uae-realestate-raw"


def check_kafka():
    print("\n=== Kafka ===")
    admin = AdminClient({"bootstrap.servers": BROKER})

    topics = admin.list_topics(timeout=10).topics
    if TOPIC in topics:
        meta = topics[TOPIC]
        partitions = len(meta.partitions)
        print(f"  Topic '{TOPIC}' exists with {partitions} partition(s)")
    else:
        print(f"  [WARN] Topic '{TOPIC}' not found yet")
        return

    # Check message count via a temporary consumer
    consumer = Consumer({
        "bootstrap.servers": BROKER,
        "group.id": "verify-group",
        "auto.offset.reset": "earliest",
    })
    consumer.assign([TopicPartition(TOPIC, p) for p in meta.partitions])

    total = 0
    for p in meta.partitions:
        lo, hi = consumer.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=5)
        total += hi - lo
        print(f"  Partition {p}: {hi - lo:,} messages (offsets {lo} → {hi})")

    print(f"  Total messages in topic: {total:,}")

    # Peek at first message
    if total > 0:
        consumer2 = Consumer({
            "bootstrap.servers": BROKER,
            "group.id": "verify-peek-group",
            "auto.offset.reset": "earliest",
        })
        consumer2.subscribe([TOPIC])
        msg = consumer2.poll(timeout=5.0)
        if msg and not msg.error():
            sample = json.loads(msg.value().decode())
            print(f"\n  Sample message keys: {list(sample.keys())[:8]}")
            # Show a few values
            for k in list(sample.keys())[:5]:
                print(f"    {k}: {sample[k]}")
        consumer2.close()

    consumer.close()


def check_minio():
    print("\n=== MinIO ===")
    client = Minio(MINIO_EP, access_key="minioadmin", secret_key="minioadmin123", secure=False)

    buckets = [b.name for b in client.list_buckets()]
    print(f"  Buckets: {buckets}")

    if BUCKET not in buckets:
        print(f"  [WARN] Bucket '{BUCKET}' not found yet")
        return

    objects = list(client.list_objects(BUCKET, recursive=True))
    if not objects:
        print(f"  [WARN] No files in bucket '{BUCKET}' yet")
        return

    total_size = sum(o.size for o in objects)
    print(f"  Files in '{BUCKET}': {len(objects)}")
    print(f"  Total size: {total_size / 1024:.1f} KB")
    print("\n  Files:")
    for obj in objects[:10]:
        print(f"    {obj.object_name}  ({obj.size / 1024:.1f} KB)")
    if len(objects) > 10:
        print(f"    ... and {len(objects) - 10} more")


if __name__ == "__main__":
    print("Phase 1 verification")
    print("=" * 40)
    check_kafka()
    check_minio()
    print("\n=== Done ===")