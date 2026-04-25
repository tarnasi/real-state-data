"""
producer.py
-----------
Reads the UAE real estate CSV and streams each row as a JSON message
to the Kafka topic 'listings'.

Usage:
    python producer.py --file ../../data/raw/transactions.csv --delay 0.01

Arguments:
    --file      Path to the CSV file
    --delay     Seconds to wait between messages (simulate live stream)
    --batch     Rows per batch log message (default 500)
    --topic     Kafka topic name (default: listings)
    --broker    Kafka broker address (default: localhost:29092)
"""

import argparse
import csv
import json
import time
import sys
from datetime import datetime
from confluent_kafka import Producer, KafkaException


# ─── Config ──────────────────────────────────────────────────────────────────

DEFAULT_BROKER = "localhost:29092"
DEFAULT_TOPIC  = "listings"


# ─── Delivery callback ────────────────────────────────────────────────────────

def delivery_report(err, msg):
    """Called once per message by Kafka after ack or failure."""
    if err is not None:
        print(f"[ERROR] Delivery failed for key {msg.key()}: {err}")


# ─── Normalise a CSV row ──────────────────────────────────────────────────────

def normalise_row(row: dict, source_file: str) -> dict:
    """
    Light normalisation before sending to Kafka.
    We do NOT clean data here — that's PySpark's job in Phase 3.
    We only:
      - strip whitespace from all string values
      - add pipeline metadata fields
    """
    cleaned = {k.strip().lower().replace(" ", "_"): v.strip() for k, v in row.items()}
    cleaned["_ingested_at"] = datetime.utcnow().isoformat()
    cleaned["_source_file"] = source_file
    return cleaned


# ─── Main ────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="UAE Real Estate Kafka Producer")
    parser.add_argument("--file",   required=True, help="Path to CSV file")
    parser.add_argument("--delay",  type=float, default=0.0,
                        help="Delay in seconds between messages (0 = max speed)")
    parser.add_argument("--batch",  type=int,   default=500,
                        help="Log progress every N rows")
    parser.add_argument("--topic",  default=DEFAULT_TOPIC)
    parser.add_argument("--broker", default=DEFAULT_BROKER)
    parser.add_argument("--limit",  type=int, default=None,
                        help="Stop after N rows (useful for testing)")
    args = parser.parse_args()

    # ── Kafka producer config ──────────────────────────────────────────────
    conf = {
        "bootstrap.servers": args.broker,
        "acks": "all",                    # wait for all replicas to confirm
        "retries": 3,
        "linger.ms": 50,                  # small batching window for throughput
        "compression.type": "lz4",        # compress messages
    }

    producer = Producer(conf)
    print(f"[INFO] Connected to broker: {args.broker}")
    print(f"[INFO] Streaming to topic:  {args.topic}")
    print(f"[INFO] Source file:         {args.file}")
    print(f"[INFO] Delay per message:   {args.delay}s")
    print("-" * 60)

    sent  = 0
    errors = 0
    start = time.time()

    try:
        with open(args.file, newline="", encoding="utf-8-sig") as f:
            reader = csv.DictReader(f)

            for row in reader:
                if args.limit and sent >= args.limit:
                    break

                message = normalise_row(row, args.file)

                # Use a natural partition key so same property stays ordered
                # Fall back to row counter if no ID column present
                key = (
                    message.get("transaction_id")
                    or message.get("id")
                    or message.get("property_id")
                    or str(sent)
                )

                try:
                    producer.produce(
                        topic=args.topic,
                        key=str(key),
                        value=json.dumps(message),
                        callback=delivery_report,
                    )
                    sent += 1

                    # Poll to trigger delivery callbacks (non-blocking)
                    producer.poll(0)

                    if sent % args.batch == 0:
                        elapsed = time.time() - start
                        rate = sent / elapsed if elapsed > 0 else 0
                        print(f"[INFO] Sent {sent:,} rows | {rate:.0f} rows/sec")

                    if args.delay > 0:
                        time.sleep(args.delay)

                except BufferError:
                    # Local queue full — wait for Kafka to catch up
                    print(f"[WARN] Buffer full at row {sent}, flushing...")
                    producer.flush()

                except KafkaException as e:
                    print(f"[ERROR] Kafka error at row {sent}: {e}")
                    errors += 1

    except FileNotFoundError:
        print(f"[ERROR] File not found: {args.file}")
        sys.exit(1)

    except KeyboardInterrupt:
        print("\n[INFO] Interrupted by user")

    finally:
        print(f"\n[INFO] Flushing remaining messages...")
        producer.flush()
        elapsed = time.time() - start
        print(f"[DONE] Sent {sent:,} rows in {elapsed:.1f}s | Errors: {errors}")


if __name__ == "__main__":
    main()