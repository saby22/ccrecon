#!/usr/bin/env python3
"""
Replay messages from DLQ topics back to their original topics.

Usage:
    python scripts/replay_dlq.py [--dry-run] [--topic ccrecon.public.processing_inbox.dlq]

Run this AFTER fixing the bug that caused messages to be DLQ'd.
The script reads from {topic}.dlq, republishes to the original topic,
and commits DLQ offsets on success.
"""
import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))

import os
os.chdir(ROOT)

from confluent_kafka import Consumer, Producer, KafkaError

DLQ_TOPICS = [
    "ccrecon.public.processing_inbox.dlq",
    "ccrecon.public.transactions.dlq",
]


def run(dlq_topics: list[str], dry_run: bool, bootstrap_servers: str) -> None:
    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": "ccrecon-dlq-replayer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({"bootstrap.servers": bootstrap_servers})

    consumer.subscribe(dlq_topics)
    print(f"Replaying from: {dlq_topics}  dry_run={dry_run}")

    replayed = 0
    try:
        while True:
            msg = consumer.poll(timeout=3.0)
            if msg is None:
                print(f"No more messages. Replayed {replayed} total.")
                break
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"Poll error: {msg.error()}")
                continue

            # Extract original topic from headers
            headers = dict(msg.headers() or [])
            original_topic = headers.get("dlq-original-topic", b"").decode()
            error_msg = headers.get("dlq-error-message", b"").decode()

            print(
                f"  [{msg.topic()} offset={msg.offset()}] "
                f"→ {original_topic or '(unknown)'} | error was: {error_msg[:80]}"
            )

            if not original_topic:
                print("  [SKIP] no original-topic header")
                consumer.commit(message=msg, asynchronous=False)
                continue

            if not dry_run:
                producer.produce(original_topic, value=msg.value(), key=msg.key())
                producer.flush()
                consumer.commit(message=msg, asynchronous=False)
                replayed += 1
                print(f"  [OK] republished to {original_topic}")
            else:
                print(f"  [DRY RUN] would republish to {original_topic}")
                replayed += 1

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="Print what would be replayed without publishing")
    parser.add_argument("--topic", action="append", help="Specific DLQ topic (can repeat)")
    parser.add_argument("--bootstrap-servers", default="localhost:9094")
    args = parser.parse_args()

    topics = args.topic or DLQ_TOPICS
    run(topics, dry_run=args.dry_run, bootstrap_servers=args.bootstrap_servers)
