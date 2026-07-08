"""
clickstream_producer.py

Simulates the web/app SDK emitting clickstream events to Kafka topic
`clickstream.raw`. In production this is a client-side SDK; here it's a
generator used to demo/test the streaming consumer locally.

Requires a running Kafka broker (see docker-compose in a real deployment).
If `kafka-python` / broker isn't available, falls back to printing JSON
lines to stdout so the pipeline can still be demoed without infra.

Run:
    python streaming/clickstream_producer.py --rate 50 --duration 60
"""

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

EVENT_TYPES = ["page_view", "search", "add_to_cart", "wishlist_add", "checkout_step", "product_view"]
SEARCH_TERMS = ["lipstick", "sneakers", "kurta", "sunscreen", "serum", None]
TOPIC = "clickstream.raw"


def make_event():
    event_type = random.choice(EVENT_TYPES)
    return {
        "event_id": str(uuid.uuid4()),
        "customer_id": f"CUST{random.randint(0, 4999):07d}" if random.random() > 0.2 else None,
        "sku": f"SKU{random.randint(0, 799):07d}" if event_type in ("product_view", "add_to_cart", "wishlist_add") else None,
        "session_id": str(uuid.uuid4())[:8],
        "event_type": event_type,
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "search_term": random.choice(SEARCH_TERMS) if event_type == "search" else None,
    }


def get_producer():
    try:
        from kafka import KafkaProducer
        return KafkaProducer(
            bootstrap_servers="localhost:9092",
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
    except Exception as e:
        print(f"[info] Kafka broker not available ({e}); falling back to stdout emit")
        return None


def main(rate_per_sec: int, duration_sec: int):
    producer = get_producer()
    end_time = time.time() + duration_sec
    sent = 0
    while time.time() < end_time:
        batch_start = time.time()
        for _ in range(rate_per_sec):
            event = make_event()
            if producer:
                producer.send(TOPIC, value=event)
            else:
                print(json.dumps(event))
            sent += 1
        elapsed = time.time() - batch_start
        time.sleep(max(0, 1 - elapsed))
    if producer:
        producer.flush()
    print(f"[done] emitted {sent} events over {duration_sec}s")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=int, default=50, help="events per second")
    parser.add_argument("--duration", type=int, default=30, help="seconds to run")
    args = parser.parse_args()
    main(args.rate, args.duration)
