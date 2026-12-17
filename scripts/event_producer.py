import argparse
import json
import random
import time
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

parser = argparse.ArgumentParser()
parser.add_argument("--count", type=int, default=100)
parser.add_argument("--interval", type=float, default=0.5)
args = parser.parse_args()

random.seed(42)

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    acks="all",
    retries=5,
    enable_idempotence=True,
    key_serializer=lambda k: k.encode("utf-8")
)

products = {
    "Electronics": ["Laptop", "Mobile", "Headphones"],
    "Fashion": ["Shirt", "Shoes", "Jacket"],
    "Books": ["Python", "SQL", "Big Data"],
    "Grocery": ["Rice", "Milk", "Oil"],
    "Sports": ["Football", "Cricket Bat", "Dumbbell"]
}

stats = Counter()
previous_event = None

def send(topic, key, payload):
    if isinstance(payload, dict):
        payload = json.dumps(payload)

    producer.send(
        topic,
        key=key,
        value=payload.encode("utf-8")
    ).get(timeout=30)

def timestamp(dt):
    return dt.isoformat(timespec="milliseconds")

try:
    for i in range(1, args.count + 1):

        now = datetime.now(timezone.utc)
        category = random.choice(list(products))

        event = {
            "event_id": str(uuid.uuid4()),
            "order_id": str(uuid.uuid4()),
            "customer_id": random.randint(1, 100),
            "product": random.choice(products[category]),
            "category": category,
            "quantity": random.randint(1, 5),
            "unit_price": random.randint(100, 50000),
            "event_time": timestamp(now),
            "city": random.choice([
                "Mumbai", "Delhi", "Ahmedabad",
                "Pune", "Bengaluru"
            ])
        }

        event_type = "NORMAL"

        if i % 25 == 0:
            send("orders_stream", str(i), "{invalid_json")
            stats["INVALID_JSON"] += 1
            print(f"[{i}] INVALID_JSON", flush=True)
            time.sleep(args.interval)
            continue

        elif i % 20 == 0 and previous_event:
            event = previous_event.copy()
            event_type = "DUPLICATE"

        elif i % 15 == 0:
            event["event_time"] = timestamp(
                now - timedelta(minutes=10)
            )
            event_type = "LATE_EVENT"

        elif i % 10 == 0:
            event["quantity"] = -2
            event_type = "INVALID_QUANTITY"

        send(
            "orders_stream",
            str(event["customer_id"]),
            event
        )

        stats[event_type] += 1

        if event_type in ("NORMAL", "LATE_EVENT"):

            payment = {
                "payment_id": str(uuid.uuid4()),
                "order_id": event["order_id"],
                "amount": (
                    event["quantity"] *
                    event["unit_price"]
                ),
                "payment_method": random.choice([
                    "UPI", "CARD", "NET_BANKING"
                ]),
                "payment_status": random.choices(
                    ["SUCCESS", "FAILED"],
                    weights=[90, 10]
                )[0],
                "payment_time": timestamp(now)
            }

            send(
                "payments_stream",
                payment["order_id"],
                payment
            )

            stats["PAYMENTS"] += 1

        if event_type == "NORMAL":
            previous_event = event.copy()

        print(
            f"[{i:04d}] {event_type:18} "
            f"Order={event['order_id'][:8]} "
            f"Category={event['category']:12} "
            f"Qty={event['quantity']:2} "
            f"Price={event['unit_price']}",
            flush=True
        )

        time.sleep(args.interval)

except KeyboardInterrupt:
    print("\nProducer interrupted")

finally:
    producer.flush()
    producer.close()

    print("\n========== PRODUCER SUMMARY ==========")

    for name, count in sorted(stats.items()):
        print(f"{name:20}: {count}")

    print("PRODUCER FINISHED")
