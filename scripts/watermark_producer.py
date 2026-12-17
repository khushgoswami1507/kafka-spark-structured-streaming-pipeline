import argparse
import json
from kafka import KafkaProducer

parser = argparse.ArgumentParser()
parser.add_argument("--phase", type=int,
                    choices=[1, 2, 3, 4],
                    required=True)
args = parser.parse_args()

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    acks="all",
    value_serializer=lambda v: json.dumps(v).encode()
)

events = {
    1: [
        ("E001", "10:00:00", 1000),
        ("E002", "10:01:00", 2000),
        ("E002", "10:01:00", 2000)
    ],
    2: [
        ("E003", "10:05:00", 3000)
    ],
    3: [
        ("E004", "10:01:30", 4000),
        ("E005", "10:04:30", 5000),
        ("E003", "10:05:00", 3000)
    ],
    4: [
        ("E006", "10:10:00", 6000)
    ]
}

print(f"========== PHASE {args.phase} ==========")

for event_id, event_time, revenue in events[args.phase]:

    event = {
        "event_id": event_id,
        "event_time": f"2026-12-17T{event_time}Z",
        "revenue": revenue
    }

    metadata = producer.send(
        "watermark_test",
        key=event_id.encode(),
        value=event
    ).get(timeout=30)

    print(
        f"Event={event_id} "
        f"Time={event_time} "
        f"Revenue={revenue} "
        f"Offset={metadata.offset}"
    )

producer.flush()
producer.close()

print("PHASE COMPLETED")
