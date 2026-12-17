import argparse
import json

from kafka import KafkaProducer

parser = argparse.ArgumentParser()
parser.add_argument("--start", type=int, required=True)
parser.add_argument("--count", type=int, required=True)
args = parser.parse_args()

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    acks="all",
    enable_idempotence=True,
    value_serializer=lambda v: json.dumps(v).encode()
)

for i in range(args.start, args.start + args.count):

    event = {
        "event_id": f"REC-{i:04d}",
        "revenue": i * 100
    }

    metadata = producer.send(
        "recovery_test",
        key=event["event_id"].encode(),
        value=event
    ).get(timeout=30)

    print(
        f"Produced {event['event_id']} "
        f"Partition={metadata.partition} "
        f"Offset={metadata.offset}"
    )

producer.flush()
producer.close()

print(f"TOTAL PRODUCED: {args.count}")
