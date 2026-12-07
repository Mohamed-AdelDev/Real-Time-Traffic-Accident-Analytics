
import argparse
import json
from itertools import islice

from kafka import KafkaProducer

from traffic_accident_generator.event_builder_example import (
    iter_events
)


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--folder",
        type=str,
        default="data/sample_7000"
    )

    parser.add_argument(
        "--count",
        type=int,
        default=None,
        help="Maximum number of accidents to send. Default: all."
    )

    parser.add_argument(
        "--delay",
        type=float,
        default=3
    )

    args = parser.parse_args()

    if args.count is not None and args.count < 1:
        parser.error("--count must be at least 1")

    if args.delay < 0:
        parser.error("--delay cannot be negative")

    producer = KafkaProducer(
        bootstrap_servers=["localhost:9092"],
        value_serializer=lambda event: json.dumps(
            event,
            ensure_ascii=False,
            default=str
        ).encode("utf-8"),
        acks="all",
        retries=5
    )

    print("Connected to Kafka successfully!")
    print("Topic: raw-accidents")
    print(f"Source folder: {args.folder}")
    print(f"Maximum accidents: {args.count or 'ALL'}")
    print(f"Delay: {args.delay} seconds")

    sent = 0

    try:
        events = iter_events(
            folder=args.folder,
            delay_seconds=args.delay
        )

        if args.count is not None:
            events = islice(events, args.count)

        for event in events:
            producer.send(
                "raw-accidents",
                value=event
            ).get(timeout=30)

            sent += 1

            accident_id = event["accident"]["accident_id"]

            print(f"[{sent}] Sent accident: {accident_id}")

    except KeyboardInterrupt:
        print("\nProducer stopped by user.")

    finally:
        producer.flush()
        producer.close()
        print(f"Total accidents sent: {sent}")


if __name__ == "__main__":
    main()
