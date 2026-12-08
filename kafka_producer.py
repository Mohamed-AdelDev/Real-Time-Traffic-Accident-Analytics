import argparse
import json
from itertools import islice
from pathlib import Path

from kafka import KafkaProducer

from traffic_accident_generator.event_builder_example import iter_events


def events_after(events, accident_id):
    found = False

    for event in events:
        current_id = event["accident"]["accident_id"]

        if not found:
            if current_id == accident_id:
                found = True
            continue

        yield event

    if not found:
        raise ValueError(
            f"Accident ID not found in sample: {accident_id}"
        )


def load_checkpoint(path):
    if not path.exists():
        return None

    data = json.loads(path.read_text(encoding="utf-8"))
    accident_id = data.get("last_accident_id")

    if not accident_id:
        raise ValueError(
            f"Invalid checkpoint file: {path}"
        )

    return accident_id


def save_checkpoint(path, accident_id):
    path.parent.mkdir(parents=True, exist_ok=True)

    data = {
        "last_accident_id": accident_id
    }

    temp_path = path.with_suffix(path.suffix + ".tmp")
    temp_path.write_text(
        json.dumps(data, indent=4),
        encoding="utf-8"
    )
    temp_path.replace(path)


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

    parser.add_argument(
        "--bootstrap-servers",
        type=str,
        default="localhost:9092",
        help="Comma-separated Kafka broker addresses."
    )

    parser.add_argument(
        "--start-after",
        type=str,
        default=None,
        help="Manually resume after an existing accident ID."
    )

    parser.add_argument(
        "--checkpoint-file",
        type=str,
        default="data/producer_checkpoint.json"
    )

    args = parser.parse_args()

    if args.count is not None and args.count < 1:
        parser.error("--count must be at least 1")

    if args.delay < 0:
        parser.error("--delay cannot be negative")

    bootstrap_servers = [
        server.strip()
        for server in args.bootstrap_servers.split(",")
        if server.strip()
    ]

    if not bootstrap_servers:
        parser.error("--bootstrap-servers cannot be empty")

    checkpoint_path = Path(args.checkpoint_file)

    # Explicit start-after takes priority over the saved checkpoint.
    resume_after = (
        args.start_after
        if args.start_after is not None
        else load_checkpoint(checkpoint_path)
    )

    events = iter_events(
        folder=args.folder,
        delay_seconds=args.delay
    )

    if resume_after is not None:
        print(f"Resuming after accident: {resume_after}")
        events = events_after(events, resume_after)
    else:
        print("No checkpoint found. Starting from the first sample record.")

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda event: json.dumps(
            event,
            ensure_ascii=False,
            default=str
        ).encode("utf-8"),
        acks="all",
        retries=5
    )

    print("Connected to Kafka successfully!")
    print(f"Bootstrap servers: {bootstrap_servers}")
    print("Topic: raw-accidents")
    print(f"Source folder: {args.folder}")
    print(f"Maximum accidents: {args.count or 'ALL'}")
    print(f"Delay: {args.delay} seconds")
    print(f"Checkpoint file: {checkpoint_path}")

    sent = 0

    try:
        if args.count is not None:
            events = islice(events, args.count)

        for event in events:
            producer.send(
                "raw-accidents",
                value=event
            ).get(timeout=30)

            accident_id = event["accident"]["accident_id"]

            # Save progress only after Kafka acknowledges the message.
            save_checkpoint(checkpoint_path, accident_id)

            sent += 1
            print(f"[{sent}] Sent accident: {accident_id}")

    except KeyboardInterrupt:
        print("\nProducer stopped by user.")

    finally:
        producer.flush()
        producer.close()
        print(f"Total accidents sent: {sent}")


if __name__ == "__main__":
    main()
