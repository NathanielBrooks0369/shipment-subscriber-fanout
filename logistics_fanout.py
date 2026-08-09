"""Publish one logistics update for every subscriber."""

import hashlib
import json
import sys
from pathlib import Path
from typing import Any

import infrai

QUEUE_NAME = "logistics-notifications"


def _delivery_key(shipment_id: str, event_id: str, subscriber_id: str) -> str:
    raw = f"{shipment_id}:{event_id}:{subscriber_id}".encode()
    return "logistics-" + hashlib.sha256(raw).hexdigest()


def prepare_queue() -> None:
    """Create the queue with a stable setup key."""
    infrai.queue.create(
        name=QUEUE_NAME,
        idempotency_key="logistics-notifications-queue-v1",
    )


def fan_out(event: dict[str, Any], subscribers: list[dict[str, str]]) -> int:
    """Publish an independently retryable delivery for each subscriber."""
    shipment_id = str(event["shipment_id"])
    event_id = str(event["event_id"])

    for subscriber in subscribers:
        subscriber_id = subscriber["subscriber_id"]
        infrai.queue.publish(
            queue=QUEUE_NAME,
            payload={
                "subscriber_id": subscriber_id,
                "destination": subscriber["destination"],
                "shipment": event,
            },
            idempotency_key=_delivery_key(shipment_id, event_id, subscriber_id),
        )
    return len(subscribers)


def main(input_path: str) -> None:
    batch = json.loads(Path(input_path).read_text(encoding="utf-8"))
    prepare_queue()
    count = fan_out(batch["event"], batch["subscribers"])
    print(f"queued {count} subscriber notifications")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: python logistics_fanout.py examples/shipment_update.json")
    main(sys.argv[1])
