"""Consume queued logistics notifications and acknowledge completed work."""

from typing import Any, Callable

import infrai
from logistics_fanout import QUEUE_NAME


def deliver_batch(
    send: Callable[[dict[str, Any]], None],
    *,
    max_messages: int = 10,
    visibility_timeout: int = 60,
) -> int:
    """Send one batch; leave unsuccessful deliveries unacknowledged for retry."""
    data = infrai.queue.consume(
        queue=QUEUE_NAME,
        max_messages=max_messages,
        visibility_timeout=visibility_timeout,
    )
    messages = (data or {}).get("messages", [])

    delivered = 0
    for message in messages:
        send(message["payload"])
        message_id = message["message_id"]
        infrai.queue.ack(
            queue=QUEUE_NAME,
            message_id=message_id,
            idempotency_key=f"ack-{message_id}",
        )
        delivered += 1
    return delivered


def print_delivery(payload: dict[str, Any]) -> None:
    """Example delivery adapter; replace its body with your email or webhook call."""
    shipment = payload["shipment"]
    print(
        f"notify {payload['destination']}: "
        f"shipment {shipment['shipment_id']} is {shipment['status']}"
    )


if __name__ == "__main__":
    count = deliver_batch(print_delivery)
    print(f"delivered {count} notifications")
