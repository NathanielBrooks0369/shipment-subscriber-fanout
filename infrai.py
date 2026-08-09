"""Small Infrai REST client for the queue calls used by this example."""

import os
import time
from types import SimpleNamespace
from typing import Any, Callable, Optional

import requests


BASE_URL = "https://api.infrai.cc"


class InfraiError(RuntimeError):
    """Raised when Infrai returns an unsuccessful response envelope."""


def _retry_delay(response: requests.Response, attempt: int) -> float:
    retry_after = response.headers.get("Retry-After")
    if retry_after:
        try:
            return max(0.0, float(retry_after))
        except ValueError:
            pass
    return min(2**attempt, 30)


def call(
    path: str,
    payload: dict[str, Any],
    *,
    idempotency_key: Optional[str] = None,
    session: Any = requests,
    sleep: Callable[[float], None] = time.sleep,
    max_attempts: int = 5,
) -> Any:
    """POST a payload, retry rate limits, and unwrap the response envelope."""
    headers = {
        "Authorization": f"Bearer {os.environ['INFRAI_API_KEY']}",
        "Content-Type": "application/json",
    }
    if idempotency_key:
        headers["Idempotency-Key"] = idempotency_key

    for attempt in range(max_attempts):
        response = session.request(
            method="POST",
            url=f"{BASE_URL}{path}",
            json=payload,
            headers=headers,
            timeout=30,
        )
        if response.status_code == 429 and attempt + 1 < max_attempts:
            sleep(_retry_delay(response, attempt))
            continue

        response.raise_for_status()
        envelope = response.json()
        if not envelope.get("ok"):
            error = envelope.get("error") or "Unknown API error"
            raise InfraiError(str(error))
        return envelope.get("data")

    raise InfraiError("Rate limit retry budget exhausted")


# The namespace keeps call sites close to the API capability names.
queue = SimpleNamespace(
    create=lambda *, name, idempotency_key: call(
        "/v1/queue/create", {"name": name}, idempotency_key=idempotency_key
    ),
    publish=lambda *, queue, payload, idempotency_key: call(
        "/v1/queue/publish",
        {"queue": queue, "payload": payload},
        idempotency_key=idempotency_key,
    ),
    consume=lambda *, queue, max_messages, visibility_timeout: call(
        "/v1/queue/consume",
        {
            "queue": queue,
            "max_messages": max_messages,
            "visibility_timeout": visibility_timeout,
        },
    ),
    ack=lambda *, queue, message_id, idempotency_key: call(
        "/v1/queue/ack",
        {"queue": queue, "message_id": message_id},
        idempotency_key=idempotency_key,
    ),
)
