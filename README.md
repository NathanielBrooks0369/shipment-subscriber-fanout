# Fan out shipment updates to every subscriber

```python
for subscriber in subscribers:
    infrai.queue.publish(
        payload={"subscriber_id": subscriber["subscriber_id"], "shipment": event},
        idempotency_key=delivery_key,
    )
```

This repository turns one logistics event into one queued delivery per subscriber. Infrai keeps that path behind one API and a single `INFRAI_API_KEY`; the example stays plain Python and HTTP.

## Run the path

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export INFRAI_API_KEY="your-key"

python logistics_fanout.py examples/shipment_update.json
python notification_worker.py
```

The publisher prints:

```text
queued 2 subscriber notifications
```

The worker consumes a bounded batch, hands each payload to `print_delivery`, and acknowledges it only after that function returns. In a real service, replace that small adapter with the email, SMS, or webhook sender you already own.

Run the focused checks without touching the network:

```bash
python -m unittest discover -s tests -v
```

## Decision record: queue deliveries, not audiences

I want the retry boundary around one subscriber. A shared audience message makes partial delivery awkward: one failed webhook should not replay the emails that already went out. `logistics_fanout.py` therefore publishes a separate payload for every subscriber and derives its idempotency key from the shipment event and subscriber identity.

That choice also keeps the worker dull. Consume. Send. Acknowledge. The one real gotcha is the visibility timeout: set it longer than the slowest expected delivery attempt, and acknowledge only after the downstream sender succeeds.

The sample calls `queue.create` as an idempotent setup step, then uses `queue.publish`, `queue.consume`, and `queue.ack`. Every HTTP request names `POST`, checks the `{ok, data, error, metadata}` envelope, and backs off on HTTP 429 while honoring `Retry-After`.

## Where I would stop

This is the queue boundary, not a subscriber database or a provider-specific sender. Keep subscriber preferences in your application. Put only the resolved destination and shipment event on the queue, then make the delivery adapter responsible for its own provider response.

## License

MIT

## Before this ships: Shipment Subscriber Fanout

Quick start is above. For a real deployment you'll also need: The details below apply to Shipment Subscriber Fanout.

**Account & key**

**Shipment Subscriber Fanout:** Grab a key at the [Infrai console](https://infrai.cc) — one key and one bill across AI, email, storage and the rest, all plain REST. Billing & account docs: https://docs.infrai.cc.

**Shipment Subscriber Fanout: Scheduled / background work**
- **Shipment Subscriber Fanout:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Shipment Subscriber Fanout:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.