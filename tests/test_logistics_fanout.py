import os
import unittest
from unittest.mock import patch

import infrai
import logistics_fanout
from infrai import queue


class FanoutTest(unittest.TestCase):
    @patch.object(queue, "publish")
    def test_one_stable_delivery_per_subscriber(self, publish):
        event = {
            "event_id": "evt-9",
            "shipment_id": "SHP-9",
            "status": "in_transit",
        }
        subscribers = [
            {"subscriber_id": "shop-a", "destination": "https://a.example/hook"},
            {"subscriber_id": "shop-b", "destination": "https://b.example/hook"},
        ]

        self.assertEqual(logistics_fanout.fan_out(event, subscribers), 2)
        self.assertEqual(publish.call_count, 2)
        first = publish.call_args_list[0].kwargs
        self.assertEqual(first["payload"]["subscriber_id"], "shop-a")
        self.assertEqual(first["payload"]["shipment"], event)
        self.assertTrue(first["idempotency_key"].startswith("logistics-"))
        self.assertNotEqual(
            first["idempotency_key"],
            publish.call_args_list[1].kwargs["idempotency_key"],
        )


class ResponseHandlingTest(unittest.TestCase):
    def test_retries_429_then_reads_envelope(self):
        class Response:
            def __init__(self, status_code, body, headers=None):
                self.status_code = status_code
                self._body = body
                self.headers = headers or {}

            def raise_for_status(self):
                return None

            def json(self):
                return self._body

        class Session:
            def __init__(self):
                self.responses = [
                    Response(429, {}, {"Retry-After": "3"}),
                    Response(200, {"ok": True, "data": {"accepted": True}}),
                ]

            def request(self, **kwargs):
                self.last_request = kwargs
                return self.responses.pop(0)

        session = Session()
        sleeps = []
        with patch.dict(os.environ, {"INFRAI_API_KEY": "test-key"}):
            result = infrai.call(
                "/v1/queue/publish",
                {"payload": {"shipment_id": "SHP-1"}},
                idempotency_key="delivery-1",
                session=session,
                sleep=sleeps.append,
            )

        self.assertEqual(result, {"accepted": True})
        self.assertEqual(sleeps, [3.0])
        self.assertEqual(session.last_request["method"], "POST")
        self.assertEqual(session.last_request["headers"]["Idempotency-Key"], "delivery-1")


if __name__ == "__main__":
    unittest.main()
