import json
import random
from datetime import datetime, timedelta, timezone


class OverpassMock:
    # Share the budget across test cases: at most two retries in a test process.
    failure_calls = {random.randint(1, 2), random.randint(20, 50)}
    call_count = 0
    success_count = 0
    failure_count = 0
    status_count = 0
    retry_count = 0

    def __init__(self, exceptions, base_url):
        self.exceptions = exceptions
        self.base_url = base_url
        self.retry_pending = False

    def post(self, url, data):
        if url != self.base_url + "api/interpreter":
            raise AssertionError("Unexpected Overpass POST endpoint")
        type(self).call_count += 1
        if self.retry_pending:
            type(self).retry_count += 1
        if type(self).call_count in type(self).failure_calls:
            type(self).failure_count += 1
            self.retry_pending = True
            return _Response(429, "Too Many Requests")
        self.retry_pending = False
        type(self).success_count += 1
        return _Response(200, json.dumps({"elements": [
            {"type": "node", "id": 1001, "lat": 0, "lon": 0,
             "tags": {"highway": "bus_stop"}},
            {"type": "relation", "id": 2001,
             "tags": {"type": "route", "route": "bus", "ref": "test"},
             "members": [{"type": "node", "ref": 1001, "role": "stop"}]},
        ]}))

    def get(self, url):
        if url != self.base_url + "api/status":
            raise AssertionError("Unexpected Overpass GET endpoint")
        type(self).status_count += 1
        now = datetime.now(timezone.utc).replace(microsecond=0)
        current_time = now.strftime("%Y-%m-%dT%H:%M:%SZ")
        first_slot = (now + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        second_slot = (now + timedelta(seconds=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
        return _Response(
            200,
            f"Connected as: test\nCurrent time: {current_time}\n"
            "Rate limit: 2\nCurrently running queries:\n"
            "0 slots available now.\n"
            f"Slot available after: {first_slot} in 1 seconds.\n"
            f"Slot available after: {second_slot} in 2 seconds.\n",
        )

    @classmethod
    def report_calls_since(cls, start_count, start_success_count):
        print(f"Overpass mock calls: POST={cls.call_count}, successful={cls.success_count}, "
              f"rate-limited={cls.failure_count}, status GET={cls.status_count}, "
              f"retry POST={cls.retry_count}")
        if cls.call_count <= start_count:
            raise AssertionError("Section-query pipeline made no Overpass mock calls")
        if cls.success_count <= start_success_count:
            raise AssertionError("Section-query pipeline made no successful Overpass mock calls")
        if not (cls.success_count and cls.failure_count and cls.status_count and cls.retry_count):
            raise AssertionError("Expected successful, rate-limited, status and retry calls")


class _Response:
    def __init__(self, status_code, text):
        self.status_code = status_code
        self.text = text

    def json(self):
        return json.loads(self.text)
