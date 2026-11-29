import json
import random
from datetime import datetime, timedelta, timezone


class OverpassMock:
    # Share the budget across test cases: at most two retries in a test process.
    failure_calls = {random.randint(1, 2), random.randint(20, 50)}
    call_count = 0

    def __init__(self, exceptions):
        self.exceptions = exceptions

    def post(self, url, data):
        type(self).call_count += 1
        if type(self).call_count in type(self).failure_calls:
            return _Response(429, "Too Many Requests")
        return _Response(200, '{"elements": []}')

    def get(self, url):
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


class _Response:
    def __init__(self, status_code, text):
        self.status_code = status_code
        self.text = text

    def json(self):
        return json.loads(self.text)
