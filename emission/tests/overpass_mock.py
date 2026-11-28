import json
import random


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
        return _Response(
            200,
            "Connected as: test\nCurrent time: 2026-01-01T00:00:00Z\n"
            "Rate limit: 2\nCurrently running queries:\n"
            "0 slots available now.\n"
            "Slot available after: 2026-01-01T00:00:01Z in 1 seconds.\n"
            "Slot available after: 2026-01-01T00:00:02Z in 2 seconds.\n",
        )


class _Response:
    def __init__(self, status_code, text):
        self.status_code = status_code
        self.text = text

    def json(self):
        return json.loads(self.text)
