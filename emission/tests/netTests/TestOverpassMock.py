import unittest
from datetime import datetime, timezone
from unittest.mock import Mock, patch

import emission.net.ext_service.transit_matching.match_stops as match_stops
import emission.tests.common as etc
from emission.tests.overpass_mock import OverpassMock


class TestOverpassMock(unittest.TestCase):
    def test_status_uses_current_utc_time_for_slot_availability(self):
        with patch("emission.tests.overpass_mock.datetime", wraps=datetime) as clock:
            clock.now.side_effect = [
                datetime(2026, 12, 31, 23, 59, 59, 500000, tzinfo=timezone.utc),
                datetime(2027, 1, 1, 0, 0, 5, tzinfo=timezone.utc),
            ]
            mock = OverpassMock(None)
            first = mock.get("api/status").text.splitlines()
            second = mock.get("api/status").text.splitlines()

        self.assertEqual(clock.now.call_args_list, [unittest.mock.call(timezone.utc)] * 2)
        self.assertEqual(first[1], "Current time: 2026-12-31T23:59:59Z")
        self.assertEqual(first[5], "Slot available after: 2027-01-01T00:00:00Z in 1 seconds.")
        self.assertEqual(first[6], "Slot available after: 2027-01-01T00:00:01Z in 2 seconds.")
        self.assertEqual(second[1], "Current time: 2027-01-01T00:00:05Z")
        self.assertEqual(second[5], "Slot available after: 2027-01-01T00:00:06Z in 1 seconds.")
        self.assertEqual(second[6], "Slot available after: 2027-01-01T00:00:07Z in 2 seconds.")

    def test_retry_uses_status_wait_then_succeeds(self):
        with patch.object(OverpassMock, "call_count", 0), \
                patch.object(OverpassMock, "failure_calls", {1}), \
                patch.dict("os.environ", {"OVERPASS_MOCK": "true"}):
            etc.mockOverpass(self)
            match_stops.time.sleep = Mock()
            self.assertEqual(match_stops.get_public_transit_stops(1, 2, 3, 4), [])
            self.assertEqual(OverpassMock.call_count, 2)
            match_stops.time.sleep.assert_called_once_with(1)

    def test_flag_defaults_to_mock(self):
        with patch.dict("os.environ", {}, clear=True):
            etc.mockOverpass(self)
            self.assertIsInstance(match_stops.requests, OverpassMock)

    def test_flag_disables_mock(self):
        original_requests = match_stops.requests
        with patch.dict("os.environ", {"OVERPASS_MOCK": "false"}):
            etc.mockOverpass(self)
            self.assertIs(match_stops.requests, original_requests)

    def test_invalid_flag_is_rejected(self):
        with patch.dict("os.environ", {"OVERPASS_MOCK": "invalid"}):
            with self.assertRaisesRegex(ValueError, "OVERPASS_MOCK"):
                etc.mockOverpass(self)
