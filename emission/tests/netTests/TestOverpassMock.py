import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

import emission.net.ext_service.transit_matching.match_stops as match_stops
import emission.tests.common as etc
from emission.tests.overpass_mock import OverpassMock


class TestOverpassMock(unittest.TestCase):
    def assert_status_times(self, lines):
        current = datetime.strptime(
            lines[1], "Current time: %Y-%m-%dT%H:%M:%SZ"
        ).replace(tzinfo=timezone.utc)
        for offset in (1, 2):
            slot = (current + timedelta(seconds=offset)).strftime("%Y-%m-%dT%H:%M:%SZ")
            self.assertEqual(lines[4 + offset],
                             f"Slot available after: {slot} in {offset} seconds.")
        return current

    def test_status_uses_current_utc_time_for_slot_availability(self):
        before = datetime.now(timezone.utc).replace(microsecond=0)
        lines = OverpassMock(None).get("api/status").text.splitlines()
        after = datetime.now(timezone.utc).replace(microsecond=0)
        current = self.assert_status_times(lines)
        self.assertLessEqual(before, current)
        self.assertLessEqual(current, after)

    def test_status_times_handle_year_rollover(self):
        now = datetime.now(timezone.utc)
        first_time = datetime(now.year, 12, 31, 23, 59, 59, 500000, tzinfo=timezone.utc)
        second_time = first_time + timedelta(seconds=6)
        with patch("emission.tests.overpass_mock.datetime", wraps=datetime) as clock:
            clock.now.side_effect = [first_time, second_time]
            mock = OverpassMock(None)
            first = mock.get("api/status").text.splitlines()
            second = mock.get("api/status").text.splitlines()

        self.assertEqual(clock.now.call_args_list, [unittest.mock.call(timezone.utc)] * 2)
        self.assertEqual(self.assert_status_times(first), first_time.replace(microsecond=0))
        self.assertEqual(self.assert_status_times(second), second_time.replace(microsecond=0))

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
