import unittest
from unittest.mock import Mock, patch

import emission.net.ext_service.transit_matching.match_stops as match_stops
import emission.tests.common as etc
from emission.tests.overpass_mock import OverpassMock


class TestOverpassMock(unittest.TestCase):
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
