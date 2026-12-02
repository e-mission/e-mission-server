import unittest
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import ANY, Mock, call, patch

import emission.analysis.classification.inference.mode.rule_engine as rule_engine
import emission.core.wrapper.entry as entry
import emission.core.wrapper.modeprediction as modeprediction
import emission.net.ext_service.transit_matching.match_stops as match_stops
import emission.tests.common as etc
from emission.tests.overpass_mock import OverpassMock


class TestOverpassMock(unittest.TestCase):
    def setUp(self):
        for name in ("call_count", "success_count", "failure_count", "status_count", "retry_count"):
            self.enterContext(patch.object(OverpassMock, name, 0))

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
        lines = OverpassMock(None, match_stops.url).get(match_stops.url + "api/status").text.splitlines()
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
            mock = OverpassMock(None, match_stops.url)
            first = mock.get(match_stops.url + "api/status").text.splitlines()
            second = mock.get(match_stops.url + "api/status").text.splitlines()

        self.assertEqual(clock.now.call_args_list, [unittest.mock.call(timezone.utc)] * 2)
        self.assertEqual(self.assert_status_times(first), first_time.replace(microsecond=0))
        self.assertEqual(self.assert_status_times(second), second_time.replace(microsecond=0))

    def test_retry_uses_status_wait_then_succeeds(self):
        with patch.object(OverpassMock, "call_count", 0), \
                patch.object(OverpassMock, "failure_calls", {1}), \
                patch.dict("os.environ", {"OVERPASS_MOCK": "true"}), \
                patch.object(match_stops, "url", "https://overpass.example/custom/"):
            etc.mockOverpass(self)
            requests = match_stops.requests
            calls = Mock()
            calls.attach_mock(self.enterContext(patch.object(requests, "post", wraps=requests.post)), "post")
            calls.attach_mock(self.enterContext(patch.object(requests, "get", wraps=requests.get)), "get")
            match_stops.time.sleep = Mock()
            stops = match_stops.get_public_transit_stops(1, 2, 3, 4, 0)
            self.assertEqual(calls.mock_calls, [
                call.post(match_stops.url + "api/interpreter", data=ANY),
                call.get(match_stops.url + "api/status"),
                call.post(match_stops.url + "api/interpreter", data=ANY),
            ])
            self.assertIn('[date:"1970-01-01T00:00:00Z"]',
                          calls.post.call_args_list[0].kwargs["data"])
            self.assertEqual(len(stops), 1)
            self.assertEqual(stops[0].id, 1001)
            self.assertEqual(stops[0].routes[0].id, 2001)
            self.assertEqual(stops[0].routes[0].tags.route, "bus")
            self.assertEqual(match_stops.get_predicted_transit_mode(stops, stops), ["bus"])
            self.assertEqual(OverpassMock.call_count, 2)
            match_stops.time.sleep.assert_called_once_with(1)
            self.assertEqual(OverpassMock.success_count, 1)
            self.assertEqual(OverpassMock.failure_count, 1)
            self.assertEqual(OverpassMock.status_count, 1)
            self.assertEqual(OverpassMock.retry_count, 1)
            OverpassMock.report_calls_since(0, 0)

    def test_rejects_wrong_endpoints(self):
        base = "https://overpass.example/custom/"
        mock = OverpassMock(None, base)
        for url in (base + "api/status", "https://other.example/api/interpreter"):
            with self.subTest(method="post", url=url):
                with self.assertRaisesRegex(AssertionError, "Unexpected Overpass POST endpoint"):
                    mock.post(url, data="")
        for url in (base + "api/interpreter", "https://other.example/api/status"):
            with self.subTest(method="get", url=url):
                with self.assertRaisesRegex(AssertionError, "Unexpected Overpass GET endpoint"):
                    mock.get(url)
        self.assertEqual(OverpassMock.call_count, 0)
        self.assertEqual(OverpassMock.status_count, 0)

    def test_successful_stops_populate_bus_prediction(self):
        with patch.object(OverpassMock, "failure_calls", set()), \
                patch.dict("os.environ", {"OVERPASS_MOCK": "true"}), \
                patch.object(rule_engine.eac, "get_config", return_value={"section.startStopRadius": 100}):
            etc.mockOverpass(self)
            user_id = uuid.uuid4()
            section = entry.Entry.create_entry(user_id, "analysis/cleaned_section", {
                "trip_id": "test-trip",
                "start_loc": {"type": "Point", "coordinates": [1, 2]},
                "end_loc": {"type": "Point", "coordinates": [3, 4]},
                "start_ts": 1704164645, "end_ts": 1704168245,
                "start_fmt_time": "start", "end_fmt_time": "end",
                "sensed_mode": 0,
            }, create_id=True)
            pipeline = rule_engine.RuleEngineModeInferencePipeline()
            post = self.enterContext(patch.object(
                match_stops.requests, "post", wraps=match_stops.requests.post))
            pipeline.user_id = user_id
            pipeline.ts = Mock()
            pipeline.toPredictSections = [section]
            pipeline.predictedProb = pipeline.predictModesStep()
            self.assertEqual(pipeline.predictedProb, [{"BUS": 1}])
            pipeline.savePredictionsStep()
            prediction = pipeline.ts.insert_data.call_args.args[2]
            inferred_section = pipeline.ts.insert.call_args.args[0]
            self.assertEqual(prediction["predicted_mode_map"], {"BUS": 1})
            self.assertEqual(inferred_section.data.sensed_mode, modeprediction.PredictedModeTypes.BUS)
            self.assertEqual(inferred_section.data.cleaned_section, section.get_id())
            self.assertEqual(OverpassMock.success_count, 2)
            self.assertIn('[date:"2024-01-02T03:04:05Z"]',
                          post.call_args_list[0].kwargs["data"])
            self.assertIn('[date:"2024-01-02T04:04:05Z"]',
                          post.call_args_list[1].kwargs["data"])

    def test_historical_query_uses_utc_and_rejects_invalid_templates_or_timestamps(self):
        with patch.object(match_stops, "make_request_and_catch", return_value=[]) as request:
            match_stops.get_public_transit_stops(1, 2, 3, 4, 1704189845)
        self.assertIn('[date:"2024-01-02T10:04:05Z"]', request.call_args.args[0])

        with patch.object(match_stops, "query_string", "[out:json];node({bbox});out;"):
            with self.assertRaisesRegex(ValueError, "must include a {timestamp} placeholder"):
                match_stops.get_public_transit_stops(1, 2, 3, 4, 0)

        for timestamp in (float("nan"), float("inf"), float("-inf")):
            with self.subTest(timestamp=timestamp):
                with self.assertRaisesRegex(ValueError, "Invalid Overpass query timestamp"):
                    match_stops.get_public_transit_stops(1, 2, 3, 4, timestamp)
        with self.assertRaises(TypeError):
            match_stops.get_public_transit_stops(1, 2, 3, 4, None)
        with self.assertRaises(TypeError):
            match_stops.get_public_transit_stops(1, 2, 3, 4, "not-a-timestamp")
        with self.assertRaises((OverflowError, OSError, ValueError)):
            match_stops.get_public_transit_stops(1, 2, 3, 4, 1e30)

    def test_report_rejects_missing_pipeline_calls_and_retries(self):
        with self.assertRaisesRegex(AssertionError, "no Overpass mock calls"):
            OverpassMock.report_calls_since(0, 0)
        OverpassMock.call_count = 1
        with self.assertRaisesRegex(AssertionError, "no successful"):
            OverpassMock.report_calls_since(0, 0)
        OverpassMock.success_count = 1
        with self.assertRaisesRegex(AssertionError, "no Overpass mock calls"):
            OverpassMock.report_calls_since(1, 0)
        with self.assertRaisesRegex(AssertionError, "no successful"):
            OverpassMock.report_calls_since(0, 1)
        for missing in ("failure_count", "status_count", "retry_count"):
            with self.subTest(missing=missing):
                with patch.multiple(OverpassMock, failure_count=1, status_count=1, retry_count=1):
                    setattr(OverpassMock, missing, 0)
                    with self.assertRaisesRegex(AssertionError, "retry calls"):
                        OverpassMock.report_calls_since(0, 0)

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
