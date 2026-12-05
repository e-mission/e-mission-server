import unittest
import uuid
import hashlib
import gzip
import json
from pathlib import Path
import tempfile
from datetime import datetime, timedelta, timezone
from unittest.mock import ANY, Mock, call, patch

import emission.analysis.classification.inference.mode.rule_engine as rule_engine
import emission.core.wrapper.entry as entry
import emission.core.wrapper.modeprediction as modeprediction
import emission.net.ext_service.transit_matching.match_stops as match_stops
import emission.tests.common as etc
from emission.tests.overpass_mock import OverpassMock
from emission.individual_tests.regenerate_overpass_cache import OverpassClient, DEFAULT_OVERPASS_URL, regenerate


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
            stops = match_stops.get_public_transit_stops(1, 2, 3, 4)
            self.assertEqual(calls.mock_calls, [
                call.post(match_stops.url + "api/interpreter", data=ANY),
                call.get(match_stops.url + "api/status"),
                call.post(match_stops.url + "api/interpreter", data=ANY),
            ])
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

    def test_default_transit_query_uses_current_map(self):
        with open("conf/net/ext_service/overpass_transit_stops_query_template.sample", encoding="utf-8") as template:
            query_template = template.read()
        with patch.object(match_stops, "query_string", query_template), \
                patch.object(match_stops, "make_request_and_catch", return_value=[]) as request:
            self.assertEqual(match_stops.get_public_transit_stops(1, 2, 3, 4), [])
        query = request.call_args.args[0]
        self.assertIn("1,2,3,4", query)
        self.assertNotIn("[date:", query)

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

    def test_cached_response_preserves_retry_and_rejects_missing_query(self):
        query = '[out:json];node(1,2,3,4);out;'
        query_hash = hashlib.md5(query.encode()).hexdigest()
        elements = [{"type": "node", "id": 123}]
        mock = OverpassMock(None, "https://overpass.example/", use_cached_responses=True)
        with patch.object(OverpassMock, "failure_calls", {1}), \
                patch("emission.tests.overpass_mock.cached_responses", return_value={query_hash: elements}):
            self.assertEqual(mock.post(mock.base_url + "api/interpreter", data=query).status_code, 429)
            self.assertEqual(mock.get(mock.base_url + "api/status").status_code, 200)
            response = mock.post(mock.base_url + "api/interpreter", data=query)
            self.assertEqual(response.json()["elements"], elements)
            self.assertEqual(OverpassMock.retry_count, 1)
            with self.assertRaisesRegex(AssertionError, "Missing Overpass fixture response"):
                mock.post(mock.base_url + "api/interpreter", data=query.replace("1,2,3,4", "5,6,7,8"))

    def test_cached_response_requires_exact_undated_query(self):
        query = '[out:json];node(1,2,3,4);out;'
        query_hash = hashlib.md5(query.encode()).hexdigest()
        mock = OverpassMock(None, match_stops.url, use_cached_responses=True)
        responses = {query_hash: [{"type": "node", "id": 123}]}
        with patch.object(OverpassMock, "failure_calls", set()), \
                patch("emission.tests.overpass_mock.cached_responses", return_value=responses):
            response = mock.post(mock.base_url + "api/interpreter", data=query)
            with self.assertRaisesRegex(AssertionError, "Missing Overpass fixture"):
                mock.post(mock.base_url + "api/interpreter", data=query.replace("1,2,3,4", "5,6,7,8"))
            with self.assertRaisesRegex(AssertionError, "must be undated"):
                mock.post(mock.base_url + "api/interpreter", data=query.replace("[out:json]", '[out:json][date:"2024-01-02T03:04:05Z"]'))
        self.assertEqual(response.json()["elements"], [{"type": "node", "id": 123}])

    def test_missing_fixture_is_reported_even_if_inference_catches_it(self):
        query = '[out:json];node(1,2,3,4);out;'
        with patch.dict("os.environ", {"OVERPASS_MOCK": "true"}), \
                patch.object(OverpassMock, "failure_calls", set()), \
                patch("emission.tests.overpass_mock.cached_responses", return_value={}):
            with self.assertRaisesRegex(AssertionError, "Missing Overpass fixture responses"):
                with etc.overpassMocks(use_cached_responses=True):
                    try:
                        match_stops.requests.post(match_stops.url + "api/interpreter", data=query)
                    except AssertionError:
                        pass

    def test_regeneration_records_undated_queries_and_refuses_failed_capture(self):
        query = '[out:json];node(1,2,3,4);out;'
        elements = [{"type": "node", "id": 123}]
        response = Mock(status_code=200)
        response.json.return_value = {"elements": elements}

        def run_suite(suite):
            self.assertEqual(match_stops.url, "https://osm.example/custom/")
            match_stops.requests.post(match_stops.url + "api/interpreter", data=query)
            match_stops.requests.post(match_stops.url + "api/interpreter", data=query)
            return Mock(errors=[], failures=[], skipped=[])

        with tempfile.TemporaryDirectory() as temp, \
                patch.object(OverpassClient, "query", return_value=response) as capture, \
                patch("unittest.TextTestRunner.run", side_effect=run_suite):
            output = Path(temp) / "cache"
            regenerate(output, [], "https://osm.example/custom")
            capture.assert_called_once_with(query)
            with gzip.open(next(output.glob("*.json.gz")), "rt") as cached:
                self.assertEqual(json.load(cached), {
                    hashlib.md5(query.encode()).hexdigest(): elements})
            response.json.return_value = {"remark": "query timed out", "elements": []}
            with self.assertRaisesRegex(ValueError, "query timed out"):
                regenerate(Path(temp) / "failed-cache", [], "https://osm.example/custom")
            self.assertFalse((Path(temp) / "failed-cache").exists())

    def test_regeneration_writes_partial_capture_on_assertion_failures(self):
        query = '[out:json];node(1,2,3,4);out;'
        response = Mock(status_code=200)
        response.json.return_value = {"elements": []}

        def run_suite(suite):
            match_stops.requests.post(match_stops.url + "api/interpreter", data=query)
            return Mock(errors=[], failures=[("test", "mismatched result")], skipped=[])

        with tempfile.TemporaryDirectory() as temp, \
                patch.object(OverpassClient, "query", return_value=response), \
                patch("unittest.TextTestRunner.run", side_effect=run_suite):
            output = Path(temp) / "cache"
            with self.assertRaisesRegex(RuntimeError, "may be incomplete"):
                regenerate(output, [])
            with gzip.open(next(output.glob("*.json.gz")), "rt") as cached:
                self.assertEqual(json.load(cached), {hashlib.md5(query.encode()).hexdigest(): []})

    def test_regeneration_rejects_dated_queries_before_requesting(self):
        query = '[out:json][date:"2024-01-02T03:04:05Z"];node(1,2,3,4);out;'

        def run_suite(suite):
            match_stops.requests.post(match_stops.url + "api/interpreter", data=query)

        with tempfile.TemporaryDirectory() as temp, \
                patch.object(OverpassClient, "query") as request, \
                patch("unittest.TextTestRunner.run", side_effect=run_suite):
            output = Path(temp) / "cache"
            with self.assertRaisesRegex(ValueError, "must be undated"):
                regenerate(output, [])
            request.assert_not_called()
            self.assertFalse(output.exists())

    def test_overpass_waits_for_slots_and_honors_rate_limits(self):
        requests = Mock()
        requests.get.side_effect = [
            Mock(text="0 slots available now.\nSlot available after: date in 2 seconds."),
            Mock(text="2 slots available now."),
        ]
        success = Mock(status_code=200)
        requests.post.side_effect = [
            Mock(status_code=429, headers={"Retry-After": "45"}),
            Mock(status_code=503, headers={}),
            success,
        ]
        with patch("emission.individual_tests.regenerate_overpass_cache.time.sleep") as sleep:
            response = OverpassClient(requests, DEFAULT_OVERPASS_URL).query("undated query")
        self.assertIs(response, success)
        self.assertEqual(sleep.call_args_list, [call(3), call(45), call(30)])
        self.assertEqual(requests.get.call_args.args[0], DEFAULT_OVERPASS_URL + "api/status")
        self.assertEqual(requests.post.call_args.args[0], DEFAULT_OVERPASS_URL + "api/interpreter")
        self.assertEqual(requests.post.call_args.kwargs["data"], "undated query")

    def test_overpass_retries_are_bounded(self):
        requests = Mock()
        requests.get.return_value = Mock(text="1 slot available now.")
        requests.post.return_value = Mock(status_code=429, headers={})
        with patch("emission.individual_tests.regenerate_overpass_cache.time.sleep") as sleep:
            response = OverpassClient(requests, DEFAULT_OVERPASS_URL).query("undated query")
        self.assertEqual(response.status_code, 429)
        self.assertEqual(requests.post.call_count, 6)
        self.assertEqual(sleep.call_args_list, [call(15), call(30), call(60), call(120), call(240)])

    def test_overpass_honors_http_date_and_rejects_unknown_status(self):
        requests = Mock()
        requests.get.return_value = Mock(text="1 slot available now.")
        requests.post.side_effect = [
            Mock(status_code=429, headers={"Retry-After": "Tue, 02 Jan 2024 03:05:05 GMT"}),
            Mock(status_code=200),
        ]
        with patch("emission.individual_tests.regenerate_overpass_cache.datetime") as clock, \
                patch("emission.individual_tests.regenerate_overpass_cache.time.sleep") as sleep:
            clock.now.return_value = datetime(2024, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
            OverpassClient(requests, DEFAULT_OVERPASS_URL).query("undated query")
        sleep.assert_called_once_with(60)
        requests.post.reset_mock()
        requests.get.return_value.text = "Service unavailable"
        with self.assertRaisesRegex(RuntimeError, "Unable to determine Overpass slot availability"):
            OverpassClient(requests, DEFAULT_OVERPASS_URL).query("undated query")
        requests.post.assert_not_called()

    def test_overpass_rejects_invalid_base_urls(self):
        for url in ("", "ftp://example.com", "https://example.com/?key=secret", "https://example.com/#fragment"):
            with self.subTest(url=url), self.assertRaisesRegex(ValueError, "Overpass URL"):
                OverpassClient(Mock(), url)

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
                "start_ts": 1, "end_ts": 2,
                "start_fmt_time": "start", "end_fmt_time": "end",
                "sensed_mode": 0,
            }, create_id=True)
            pipeline = rule_engine.RuleEngineModeInferencePipeline()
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
