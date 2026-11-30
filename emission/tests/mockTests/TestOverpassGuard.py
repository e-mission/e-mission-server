import http.client
import io
import os
import sys
import unittest
import urllib.request
from unittest.mock import Mock, patch

import requests
import urllib3

from emission.tests.overpass_guard import OverpassNetworkGuard, main


class TestOverpassGuard(unittest.TestCase):
    def test_blocks_requests_urllib_and_http_client(self):
        guard = OverpassNetworkGuard(hosts=("guard.example",))
        with guard:
            with self.assertRaisesRegex(AssertionError, "guard.example"):
                requests.get("https://guard.example/api/interpreter")
            with self.assertRaisesRegex(AssertionError, "guard.example"):
                urllib.request.urlopen("https://guard.example/api/status")
            with self.assertRaisesRegex(AssertionError, "guard.example"):
                urllib3.PoolManager().request("GET", "https://guard.example/api/status")
            with self.assertRaisesRegex(AssertionError, "guard.example"):
                http.client.HTTPConnection("guard.example").request("GET", "/api/status")
        self.assertEqual(guard.attempts, ["guard.example"] * 4)

    def test_allows_other_hosts_and_blocks_proxied_hosts(self):
        send = Mock(return_value="response")
        with patch.object(requests.sessions.Session, "send", send):
            with OverpassNetworkGuard(hosts=("guard.example",)) as guard:
                session = requests.Session()
                request = requests.Request("GET", "https://other.example/").prepare()
                self.assertEqual(session.send(request), "response")
                with self.assertRaises(AssertionError):
                    session.send(requests.Request("GET", "https://sub.guard.example/api/status").prepare(),
                                 proxies={"https": "http://proxy.example:8080"})
                with self.assertRaises(AssertionError):
                    http.client.HTTPConnection("proxy.example").request(
                        "GET", "http://guard.example/api/status")
                tunnel = http.client.HTTPSConnection("proxy.example")
                tunnel.set_tunnel("guard.example")
                with self.assertRaises(AssertionError):
                    tunnel.request("GET", "/api/status")
                with self.assertRaises(AssertionError):
                    http.client.HTTPConnection("proxy.example").request(
                        "CONNECT", "guard.example:443")
        self.assertEqual(send.call_count, 1)
        self.assertEqual(guard.attempts,
                         ["sub.guard.example", "guard.example", "guard.example", "guard.example"])

    def test_overpass_host_matching(self):
        guard = OverpassNetworkGuard()
        for host in ("lz4.overpass-api.de", "OVERPASS.GEOFABRIK.DE.", "overpass-api.de"):
            with self.subTest(host=host):
                with self.assertRaises(AssertionError):
                    guard.check(host)
        for host in ("example.com", "not-overpass-api.de", "overpass-api.de.example.com"):
            with self.subTest(host=host):
                guard.check(host)
        self.assertEqual(len(guard.attempts), 3)

    def test_runner_fails_even_if_attempt_was_caught(self):
        def fake_suite(module, exit):
            try:
                requests.get("https://lz4.overpass-api.de/api/status")
            except AssertionError:
                pass
            return Mock(result=Mock(wasSuccessful=Mock(return_value=True)))

        with patch.dict(os.environ, {"OVERPASS_MOCK": "true"}), \
                patch("emission.tests.overpass_guard.unittest.main", side_effect=fake_suite), \
                patch("sys.stdout", new_callable=io.StringIO) as output:
            with self.assertRaises(SystemExit) as exit_code:
                main()
        self.assertEqual(exit_code.exception.code, 1)
        self.assertIn("Blocked 1 unexpected real Overpass request", output.getvalue())

    def test_live_mode_does_not_install_guard(self):
        with patch.dict(os.environ, {"OVERPASS_MOCK": "false"}), \
                patch("emission.tests.overpass_guard.unittest.main") as run, \
                patch("emission.tests.overpass_guard.OverpassNetworkGuard") as guard:
            main()
        run.assert_called_once_with(module=None)
        guard.assert_not_called()

    def test_runner_preserves_no_tests_exit_code(self):
        result = Mock(testsRun=0, skipped=[], wasSuccessful=Mock(return_value=True))
        with patch.dict(os.environ, {"OVERPASS_MOCK": "true"}), \
                patch("emission.tests.overpass_guard.unittest.main", return_value=Mock(result=result)), \
                patch.object(sys.modules["unittest.main"], "_NO_TESTS_EXITCODE", 5, create=True):
            with self.assertRaises(SystemExit) as exit_code:
                main()
        self.assertEqual(exit_code.exception.code, 5)

    def test_invalid_flag_is_rejected(self):
        with patch.dict(os.environ, {"OVERPASS_MOCK": "invalid"}):
            with self.assertRaisesRegex(ValueError, "OVERPASS_MOCK"):
                main()
