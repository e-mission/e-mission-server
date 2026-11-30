import http.client
import os
import sys
import threading
import unittest
import urllib.request
from contextlib import ExitStack
from functools import wraps
from unittest.mock import patch
from urllib.parse import urlsplit

import requests
import urllib3


class OverpassNetworkGuard:
    def __init__(self, hosts=("overpass-api.de", "overpass.geofabrik.de")):
        self.hosts = hosts
        self.attempts = []
        self.lock = threading.Lock()
        self.patches = ExitStack()

    def check(self, host):
        host = (host or "").lower().rstrip(".")
        if any(host == name or host.endswith("." + name) for name in self.hosts):
            with self.lock:
                self.attempts.append(host)
            raise AssertionError(f"Unexpected real Overpass request to {host}")

    def __enter__(self):
        send = requests.sessions.Session.send
        open_url = urllib.request.OpenerDirector.open
        urlopen = urllib3.connectionpool.HTTPConnectionPool.urlopen
        putrequest = http.client.HTTPConnection.putrequest

        @wraps(send)
        def guarded_send(session, request, *args, **kwargs):
            self.check(urlsplit(request.url).hostname)
            return send(session, request, *args, **kwargs)

        @wraps(open_url)
        def guarded_open(opener, request, *args, **kwargs):
            url = request.full_url if isinstance(request, urllib.request.Request) else request
            self.check(urlsplit(url).hostname)
            return open_url(opener, request, *args, **kwargs)

        @wraps(urlopen)
        def guarded_urlopen(pool, method, url, *args, **kwargs):
            self.check(urlsplit(url).hostname or pool.host)
            return urlopen(pool, method, url, *args, **kwargs)

        @wraps(putrequest)
        def guarded_putrequest(connection, method, url, *args, **kwargs):
            target = urlsplit("//" + url).hostname if method.upper() == "CONNECT" else urlsplit(url).hostname
            self.check(target or connection._tunnel_host or connection.host)
            return putrequest(connection, method, url, *args, **kwargs)

        self.patches.enter_context(patch.object(requests.sessions.Session, "send", guarded_send))
        self.patches.enter_context(patch.object(urllib.request.OpenerDirector, "open", guarded_open))
        self.patches.enter_context(patch.object(urllib3.connectionpool.HTTPConnectionPool, "urlopen", guarded_urlopen))
        self.patches.enter_context(patch.object(http.client.HTTPConnection, "putrequest", guarded_putrequest))
        return self

    def __exit__(self, *exc):
        return self.patches.__exit__(*exc)


def main():
    enabled = os.environ.get("OVERPASS_MOCK", "true").lower()
    if enabled not in ("true", "false"):
        raise ValueError("OVERPASS_MOCK must be true or false")
    if enabled == "false":
        unittest.main(module=None)
        return

    with OverpassNetworkGuard() as guard:
        program = unittest.main(module=None, exit=False)
    if guard.attempts:
        print(f"Blocked {len(guard.attempts)} unexpected real Overpass request(s): "
              f"{', '.join(guard.attempts)}")
    else:
        print("Verified: no real Overpass requests were attempted.")
    if guard.attempts or not program.result.wasSuccessful():
        raise SystemExit(1)
    no_tests_exit = getattr(sys.modules["unittest.main"], "_NO_TESTS_EXITCODE", None)
    if no_tests_exit is not None and program.result.testsRun == 0 and not program.result.skipped:
        raise SystemExit(no_tests_exit)


if __name__ == "__main__":
    main()
