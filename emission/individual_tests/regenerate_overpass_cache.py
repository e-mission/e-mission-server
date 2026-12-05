import argparse
import gzip
import hashlib
import json
import os
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
import re
import time
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit

import emission.net.ext_service.transit_matching.match_stops as match_stops


DEFAULT_OVERPASS_URL = "https://lz4.overpass-api.de/"


class OverpassClient:
    def __init__(self, requests, base_url):
        parsed = urlsplit(base_url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc or parsed.query or parsed.fragment:
            raise ValueError("Overpass URL must be an HTTP(S) base URL without a query or fragment")
        self.base_url = base_url.rstrip("/") + "/"
        self.post = requests.post
        self.get = requests.get

    def request(self, method, path, **kwargs):
        for attempt in range(6):
            response = method(
                self.base_url + path,
                headers={"User-Agent": "e-mission fixture regeneration (https://github.com/e-mission/e-mission-server)"},
                timeout=(30, 180),
                **kwargs,
            )
            if response.status_code not in (429, 502, 503, 504) or attempt == 5:
                return response
            retry_after = response.headers.get("Retry-After")
            delay = 15 * 2 ** attempt
            if retry_after is not None:
                try:
                    delay = max(delay, float(retry_after))
                except ValueError:
                    delay = max(delay, (
                        parsedate_to_datetime(retry_after) - datetime.now(timezone.utc)
                    ).total_seconds())
            print(f"Overpass HTTP {response.status_code}; retrying in {delay:g} seconds")
            time.sleep(delay)

    def query(self, data):
        for _ in range(6):
            status = self.request(self.get, "api/status")
            status.raise_for_status()
            if re.search(r"(?m)^\s*[1-9]\d* slots? available now\b", status.text):
                return self.request(self.post, "api/interpreter", data=data)
            waits = re.findall(r"Slot available after:.*?\bin (\d+) seconds?\b", status.text)
            if not waits:
                raise RuntimeError(f"Unable to determine Overpass slot availability: {status.text}")
            delay = min(map(int, waits)) + 1
            print(f"Waiting {delay} seconds for an Overpass query slot")
            time.sleep(delay)
        raise RuntimeError("Overpass query slots remained unavailable after six status checks")


def regenerate(output_dir, test_targets, base_url=DEFAULT_OVERPASS_URL):
    if output_dir.exists() and any(output_dir.iterdir()):
        raise ValueError("Output directory must be empty; do not mix old and new fixtures")
    responses = {}
    failures = []
    client = OverpassClient(match_stops.requests, base_url)
    captured_queries = {}
    capture_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    def capture_post(url, data):
        if re.search(r'\[date\s*:', data):
            error = "Overpass fixture query must be undated"
            failures.append(error)
            raise ValueError(error)
        if data in captured_queries:
            return captured_queries[data]
        try:
            response = client.query(data)
        except (match_stops.requests.exceptions.RequestException, RuntimeError, ValueError) as error:
            failures.append(str(error))
            raise
        if response.status_code != 200:
            failures.append(f"HTTP {response.status_code}: {response.text}")
            response.raise_for_status()
            raise AssertionError(failures[-1])
        try:
            payload = response.json()
            if "remark" in payload:
                raise ValueError(f"Overpass reported a query error: {payload['remark']}")
            elements = payload["elements"]
            if not isinstance(elements, list):
                raise ValueError("Overpass elements must be a list")
            query_hash = hashlib.md5(data.encode()).hexdigest()
            daily = responses.setdefault(capture_date, {})
            if query_hash in daily and daily[query_hash] != elements:
                raise ValueError(f"Inconsistent Overpass response for query {query_hash}")
            daily[query_hash] = elements
            captured_queries[data] = response
        except (KeyError, ValueError) as error:
            failures.append(str(error))
            raise
        return response

    if test_targets:
        suite = unittest.defaultTestLoader.loadTestsFromNames(test_targets)
    else:
        suite = unittest.defaultTestLoader.discover("emission/tests", pattern="Test*")
    with patch.dict(os.environ, {"OVERPASS_MOCK": "false"}), \
            patch.object(match_stops, "url", client.base_url), \
            patch.object(match_stops.requests, "post", side_effect=capture_post):
        result = unittest.TextTestRunner(verbosity=2).run(suite)
    if failures:
        raise RuntimeError("Failed to capture Overpass fixtures:\n" + "\n".join(failures))
    if result.errors or result.skipped:
        raise RuntimeError("Fixture tests had errors or skips; no cache was written")
    if not responses:
        raise RuntimeError("Fixture tests made no successful Overpass queries")
    output_dir.mkdir(parents=True, exist_ok=True)
    for date, daily in sorted(responses.items()):
        with (output_dir / f"{date}.json.gz").open("wb") as raw:
            with gzip.GzipFile(fileobj=raw, mode="wb", filename="", mtime=0) as compressed:
                compressed.write(json.dumps(daily, sort_keys=True).encode("utf-8"))
    print(f"Captured {sum(map(len, responses.values()))} queries in {len(responses)} daily files")
    if result.failures:
        raise RuntimeError(
            "Fixture tests had assertion failures; the captured cache was written, "
            "but may be incomplete. Update expectations and rerun the full suite."
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Capture undated Overpass responses from pipeline tests")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument(
        "--overpass-url", default=os.environ.get("OSM_OVERPASS_URL", DEFAULT_OVERPASS_URL),
        help="OSM Overpass base URL (or set OSM_OVERPASS_URL)",
    )
    parser.add_argument("tests", nargs="*", help="Optional unittest targets (default: full test discovery)")
    args = parser.parse_args()
    regenerate(args.output_dir, args.tests, args.overpass_url)
