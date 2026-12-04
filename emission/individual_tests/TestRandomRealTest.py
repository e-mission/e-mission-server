import os
import random
import unittest
from unittest.mock import patch

import emission.net.ext_service.transit_matching.match_stops as match_stops


REAL_EXAMPLE_TESTS_WITH_INFERRED_SECTIONS = (
    "testJackUntrackedTimeMar12InferredSections",
    "testCompositeTripIncremental",
    "testCompositeTripIncrementalLastPlaceMatches",
)

def run_random_real_example(this_test_case, selected):
    test_case_fqdn = f"emission.tests.analysisTests.intakeTests.TestPipelineRealData.TestPipelineRealData.{selected}"
    print(f"Picked random test case: {test_case_fqdn}")
    suite = unittest.defaultTestLoader.loadTestsFromName(test_case_fqdn)
    lookups = []
    get_stops_near = match_stops.get_stops_near

    def capture_lookup(location, radius):
        stops = get_stops_near(location, radius)
        lookups.append(len(stops))
        return stops

    with patch.object(match_stops, "get_stops_near", side_effect=capture_lookup):
        result = unittest.TextTestRunner(verbosity=2).run(suite)
    this_test_case.assertTrue(result.wasSuccessful(), f"Selected test failed: {test_case_fqdn}")
    this_test_case.assertFalse(result.skipped, f"Selected test was skipped: {test_case_fqdn}")
    this_test_case.assertTrue(lookups, "Live pipeline did not query Overpass")

class OverpassPipelineTest(unittest.TestCase):
    def test_capture_lookup_accepts_current_lookup_signature(self):
        location = {"coordinates": [-105.0, 39.0]}
        suite = unittest.TestSuite([
            unittest.FunctionTestCase(lambda: match_stops.get_stops_near(location, 150.0))
        ])
        with patch.object(unittest.defaultTestLoader, "loadTestsFromName", return_value=suite), \
                patch.object(match_stops, "get_public_transit_stops", return_value=[]) as lookup:
            run_random_real_example(self, "test_lookup")
        lookup.assert_called_once()

    def test_random_real_example(self):
        self.assertEqual(os.environ.get("OVERPASS_MOCK"), "false")
        selected = random.choice(REAL_EXAMPLE_TESTS_WITH_INFERRED_SECTIONS)
        print(f"Selected live pipeline test: {selected}", flush=True)
        run_random_real_example(self, selected)


if __name__ == "__main__":
    unittest.main()
