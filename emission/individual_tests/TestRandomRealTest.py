import os
import random
import unittest
from unittest.mock import patch

import emission.analysis.classification.inference.mode.rule_engine as rule_engine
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
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    this_test_case.assertTrue(result.wasSuccessful(), f"Selected test failed: {test_case_fqdn}")
    this_test_case.assertFalse(result.skipped, f"Selected test was skipped: {test_case_fqdn}")

class OverpassPipelineTest(unittest.TestCase):
    def test_random_real_example(self):
        self.assertEqual(os.environ.get("OVERPASS_MOCK"), "false")
        selected = random.choice(REAL_EXAMPLE_TESTS_WITH_INFERRED_SECTIONS)
        print(f"Selected live pipeline test: {selected}", flush=True)
        run_random_real_example(self, selected)


if __name__ == "__main__":
    unittest.main()
