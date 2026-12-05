import unittest
import pandas as pd
import numpy as np
import logging
import uuid
import statistics

import emission.storage.decorations.trip_queries as esdt
import emission.storage.timeseries.abstract_timeseries as esta

import emission.core.wrapper.trip as ecwt
import emission.core.wrapper.entry as ecwe

import emission.analysis.result.metrics.simple_metrics as earms
import emission.analysis.result.metrics.time_grouping as earmt

class TestMetricsConfirmedTripsPandas(unittest.TestCase):

    def test_legacy_calendar_frequencies_preserve_end_boundaries(self):
        frame = pd.DataFrame({"start_dt": pd.to_datetime(["2024-01-15", "2024-02-15", "2024-04-15"])})
        for freq, expected in (
            ("m", ["2024-01-31", "2024-02-29", "2024-03-31", "2024-04-30"]),
            ("Q-DEC", ["2024-03-31", "2024-06-30"]),
            ("y", ["2024-12-31"]),
        ):
            with self.subTest(freq=freq):
                counts = frame.groupby(pd.Grouper(key="start_dt", freq=earmt._pandas_frequency(freq))).size()
                self.assertEqual(list(counts.index.strftime("%Y-%m-%d")), expected)

    # Pandas currently ignores NaN entries in groupby
    def testPandasNaNHandlingAndWorkaround(self):
        test_df = pd.DataFrame({"id": [1,2,3,4,5,6],
            "mode_confirm": ["walk", "bike", "bike", "walk", np.nan, np.nan]})

        # Current pandas behavior ignores NaN
        orig_grouping = test_df.groupby("mode_confirm").groups
        self.assertEqual(list(orig_grouping.keys()), ["bike", "walk"])

        # workaround replaces NaN with "unknown"
        new_test_df = test_df.fillna("unknown")

        # Now we should not ignore NaN
        new_grouping = new_test_df.groupby("mode_confirm").groups
        self.assertEqual(list(new_grouping.keys()), ["bike", "unknown", "walk"])

    # Pandas currently ignores NaN entries in groupby
    def testPandasConcatModeConfirm(self):
        test_df = pd.DataFrame({"id": [1,2,3], "user_input": [{}] * 3}, index=[4,5,6])

        # unlabeled trips result in no additional columns
        expanded_test_df = esdt.expand_userinputs(test_df)
        self.assertNotIn("mode_confirm", expanded_test_df.columns)

        dummy_col = pd.Series([np.nan] * len(expanded_test_df), name="mode_confirm")
        logging.debug("Created new dummy column %s with length %s" % (dummy_col, len(dummy_col)))
        self.assertEqual(len(dummy_col), len(expanded_test_df))

        # This actually ends up with a doubled dataframe because the index
        # doesn't start from one
        filled_expanded_test_df = pd.concat([expanded_test_df, dummy_col],
            axis = 1, copy=True)
        logging.debug("After concatenating, we have %s " % list(filled_expanded_test_df.mode_confirm))

        self.assertIn("mode_confirm", filled_expanded_test_df.columns)
        self.assertEqual(len(filled_expanded_test_df.mode_confirm), len(dummy_col) * 2)

        # So we reset the index
        test_df.reset_index(inplace=True)
        logging.debug(test_df)

        # and it now works
        expanded_test_df = esdt.expand_userinputs(test_df)
        filled_expanded_test_df = pd.concat([expanded_test_df, dummy_col],
            axis = 1, copy=True)
        logging.debug("After concatenating, we have %s " % list(filled_expanded_test_df.mode_confirm))

        self.assertIn("mode_confirm", filled_expanded_test_df.columns)
        self.assertEqual(len(filled_expanded_test_df.mode_confirm), len(dummy_col))

if __name__ == '__main__':
    import emission.tests.common as etc
    etc.configLogging()
    unittest.main()
