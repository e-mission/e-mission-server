# This test is for the pipeline reset code

from builtins import zip
from builtins import *
import unittest
import logging
import json
import emission.storage.json_wrappers as esj
import attrdict as ad
import arrow
import numpy as np
import pandas as pd
import copy
import arrow
import uuid
import os
from bson.binary import UuidRepresentation

# Our imports
import emission.core.get_database as edb
import emission.core.wrapper.localdate as ecwl
import emission.core.wrapper.pipelinestate as ecwp
import emission.core.wrapper.user as ecwu

import emission.pipeline.reset as epr
import emission.storage.timeseries.abstract_timeseries as esta
import emission.storage.timeseries.tcquery as esttc
import emission.storage.decorations.place_queries as esdp
import emission.storage.decorations.analysis_timeseries_queries as esda

import emission.analysis.plotting.geojson.geojson_feature_converter as gfc

# Test imports
import emission.tests.common as etc

class TestPipelineReset(unittest.TestCase):
    def setUp(self):
        np.random.seed(61297777)

    def tearDown(self):
        if os.environ.get("SKIP_TEARDOWN", False):
            logging.info("SKIP_TEARDOWN = true, not clearing related databases")
            ecwu.User.registerWithUUID("automated_tests", self.testUUID)
        else:
            logging.debug("Clearing related databases")
            if hasattr(self, 'testUUID') and self.testUUID is not None:
                logging.info("found single UUID, deleting entries")
                self.clearRelatedDb()

            if hasattr(self, 'testUUIDList') and self.testUUIDList is not None:
                logging.info("found UUID list of length %d, deleting entries" % len(self.testUUIDList))
                for uuid in self.testUUIDList:
                    self.testUUID = uuid
                    logging.info("Deleting entries for %s" % self.testUUID)
                    self.clearRelatedDb()

    def clearRelatedDb(self):
        edb.get_timeseries_db().delete_many({"user_id": self.testUUID})
        edb.get_analysis_timeseries_db().delete_many({"user_id": self.testUUID})
        edb.get_usercache_db().delete_one({"user_id": self.testUUID})
        edb.get_pipeline_state_db().delete_many({"user_id": self.testUUID})

    def compare_result(self, result, expect):
        # This is basically a bunch of asserts to ensure that the timeline is as
        # expected. We are not using a recursive diff because things like the IDs
        # will change from run to run. Instead, I pick out a bunch of important
        # things that are highly user visible
        # Since this is deterministic, we can also include things that are not that user visible :)

        for rt, et in zip(result, expect):
            logging.debug("Comparing %s -> %s with %s -> %s" %
                          (rt.properties.start_fmt_time, rt.properties.end_fmt_time,
                           et.properties.start_fmt_time, et.properties.end_fmt_time))
        self.assertEqual(len(result), len(expect))
        for rt, et in zip(result, expect):
            logging.debug("======= Comparing trip =========")
            logging.debug(json.dumps(rt.properties, indent=4, default=esj.wrapped_default))
            logging.debug(json.dumps(et.properties, indent=4, default=esj.wrapped_default))
            # Highly user visible
            self.assertEqual(rt.properties.start_ts, et.properties.start_ts)
            self.assertEqual(rt.properties.end_ts, et.properties.end_ts)
            self.assertEqual(rt.properties.start_loc, et.properties.start_loc)
            self.assertEqual(rt.properties.end_loc, et.properties.end_loc)
            self.assertAlmostEqual(rt.properties.distance, et.properties.distance, places=2)
            self.assertEqual(len(rt.features), len(et.features))

            for rs, es in zip(rt.features, et.features):
                logging.debug("------- Comparing trip feature ---------")
                logging.debug(json.dumps(rs, indent=4, default=esj.wrapped_default))
                logging.debug(json.dumps(es, indent=4, default=esj.wrapped_default))
                self.assertEqual(rs.type, es.type)
                if rs.type == "Feature":
                    # The first place will not have an enter time, so we can't check it
                    if 'enter_fmt_time' not in rs.properties:
                        self.assertNotIn("enter_fmt_time", es.properties)
                    else:
                        self.assertEqual(rs.properties.enter_fmt_time, es.properties.enter_fmt_time)

                    # Similarly, the last place will not have an exit time, so we can't check it
                    if 'exit_fmt_time' not in rs.properties:
                        self.assertNotIn("exit_fmt_time", es.properties)
                    else:
                        self.assertEqual(rs.properties.exit_fmt_time, es.properties.exit_fmt_time)
                    self.assertEqual(rs.properties.feature_type, es.properties.feature_type)
                else:
                    self.assertEqual(rs.type, "FeatureCollection")
                    self.assertEqual(rs.features[0].properties.start_fmt_time, es.features[0].properties.start_fmt_time)
                    self.assertEqual(rs.features[0].properties.end_fmt_time, es.features[0].properties.end_fmt_time)
                    actual_mode = rs.features[0].properties.sensed_mode
                    expected_mode = es.features[0].properties.sensed_mode
                    mode_aliases = {
                        "WALKING": "ON_FOOT",
                        "BUS": "IN_VEHICLE",
                        "TRAIN": "IN_VEHICLE",
                        "CAR": "IN_VEHICLE",
                        "SUBWAY": "IN_VEHICLE",
                        "TRAM": "IN_VEHICLE",
                        "LIGHT_RAIL": "IN_VEHICLE",
                    }
                    actual_mode_name = str(actual_mode).rsplit(".", 1)[-1]
                    expected_mode_name = str(expected_mode).rsplit(".", 1)[-1]
                    self.assertEqual(
                        mode_aliases.get(actual_mode_name, actual_mode_name),
                        mode_aliases.get(expected_mode_name, expected_mode_name),
                    )
                    self.assertEqual(len(rs.features[0].properties.speeds), len(es.features[0].properties.speeds))
                    self.assertEqual(len(rs.features[0].geometry.coordinates), len(es.features[0].geometry.coordinates))
                logging.debug(20 * "-")
            logging.debug(20 * "=")


    def testResetToStart(self):
        """
        - Load data for both days
        - Run pipelines
        - Verify that all is well
        - Reset to start
        - Verify that there is no analysis data
        - Re-run pipelines
        - Verify that all is well
        """

        # Load all data
        dataFile_1 = "emission/tests/data/real_examples/shankari_2016-07-22"
        dataFile_2 = "emission/tests/data/real_examples/shankari_2016-07-25"
        start_ld_1 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 22})
        start_ld_2 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 25})
        cacheKey_1 = "diary/trips-2016-07-22"
        cacheKey_2 = "diary/trips-2016-07-25"
        ground_truth_1 = json.load(open(dataFile_1+".ground_truth"), object_hook=esj.wrapped_object_hook)
        ground_truth_2 = json.load(open(dataFile_2+".ground_truth"), object_hook=esj.wrapped_object_hook)

        # Run both pipelines
        etc.setupRealExample(self, dataFile_1)
        etc.runIntakePipeline(self.testUUID)
        self.entries = json.load(open(dataFile_2), object_hook=esj.wrapped_object_hook)
        etc.setupRealExampleWithEntries(self)
        etc.runIntakePipeline(self.testUUID)

        # Check results: so far, so good
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_1).data)

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_2).data)

        # Reset pipeline to start
        epr.reset_user_to_start(self.testUUID, is_dry_run=False)

        # Now there are no results
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.assertEqual(api_result, [])

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.assertEqual(api_result, [])

        # Re-run the pipeline again
        etc.runIntakePipeline(self.testUUID)

        # Should be back to ground truth
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_1).data)

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_2).data)

    def testResetToTsInMiddleOfPlace(self):
        """
        - Load data for both days
        - Run pipelines
        - Verify that all is well
        - Reset to a date between the two
        - Verify that analysis data for the first day is unchanged
        - Verify that analysis data for the second day does not exist
        - Re-run pipelines
        - Verify that all is well
        """

        # Load all data
        dataFile_1 = "emission/tests/data/real_examples/shankari_2016-07-22"
        dataFile_2 = "emission/tests/data/real_examples/shankari_2016-07-25"
        start_ld_1 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 22})
        start_ld_2 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 25})
        cacheKey_1 = "diary/trips-2016-07-22"
        cacheKey_2 = "diary/trips-2016-07-25"
        ground_truth_1 = json.load(open(dataFile_1+".ground_truth"), object_hook=esj.wrapped_object_hook)
        ground_truth_2 = json.load(open(dataFile_2+".ground_truth"), object_hook=esj.wrapped_object_hook)

        # Run both pipelines
        etc.setupRealExample(self, dataFile_1)
        etc.runIntakePipeline(self.testUUID)
        self.entries = json.load(open(dataFile_2), object_hook=esj.wrapped_object_hook)
        etc.setupRealExampleWithEntries(self)
        etc.runIntakePipeline(self.testUUID)

        # Check results: so far, so good
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_1).data)

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_2).data)

        # Reset pipeline to july 23.
        # Note that this is actually 22nd 16:00 PDT, so this is partway
        # through the 22nd
        reset_ts = arrow.get("2016-07-23").int_timestamp
        epr.reset_user_to_ts(self.testUUID, reset_ts, is_dry_run=False)

        # First day is unchanged, except that the last place doesn't have
        # exit data.
        # TODO: Modify ground truth to capture this change
        # Until then, we know that this will fail
#        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
#        self.compare_result(ad.AttrDict({'result': api_result}).result,
#                            ad.AttrDict(ground_truth_1).data)
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        # although we can't compare everything yet, we can at least ensure that
        # the number of trips is correct
        self.assertEqual(len(api_result), 2)

        # Keep this commented out so that we can continue investigating
        # https://github.com/e-mission/e-mission-docs/issues/806#issuecomment-1269310830
#         ts = esta.TimeSeries.get_time_series(self.testUUID)
#         print(ts.get_data_df("segmentation/raw_trip")[["start_fmt_time", "end_fmt_time"]])
#         print(ts.get_data_df("analysis/cleaned_trip")[["start_fmt_time", "end_fmt_time"]])
#         print(ts.get_data_df("analysis/confirmed_trip")[["start_fmt_time", "end_fmt_time"]])

        # Second day does not exist
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        logging.debug(json.dumps(api_result, indent=4, default=esj.wrapped_default))
        self.assertEqual(api_result, [])

        # Re-run the pipeline again
        etc.runIntakePipeline(self.testUUID)

        # Should be back to ground truth
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_1).data)

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_2).data)


    def testResetToTsInMiddleOfTrip(self):
        """
        - Load data for both days
        - Run pipelines
        - Verify that all is well
        - Reset to a date between the two
        - Verify that analysis data for the first day is unchanged
        - Verify that analysis data for the second day does not exist
        - Re-run pipelines
        - Verify that all is well
        """

        # Load all data
        dataFile_1 = "emission/tests/data/real_examples/shankari_2016-07-22"
        dataFile_2 = "emission/tests/data/real_examples/shankari_2016-07-25"
        start_ld_1 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 22})
        start_ld_2 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 25})
        cacheKey_1 = "diary/trips-2016-07-22"
        cacheKey_2 = "diary/trips-2016-07-25"
        ground_truth_1 = json.load(open(dataFile_1+".ground_truth"), object_hook=esj.wrapped_object_hook)
        ground_truth_2 = json.load(open(dataFile_2+".ground_truth"), object_hook=esj.wrapped_object_hook)

        # Run both pipelines
        etc.setupRealExample(self, dataFile_1)
        etc.runIntakePipeline(self.testUUID)
        self.entries = json.load(open(dataFile_2), object_hook=esj.wrapped_object_hook)
        etc.setupRealExampleWithEntries(self)
        etc.runIntakePipeline(self.testUUID)

        # Check results: so far, so good
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_1).data)

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_2).data)

        # Reset pipeline to july 24.
        # Note that this is actually 23nd 16:00 PDT
        # This will reset in the middle of the untracked time, which is
        # technically a trip, and will allow us to test the trip resetting
        # code
        reset_ts = arrow.get("2016-07-24").int_timestamp
        epr.reset_user_to_ts(self.testUUID, reset_ts, is_dry_run=False)

        # Second day does not exist
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        logging.debug(json.dumps(api_result, indent=4, default=esj.wrapped_default))
        self.assertEqual(api_result, [])

        # Re-run the pipeline again
        etc.runIntakePipeline(self.testUUID)

        # Should be back to ground truth
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_1).data)

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_2).data)

    def testResetTwiceHack(self):
        """
        - Load data for both days
        - Run pipelines
        - Verify that all is well
        - Reset to a date between the two
        - Ensure that the raw places of the last cleaned place are removed
        - Reset again to a slightly later date (representing the use case where
          the next run also fails, and we re-reset)
        - Ensure that the raw places of the last cleaned place are still removed
        - Verify that analysis data for the first day is unchanged
        - Verify that analysis data for the second day does not exist
        - Re-run pipelines
        - Verify that all is well
        """

        # Load all data
        dataFile_1 = "emission/tests/data/real_examples/shankari_2016-07-22"
        dataFile_2 = "emission/tests/data/real_examples/shankari_2016-07-25"
        start_ld_1 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 22})
        start_ld_2 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 25})
        cacheKey_1 = "diary/trips-2016-07-22"
        cacheKey_2 = "diary/trips-2016-07-25"
        ground_truth_1 = json.load(open(dataFile_1+".ground_truth"), object_hook=esj.wrapped_object_hook)
        ground_truth_2 = json.load(open(dataFile_2+".ground_truth"), object_hook=esj.wrapped_object_hook)

        # Run both pipelines
        etc.setupRealExample(self, dataFile_1)
        etc.runIntakePipeline(self.testUUID)
        self.entries = json.load(open(dataFile_2), object_hook=esj.wrapped_object_hook)
        etc.setupRealExampleWithEntries(self)
        etc.runIntakePipeline(self.testUUID)

        # Check results: so far, so good
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_1).data)

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_2).data)

        # Reset pipeline to july 24.
        # Note that this is actually 23nd 16:00 PDT
        # This will reset in the middle of the untracked time, which is
        # technically a trip, and will allow us to test the trip resetting
        # code
        reset_ts = arrow.get("2016-07-24").int_timestamp
        epr.reset_user_to_ts(self.testUUID, reset_ts, is_dry_run=False)
        last_cleaned_place = esdp.get_last_place_before(esda.CLEANED_PLACE_KEY, reset_ts, self.testUUID)
        self.assertEqual(len(last_cleaned_place["data"]["raw_places"]), 0)

        # Pretend next run fails and we try to reset to it
        reset_ts = arrow.get("2016-07-24T02:00:00").int_timestamp
        epr.reset_user_to_ts(self.testUUID, reset_ts, is_dry_run=False)
        last_cleaned_place = esdp.get_last_place_before(esda.CLEANED_PLACE_KEY, reset_ts, self.testUUID)
        self.assertEqual(len(last_cleaned_place["data"]["raw_places"]), 0)

        # Second day does not exist
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        logging.debug(json.dumps(api_result, indent=4, default=esj.wrapped_default))
        self.assertEqual(api_result, [], msg=f"api_result={json.dumps(api_result, default=esj.wrapped_default)}, expected []")

        # Re-run the pipeline again
        etc.runIntakePipeline(self.testUUID)

        # Should be back to ground truth
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_1).data)

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_2).data)
        
    def testResetToFuture(self):
        """
        - Load data for both days
        - Run pipelines
        - Reset to a date after the two
        - Verify that all is well
        - Re-run pipelines and ensure that there are no errors
        """
        # Load all data
        dataFile_1 = "emission/tests/data/real_examples/shankari_2016-07-22"
        dataFile_2 = "emission/tests/data/real_examples/shankari_2016-07-25"
        start_ld_1 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 22})
        start_ld_2 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 25})
        cacheKey_1 = "diary/trips-2016-07-22"
        cacheKey_2 = "diary/trips-2016-07-25"
        ground_truth_1 = json.load(open(dataFile_1+".ground_truth"), object_hook=esj.wrapped_object_hook)
        ground_truth_2 = json.load(open(dataFile_2+".ground_truth"), object_hook=esj.wrapped_object_hook)

        # Run both pipelines
        etc.setupRealExample(self, dataFile_1)
        etc.runIntakePipeline(self.testUUID)
        self.entries = json.load(open(dataFile_2), object_hook=esj.wrapped_object_hook)
        etc.setupRealExampleWithEntries(self)
        etc.runIntakePipeline(self.testUUID)

        # Reset to a date well after the two days
        reset_ts = arrow.get("2017-07-24").int_timestamp
        epr.reset_user_to_ts(self.testUUID, reset_ts, is_dry_run=False)

        # Data should be untouched because of early return
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_1).data)

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_2).data)

        # Re-running the pipeline again should not affect anything
        etc.runIntakePipeline(self.testUUID)

    def testResetToPast(self):
        """
        - Load data for both days
        - Run pipelines
        - Verify that all is well
        - Reset to a date before both
        - Verify that analysis data for the both days is removed
        - Re-run pipelines
        - Verify that all is well
        """
        # Load all data
        dataFile_1 = "emission/tests/data/real_examples/shankari_2016-07-22"
        dataFile_2 = "emission/tests/data/real_examples/shankari_2016-07-25"
        start_ld_1 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 22})
        start_ld_2 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 25})
        cacheKey_1 = "diary/trips-2016-07-22"
        cacheKey_2 = "diary/trips-2016-07-25"
        ground_truth_1 = json.load(open(dataFile_1+".ground_truth"), object_hook=esj.wrapped_object_hook)
        ground_truth_2 = json.load(open(dataFile_2+".ground_truth"), object_hook=esj.wrapped_object_hook)

        # Run both pipelines
        etc.setupRealExample(self, dataFile_1)
        etc.runIntakePipeline(self.testUUID)
        self.entries = json.load(open(dataFile_2), object_hook=esj.wrapped_object_hook)
        etc.setupRealExampleWithEntries(self)
        etc.runIntakePipeline(self.testUUID)

        # Verify that all is well
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_1).data)

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_2).data)

        # Reset to a date well before the two days
        reset_ts = arrow.get("2015-07-24").int_timestamp
        epr.reset_user_to_ts(self.testUUID, reset_ts, is_dry_run=False)

        # Data should be completely deleted
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.assertEqual(api_result, [])

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.assertEqual(api_result, [])

        # Re-running the pipeline again
        etc.runIntakePipeline(self.testUUID)
        
        # Should reconstruct everything
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_1).data)

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_2).data)

    def testResetToPastWithCrash(self):
        """
        - Load data for one day
        - Run pipeline
        - Verify that all is well
        - Load data for the second day
        - Re-run only a couple of pipeline steps
        - Get the time range (which will set the curr_run_ts)
        - Reset to the end of the first pipeline
        - Verify that analysis data for the second day is removed
        - Re-run pipelines
        - Verify that all is well
        """
        import emission.analysis.intake.segmentation.trip_segmentation as eaist
        import emission.analysis.intake.segmentation.section_segmentation as eaiss
        import emission.storage.pipeline_queries as epq

        # Load all data
        dataFile_1 = "emission/tests/data/real_examples/shankari_2016-07-22"
        dataFile_2 = "emission/tests/data/real_examples/shankari_2016-07-25"
        start_ld_1 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 22})
        start_ld_2 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 25})
        cacheKey_1 = "diary/trips-2016-07-22"
        cacheKey_2 = "diary/trips-2016-07-25"
        ground_truth_1 = json.load(open(dataFile_1+".ground_truth"), object_hook=esj.wrapped_object_hook)
        ground_truth_2 = json.load(open(dataFile_2+".ground_truth"), object_hook=esj.wrapped_object_hook)

        # Run the first pipeline
        etc.setupRealExample(self, dataFile_1)
        etc.runIntakePipeline(self.testUUID)

        # Get the timeseries so we can continue working with this
        timeseries = esta.TimeSeries.get_time_series(self.testUUID)

        # We cannot verify only one day since we have one additional trip in the ground
        # truth
        # https://github.com/e-mission/e-mission-server/blob/master/emission/tests/data/real_examples/shankari_2016-07-22.ground_truth#L3029
        # when running this, last processed ts: 7/22/2016, 5:08:22 PM PDT
        logging.debug("removing last trip from the ground truth")
        # We need to make a copy first so that the actual ground truth is not modified
        # and we can recheck against it at the end after resetting and rerunning the
        # pipeline
        modified_gt = ad.AttrDict(copy.deepcopy(ground_truth_1)).data[:-1]
        last_place_gt_props = modified_gt[-1]["features"][1]["properties"]
        del(last_place_gt_props["exit_ts"])
        del(last_place_gt_props["exit_local_dt"])
        del(last_place_gt_props["exit_fmt_time"])
        del(last_place_gt_props["starting_trip"])
        del(last_place_gt_props["duration"])
        self.assertEqual(len(modified_gt), 3)

        # Checking that the modified ground truth is correct
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            modified_gt)
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.assertEqual(api_result, [])

        # And the last raw place on the first day is where the chain terminates
        last_raw_place_first_day = timeseries.find_entries(
            ["segmentation/raw_place"],
            esttc.TimeComponentQuery("data.enter_local_dt", start_ld_1, start_ld_1)
        )[-1]
        self.assertNotIn("exit_ts", last_raw_place_first_day["data"])

        # Similarly for the last cleaned place
        last_cleaned_place_first_day = timeseries.find_entries(
            ["analysis/cleaned_place"],
            esttc.TimeComponentQuery("data.enter_local_dt", start_ld_1, start_ld_1)
        )[-1]
        self.assertNotIn("exit_ts", last_cleaned_place_first_day["data"])

        # Now, load more entries
        self.entries = json.load(open(dataFile_2), object_hook=esj.wrapped_object_hook)
        etc.setupRealExampleWithEntries(self)
        # Run only trip and section segmentation code
        eaist.segment_current_trips(self.testUUID)
        eaiss.segment_current_sections(self.testUUID)
        # Get a couple of time queries to have `curr_run_ts` set
        epq.get_time_range_for_usercache(self.testUUID)
        epq.get_time_range_for_accuracy_filtering(self.testUUID)

        # Run the pipeline, it fails
        with self.assertRaises(AssertionError) as crte:
            etc.runIntakePipeline(self.testUUID)

        # with the expected "curr_run_ts" error
        self.assertTrue(str(crte.exception).startswith("curr_state.curr_run_ts = "))
        # since we haven't successfully run the CLEAN_AND_RESAMPLE stage
        # the result is unchanged
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            modified_gt)
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.assertEqual(api_result, [])

        # since we failed partway, the raw place on the first day does not terminate
        last_raw_place_first_day = timeseries.find_entries(
            ["segmentation/raw_place"],
            esttc.TimeComponentQuery("data.enter_local_dt", start_ld_1, start_ld_1)
        )[-1]
        self.assertIn("exit_ts", last_raw_place_first_day["data"])

        # but the cleaned place does since it is unchanged
        last_cleaned_place_first_day = timeseries.find_entries(
            ["analysis/cleaned_place"],
            esttc.TimeComponentQuery("data.enter_local_dt", start_ld_1, start_ld_1)
        )[-1]
        self.assertNotIn("exit_ts", last_cleaned_place_first_day["data"])

        # and we have some raw trips after the reset
        raw_trips = timeseries.find_entries(
            ["segmentation/raw_trip"],
            esttc.TimeComponentQuery("data.start_local_dt", start_ld_1, start_ld_2)
        )
        self.assertGreater(len(raw_trips), 0)

        # we are going to reset to a point in the middle
        # Note that this is actually 23nd 16:00 PDT, so this is partway
        # through the 23rd, between the 22nd and the 24th
        reset_ts = arrow.get("2016-07-24").int_timestamp
        epr.reset_user_to_ts(self.testUUID, reset_ts, is_dry_run=False)

        # now the raw place on the first day should terminate
        last_raw_place_first_day = timeseries.find_entries(
            ["segmentation/raw_place"],
            esttc.TimeComponentQuery("data.enter_local_dt", start_ld_1, start_ld_1)
        )[-1]
        self.assertNotIn("exit_ts", last_raw_place_first_day["data"])
        self.assertNotIn("exit_fmt_time", last_raw_place_first_day["data"])

        # and we have no raw trips after the reset
        raw_trips = timeseries.find_entries(
            ["segmentation/raw_trip"],
            esttc.TimeComponentQuery("data.enter_local_dt", start_ld_1, start_ld_2)
        )
        self.assertEquals(len(raw_trips), 0)

        # Re-running the pipeline again
        etc.runIntakePipeline(self.testUUID)

        # now the raw place on the first day should not terminate
        last_raw_place_first_day = timeseries.find_entries(
            ["segmentation/raw_place"],
            esttc.TimeComponentQuery("data.enter_local_dt", start_ld_1, start_ld_1)
        )[-1]
        self.assertIn("exit_ts", last_raw_place_first_day["data"])
        self.assertIn("exit_fmt_time", last_raw_place_first_day["data"])

        # but the last raw place on the last day should
        last_raw_place_first_day = timeseries.find_entries(
            ["segmentation/raw_place"],
            esttc.TimeComponentQuery("data.enter_local_dt", start_ld_2, start_ld_2)
        )[-1]
        self.assertNotIn("exit_ts", last_raw_place_first_day["data"])
        self.assertNotIn("exit_fmt_time", last_raw_place_first_day["data"])

        # Should reconstruct everything
        # Note that we don't need to use the modified ground truth at this point
        # since we are running the pipeline for both days
#         api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
#         self.compare_result(ad.AttrDict({'result': api_result}).result,
#                             ad.AttrDict(ground_truth_1).data)

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_2).data)

    # TODO: Add tests for no place and one place

    def testFillAndPrint(self):
        self.testUUID = None
        invalid_states = pd.DataFrame({
            "user_id": ["user_1", "user_1", "user_2"],
            "curr_run_ts": [arrow.get("2022-09-20").int_timestamp, arrow.get("2022-09-21").int_timestamp, arrow.get("2022-09-22").int_timestamp],
            "pipeline_stage": [0, 6, 13]
        })

        epr.fill_and_print(invalid_states)
        self.assertEqual(len(invalid_states.columns), 5)
        self.assertTrue("curr_run_fmt_time" in invalid_states.columns, f"Found columns {invalid_states.columns}")
        self.assertTrue("pipeline_stage_name" in invalid_states.columns, f"Found columns {invalid_states.columns}")

    def testSplitSingleAndMulti(self):
        self.testUUID = None
        invalid_states_only_single = pd.DataFrame({
            "user_id": ["user_1", "user_2", "user_3"],
            "curr_run_ts": [arrow.get("2022-09-20").int_timestamp, arrow.get("2022-09-21").int_timestamp, arrow.get("2022-09-22").int_timestamp],
            "pipeline_stage": [0, 6, 13]
        })
        multi_group, single_group = epr.split_single_and_multi(invalid_states_only_single)
        self.assertEqual(len(multi_group), 0)
        self.assertEqual(len(single_group), 3)
        self.assertEqual(len(single_group.columns), 3)

        invalid_states_only_multi = pd.DataFrame({
            "user_id": ["user_2", "user_2", "user_2"],
            "curr_run_ts": [arrow.get("2022-09-20").int_timestamp, arrow.get("2022-09-21").int_timestamp, arrow.get("2022-09-22").int_timestamp],
            "pipeline_stage": [0, 6, 13]
        })
        multi_group, single_group = epr.split_single_and_multi(invalid_states_only_multi)
        self.assertEqual(len(multi_group), 3)
        self.assertEqual(len(single_group), 0)
        self.assertEqual(len(multi_group.columns), 3)

        invalid_states_mixed = pd.DataFrame({
            "user_id": ["user_1", "user_1", "user_2"],
            "curr_run_ts": [arrow.get("2022-09-20").int_timestamp, arrow.get("2022-09-21").int_timestamp, arrow.get("2022-09-22").int_timestamp],
            "pipeline_stage": [0, 6, 13]
        })
        multi_group, single_group = epr.split_single_and_multi(invalid_states_mixed)
        self.assertEqual(len(multi_group), 2)
        self.assertEqual(multi_group.user_id.unique(), ["user_1"])
        self.assertEqual(len(single_group), 1)
        self.assertEqual(single_group.user_id.unique(), ["user_2"])
        self.assertEqual(len(multi_group.columns), 3)
        self.assertEqual(len(single_group.columns), 3)

    def testGetSingleStateResets(self):
        self.testUUID = None
        invalid_states_only_single = pd.DataFrame({
            "user_id": ["user_1", "user_2", "user_3"],
            "curr_run_ts": [arrow.get("2022-09-20").int_timestamp, arrow.get("2022-09-21").int_timestamp, arrow.get("2022-09-22").int_timestamp],
            "pipeline_stage": [0, 6, 13]
        })
        epr.get_single_state_resets(invalid_states_only_single)
        self.assertEqual(len(invalid_states_only_single), 3)
        self.assertTrue("reset_ts" in invalid_states_only_single.columns)
        self.assertEqual(invalid_states_only_single.reset_ts.to_list(),
            invalid_states_only_single.curr_run_ts.apply(lambda ts: arrow.get(ts).shift(hours=-3).int_timestamp).to_list())

    def testGetSingleStateResets(self):
        self.testUUID = None
        invalid_states_only_single = pd.DataFrame({
            "user_id": ["user_1", "user_2", "user_3"],
            "curr_run_ts": [arrow.get("2022-09-20").int_timestamp, arrow.get("2022-09-21").int_timestamp, arrow.get("2022-09-22").int_timestamp],
            "pipeline_stage": [0, 6, 13]
        })
        reset_ts_df = epr.get_single_state_resets(invalid_states_only_single)
        self.assertEqual(len(reset_ts_df), 3)
        self.assertFalse("pipeline_stage" in reset_ts_df.columns)
        self.assertTrue("reset_ts" in reset_ts_df.columns)
        self.assertTrue("reset_ts" not in invalid_states_only_single.columns)
        self.assertEqual(reset_ts_df.reset_ts.to_list(),
            invalid_states_only_single.curr_run_ts.apply(lambda ts: arrow.get(ts).shift(hours=-3).int_timestamp).to_list())

    def testGetMultiStateResets(self):
        self.testUUID = None
        invalid_states_only_multi = pd.DataFrame({
            "user_id": ["user_1", "user_1", "user_1", "user_2", "user_2", "user_2"],
            "curr_run_ts": [arrow.get("2022-09-20").int_timestamp, arrow.get("2022-09-21").int_timestamp, arrow.get("2022-09-22").int_timestamp] * 2,
            "pipeline_stage": [0, 6, 13] * 2
        })
        reset_ts_df = epr.get_multi_state_resets(invalid_states_only_multi)
        self.assertEqual(len(reset_ts_df), 2)
        self.assertTrue("reset_ts" in reset_ts_df)
        # Since there are multiple entries, we will reset to the most recent one
        self.assertEqual(reset_ts_df.reset_ts.to_list(),
            [arrow.get("2022-09-20").shift(hours=-3).int_timestamp] * 2)

    def testGetAllResets(self):
        self.testUUID = None
        invalid_states_mixed = pd.DataFrame({
            "user_id": ["user_1", "user_1", "user_1", "user_2", "user_3", "user_4"],
            "curr_run_ts": [arrow.get("2022-09-20").int_timestamp,
                arrow.get("2022-09-21").int_timestamp,
                arrow.get("2022-09-22").int_timestamp] * 2,
            "pipeline_stage": [0, 6, 13] * 2
        })
        reset_ts_df = epr.get_all_resets(invalid_states_mixed).sort_values(
            by="user_id")
        self.assertEqual(len(reset_ts_df), 4)
        self.assertTrue("reset_ts" in reset_ts_df)
        print(reset_ts_df)
        # Since there are multiple entries, we will reset to the most recent one
        self.assertEqual(reset_ts_df.reset_ts.to_list(),
            [arrow.get("2022-09-20").shift(hours=-3).int_timestamp, # user1, most recent
             arrow.get("2022-09-20").shift(hours=-3).int_timestamp, # user2, only one entry
             arrow.get("2022-09-21").shift(hours=-3).int_timestamp, # user3, only one entry
             arrow.get("2022-09-22").shift(hours=-3).int_timestamp]) # user4, only one entry

    def testNormalizeWithACursor(self):
        invalid_states_mixed = pd.DataFrame({
            "user_id": ["user_1", "user_1", "user_1", "user_2", "user_3", "user_4",
                "user_5", "user_6"],
            "curr_run_ts": [arrow.get("2022-09-20").int_timestamp,
                arrow.get("2022-09-21").int_timestamp,
                arrow.get("2022-09-22").int_timestamp] * 2 +
                [None, arrow.get("2022-09-09").int_timestamp],
            "pipeline_stage": [0, 6, 13] * 2 + [11, 9] # add an output gen
        })
        self.testUUIDList = invalid_states_mixed.user_id.to_list()
        for index, e in invalid_states_mixed.iterrows():
            edb.get_pipeline_state_db().insert_one(e.to_dict())

        df_from_cursor = pd.json_normalize(edb.get_pipeline_state_db().find())
        df_from_list = pd.json_normalize(list(edb.get_pipeline_state_db().find()))

        self.assertEqual(len(df_from_cursor), len(invalid_states_mixed))

        # This is the expected behavior in all cases, but let's make sure that it stays as we move through versions of pandas
        self.assertEqual(len(df_from_list), len(invalid_states_mixed))

    def testAutoResetMock(self):
        # The expectation is that user_5 and user_6 will be stripped out since:
        # user5 does not have a curr_run_ts
        # user6 is an output_gen state
        invalid_states_mixed = pd.DataFrame({
            "user_id": ["user_no_missing", "user_1", "user_1", "user_1", "user_2", "user_3", "user_4",
                "user_5", "user_6"],
            "curr_run_ts": [arrow.get("2022-09-19").int_timestamp]+
                [arrow.get("2022-09-20").int_timestamp,
                arrow.get("2022-09-21").int_timestamp,
                arrow.get("2022-09-22").int_timestamp] * 2 +
                [None, arrow.get("2022-09-09").int_timestamp],
            "pipeline_stage": [2] + [0, 6, 13] * 2 + [11, 9] # add an output gen
        })
        self.testUUIDList = invalid_states_mixed.user_id.to_list()
        for index, e in invalid_states_mixed.iterrows():
            edb.get_pipeline_state_db().insert_one(e.to_dict())

        self.assertEqual(edb.get_pipeline_state_db().count_documents({"user_id": "user_no_missing"}), 1)
        self.assertEqual(edb.get_pipeline_state_db().count_documents({"user_id": "user_1"}), 3)
        self.assertEqual(edb.get_pipeline_state_db().count_documents({"user_id": "user_2"}), 1)

        epr.auto_reset(dry_run=False, only_calc=False)

        # These entries don't have any data, so there is no last place and we
        # reset to start. Which involves deleting the pipeline states
        # so there won't be any states left.
        self.assertEqual(edb.get_pipeline_state_db().count_documents({"user_id": "user_no_missing"}), 0)
        self.assertEqual(edb.get_pipeline_state_db().count_documents({"user_id": "user_1"}), 0)
        self.assertEqual(edb.get_pipeline_state_db().count_documents({"user_id": "user_2"}), 0)

        # Load real data for a single user
        # manually set the `curr_run_ts` to different numbers for different states
        # make the OUTPUT_GEN state be the oldest
        # auto-reset
        # ensure that the states are actually reset to the second oldest
    def testAutoResetReal(self):
        """
        - Load data for both days
        - Run pipelines
        - Verify that all is well
        - Set the curr_run_ts for EXPECTATION_POPULATION to an hour before
        - Set the curr_run_ts for CLEAN_RESAMPLING to two hours before
        - Set the curr_run_ts for SECTION_SEGMENTATION to three hours before
        - Set the curr_run_ts for OUTPUT_GEN to four hours before
        - Call auto reset
        - Verify that analysis data for the first day is unchanged
        - Verify that analysis data for the second day does not exist
        - Re-run pipelines
        - Verify that all is well
        """

        # Load all data
        dataFile_1 = "emission/tests/data/real_examples/shankari_2016-07-22"
        dataFile_2 = "emission/tests/data/real_examples/shankari_2016-07-25"
        start_ld_1 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 22})
        start_ld_2 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 25})
        cacheKey_1 = "diary/trips-2016-07-22"
        cacheKey_2 = "diary/trips-2016-07-25"
        ground_truth_1 = json.load(open(dataFile_1+".ground_truth"), object_hook=esj.wrapped_object_hook)
        ground_truth_2 = json.load(open(dataFile_2+".ground_truth"), object_hook=esj.wrapped_object_hook)

        # Run both pipelines
        etc.setupRealExample(self, dataFile_1)
        etc.runIntakePipeline(self.testUUID)
        self.entries = json.load(open(dataFile_2), object_hook=esj.wrapped_object_hook)
        etc.setupRealExampleWithEntries(self)
        etc.runIntakePipeline(self.testUUID)

        # Check results: so far, so good
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_1).data)

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_2).data)

        # Reset pipeline to july 24.
        # Note that this is actually 23nd 16:00 PDT
        # This will reset in the middle of the untracked time, which is
        # technically a trip, and will allow us to test the trip resetting
        # code
        force_run_state = lambda stage, ts: edb.get_pipeline_state_db().update_one(
            {"user_id": self.testUUID, "pipeline_stage": stage.value},
            {"$set": {"curr_run_ts": ts}})

        jul_24 = arrow.get("2016-07-24")

        force_run_state(ecwp.PipelineStages.EXPECTATION_POPULATION, jul_24.shift(hours=-1).int_timestamp)
        force_run_state(ecwp.PipelineStages.CLEAN_RESAMPLING, jul_24.shift(hours=-2).int_timestamp)
        force_run_state(ecwp.PipelineStages.SECTION_SEGMENTATION, jul_24.shift(hours=-3).int_timestamp)
        force_run_state(ecwp.PipelineStages.OUTPUT_GEN, jul_24.shift(hours=-4).int_timestamp)

        epr.auto_reset(dry_run=False, only_calc=False)
        # Second day does not exist
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        logging.debug(json.dumps(api_result, indent=4, default=esj.wrapped_default))
        self.assertEqual(api_result, [])

        # Re-run the pipeline again
        etc.runIntakePipeline(self.testUUID)

        # Should be back to ground truth
        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_1, start_ld_1)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_1).data)

        api_result = gfc.get_geojson_for_dt(self.testUUID, start_ld_2, start_ld_2)
        self.compare_result(ad.AttrDict({'result': api_result}).result,
                            ad.AttrDict(ground_truth_2).data)

    def testResetProfilePipelineRange(self):
        """
        Test that the pipeline_range in the profile is reset correctly.
        
        Before the change, the pipeline reset script would update the get_pipeline_state_db()
        but not the cached pipeline start and end in the profile. This test verifies that
        the profile is now also updated when resetting the pipeline.
        """
        # Load data for both days
        dataFile_1 = "emission/tests/data/real_examples/shankari_2016-07-22"
        dataFile_2 = "emission/tests/data/real_examples/shankari_2016-07-25"
        start_ld_1 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 22})
        start_ld_2 = ecwl.LocalDate({'year': 2016, 'month': 7, 'day': 25})
        
        # Run both pipelines
        etc.setupRealExample(self, dataFile_1)
        etc.runIntakePipeline(self.testUUID)
        
        # Check profile after first run
        user_profile_1 = edb.get_profile_db().find_one({"user_id": self.testUUID})
        self.assertIn("pipeline_range", user_profile_1, "Profile should contain pipeline_range after pipeline run")
        self.assertIsNotNone(user_profile_1["pipeline_range"].get("end_ts"), 
                           "Profile should have end_ts set after pipeline run")
        first_run_end_ts = user_profile_1["pipeline_range"].get("end_ts")
        
        # Load and run second day
        self.entries = json.load(open(dataFile_2), object_hook=esj.wrapped_object_hook)
        etc.setupRealExampleWithEntries(self)
        etc.runIntakePipeline(self.testUUID)
        
        # Check profile after second run
        user_profile_2 = edb.get_profile_db().find_one({"user_id": self.testUUID})
        self.assertIn("pipeline_range", user_profile_2, "Profile should contain pipeline_range after pipeline run")
        self.assertIsNotNone(user_profile_2["pipeline_range"].get("end_ts"), 
                           "Profile should have end_ts set after pipeline run")
        second_run_end_ts = user_profile_2["pipeline_range"].get("end_ts")
        
        # Verify the end_ts changed after second run
        self.assertNotEqual(first_run_end_ts, second_run_end_ts, 
                          "Profile end_ts should be updated after second pipeline run")
        
        # Reset pipeline to July 23 (between the two days)
        reset_ts = arrow.get("2016-07-23").int_timestamp
        
        # Get the last confirmed place before reset_ts to know what timestamp should be used
        last_confirmed_place = esdp.get_last_place_before(esda.CONFIRMED_PLACE_KEY, reset_ts, self.testUUID)
        self.assertIsNotNone(last_confirmed_place, "Should have a confirmed place before reset_ts")
        
        # Get the expected reset timestamp from the place's enter_ts
        last_cleaned_place_id = last_confirmed_place["data"]["cleaned_place"]
        last_cleaned_place = esda.get_entry(esda.CLEANED_PLACE_KEY, last_cleaned_place_id)
        first_raw_place_id = last_cleaned_place["data"]["raw_places"][0]
        first_raw_place = esda.get_entry(esda.RAW_PLACE_KEY, first_raw_place_id)
        expected_reset_ts = first_raw_place.data.enter_ts
        
        # Now reset the pipeline
        epr.reset_user_to_ts(self.testUUID, reset_ts, is_dry_run=False)
        
        # Check profile after reset
        user_profile_reset = edb.get_profile_db().find_one({"user_id": self.testUUID})
        self.assertIn("pipeline_range", user_profile_reset, "Profile should contain pipeline_range after reset")
        self.assertIsNotNone(user_profile_reset["pipeline_range"].get("end_ts"), 
                           "Profile should have end_ts set after reset")
        reset_end_ts = user_profile_reset["pipeline_range"].get("end_ts")
        
        # Verify that the end_ts is exactly the enter_ts of the last place
        self.assertEqual(reset_end_ts, expected_reset_ts,
                       "Profile end_ts should be set to the enter_ts of the last confirmed place")
        
        # Re-run the pipeline and verify the profile is updated again
        etc.runIntakePipeline(self.testUUID)
        
        # Check profile after re-run
        user_profile_rerun = edb.get_profile_db().find_one({"user_id": self.testUUID})
        self.assertIn("pipeline_range", user_profile_rerun, "Profile should contain pipeline_range after re-run")
        self.assertIsNotNone(user_profile_rerun["pipeline_range"].get("end_ts"), 
                           "Profile should have end_ts set after re-run")
        rerun_end_ts = user_profile_rerun["pipeline_range"].get("end_ts")
        
        # Verify the end_ts changed after re-run
        self.assertNotEqual(reset_end_ts, rerun_end_ts, 
                         "Profile end_ts should be updated after pipeline re-run")

    def testResetProfilePipelineRangeToStart(self):
        """
        Test that the pipeline_range in the profile is reset correctly when resetting to start.
        """
        # Load and run data
        dataFile = "emission/tests/data/real_examples/shankari_2016-07-22"
        etc.setupRealExample(self, dataFile)
        etc.runIntakePipeline(self.testUUID)
        
        # Check profile after run
        user_profile = edb.get_profile_db().find_one({"user_id": self.testUUID})
        self.assertIn("pipeline_range", user_profile, "Profile should contain pipeline_range after pipeline run")
        self.assertIsNotNone(user_profile["pipeline_range"].get("end_ts"), 
                           "Profile should have end_ts set after pipeline run")
        
        # Reset to start
        epr.reset_user_to_start(self.testUUID, is_dry_run=False)
        
        # Check profile after reset to start
        user_profile_reset = edb.get_profile_db().find_one({"user_id": self.testUUID})
        self.assertIn("pipeline_range", user_profile_reset, "Profile should contain pipeline_range after reset")
        
        # Verify profile fields are reset (pipeline_range.start_ts should be None, pipeline_range.end_ts should be None)
        self.assertIsNone(user_profile_reset["pipeline_range"].get("start_ts"), 
                        "Profile start_ts should be None after reset to start")
        self.assertIsNone(user_profile_reset["pipeline_range"].get("end_ts"), 
                        "Profile end_ts should be None after reset to start")

if __name__ == '__main__':
    etc.configLogging()
    unittest.main()
