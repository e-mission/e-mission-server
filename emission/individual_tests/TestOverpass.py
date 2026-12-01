from builtins import *
import unittest
import re
import json
import os
import time
import requests
import emission.net.ext_service.transit_matching.match_stops as enetm
import logging

#Set up query
GEOFABRIK_OVERPASS_KEY = os.environ.get("GEOFABRIK_OVERPASS_KEY")

#Sample loc1 = NLR East Gate
loc1 = {'coordinates': [-105.16844103184974, 39.740428870224605]}
#Sample loc2 = Denver Union Station
loc2 = {'coordinates': [-105.00083982302972, 39.753710532185025]}
#Sample loc3 = Grand Junction Train Station, CO
loc3 = {'coordinates': [-108.57055213129632, 39.06472424640481]}

class OverpassTest(unittest.TestCase):
    def setUp(self):
        # Un-comment the two lines below to print debug logs.
        # loglevel = logging.DEBUG
        # logging.basicConfig(level=loglevel)
        sample_data = '[out:json][bbox];way[amenity=parking];out;&bbox=-122.1111238,37.4142118,-122.1055791,37.4187945'
        call_base = 'api/interpreter?data='
        self.public_url_base = 'https://lz4.overpass-api.de/'+ call_base + sample_data
        self.gfbk_url_base = 'https://overpass.geofabrik.de/' + GEOFABRIK_OVERPASS_KEY + '/' + call_base + sample_data

    def test_overpass(self):
        r_gfbk = requests.get(self.gfbk_url_base)
        r_public = requests.get(self.public_url_base)

        if r_gfbk.status_code == 200 and r_public.status_code == 200:
            print("requests successful!")
            r_gfbk_len, r_public_len = len(r_gfbk.json()), len(r_public.json())
            self.assertEqual(r_gfbk_len, r_public_len)
        else:
            print("status_gfbk", r_gfbk.status_code, type(r_gfbk.status_code), "status_public", r_public.status_code)

    #Test utilizes the functions get_stops_near, get_public_transit_stops, and make_request_and_catch.  
    def test_get_stops_near(self):
        actual_result = enetm.get_stops_near(loc1, 150.0, 1466510400)[0]['routes'][0]['tags']
        print(f"Received result {actual_result}")
        # This will probably fail once the name changes in OSM, but RTD hasn't even changed the name of the stop yet so it may be a while
        # I say let's just let that happen - it's proof that the tests are working!
        # tests failed! OSM was finally updated! Fixing...
        expected_result = {'description': 'RTD Route 125: Red Rocks College','from': 'National Renewable Energy Lab', 'name': 'Red Rocks College', 'network': 'RTD', 'network:wikidata': 'Q7309183', 'network:wikipedia': 'en:Regional Transportation District', 'operator:short': 'RTD', 'operator': 'Regional Transportation District', 'public_transport:version': '1', 'ref': '125', 'route': 'bus', 'to': 'Red Rocks College', 'type': 'route'}
        self.assertEqual(expected_result, actual_result)
   
    #Get_stops_near generates two stops from the given coordinates.
    # Get_predicted_transit_mode finds a common route between them (train).
    def test_get_predicted_transit_mode(self):
        stop1 = enetm.get_stops_near(loc2, 400.0, 1466510400)
        stop2 = enetm.get_stops_near(loc3, 400.0, 1466510400)
        actual_result = enetm.get_predicted_transit_mode(stop1, stop2)
        expected_result = ['train', 'train']
        self.assertEqual(actual_result, expected_result)

    def test_rate_limit_response_format(self):
        status_url = "https://lz4.overpass-api.de/api/status"
        headers = {
            'Accept': 'application/json',
            'Content-Type': 'text/plain',
            'User-Agent': 'PAWS (nlr.gov)',  
            'Referer': 'http://nlr.gov/openpath' 
        }
        max_retries = 20
        for retry_count in range(max_retries + 1):
            print(f"About to make retry call {retry_count} to URL {status_url=}")
            status = requests.get(status_url, headers=headers)
            if status.status_code != 502:
                break
            if retry_count == max_retries:
                self.fail(f"Still receiving HTTP 502 after {max_retries} retries: {status.text}")
            sleep_secs = 30 ** retry_count
            print(f"About to sleep for {sleep_secs} seconds due to HTTP 502, attempt {retry_count}")
            time.sleep(sleep_secs)

        self.assertNotEqual(status.status_code, 406, status.text)
        self.assertEqual(status.status_code, 200, status.text)
        slots_match = re.search(r"(?m)^[ \t]*(\d+)[ \t]+slots? available now\b", status.text)
        print(f"From status response {status.text}, we get {slots_match=}")
        self.assertIsNotNone(slots_match, status.text)

        request_count = int(slots_match.group(1)) + 5
        print(f"That maps to {request_count=}")

        query = '[out:json][timeout:15][date:"2016-06-21T12:00:00Z"];node(39.740,-105.169,39.741,-105.168);out;'

        def request_once(request_index):
            response = requests.post(
                enetm.url + "api/interpreter", data=query, timeout=30)
            print(f"For call {request_index}, response = {response.text[:100]}...")
            return response

        responses = list(map(request_once, range(request_count)))

        for i, response in enumerate(responses):
            print(f"Response {i}: {response.text[:100]}...")
            # self.assertIn(response.status_code, (200, 429), response.text)
            if response.status_code == 429:
                print(f"Rate limited on request {i}")
                print(f"Response text: {response.text}")
                # TODO: verify that ths is the same format as the mock response
            else:
                print(f"Request {i} succeeded with status code {response.status_code} and {len(response.json())} matches")

if __name__ == '__main__':
    unittest.main()

