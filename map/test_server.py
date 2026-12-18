import unittest
from unittest.mock import patch

import server


STATION = {
    "station_id": "BE.NMBS.008863008", "station": "Namur",
    "latitude": "50.468794", "longitude_gare": "4.862220",
}
PREDICTION = {
    "train": "BE.NMBS.IC3835", "from_station": "Andenne", "station": "Namur",
    "station_id": STATION["station_id"], "observed_at": "2026-11-18 13:57:32+01:00",
    "scheduledArrivalTime": "2026-11-18 14:08:00+01:00", "delay_band": "À l’heure ou en avance",
}


class MapTests(unittest.TestCase):
    def test_many_arrivals_at_real_station_coordinates(self):
        rows = [PREDICTION, {**PREDICTION, "train": "BE.NMBS.P7613", "delay_band": "15 min ou plus"}]
        result = server.prepare(rows, {STATION["station_id"]: STATION})
        self.assertEqual(result["skipped"], 0)
        first, second = result["trains"]
        self.assertEqual(first["train"], "IC3835")
        self.assertEqual(second["band"], "15 min ou plus")
        self.assertEqual(first["arrival"], "2026-11-18T14:08:00+01:00")
        for train in result["trains"]:
            self.assertEqual((train["lat"], train["lon"]), (50.468794, 4.86222))

    def test_invalid_coordinates_are_not_plotted(self):
        for lat, lon in [(None, None), ("nan", 4), (50, 183), (0, 0), (-93, 4)]:
            row = {**PREDICTION, "latitude": lat, "longitude_gare": lon}
            self.assertEqual(server.prepare([row], {}), {"trains": [], "skipped": 1})

    @patch.object(server, "live_rows", return_value=[{**PREDICTION, "latitude": 51, "longitude_gare": 5}])
    @patch.object(server, "read_csv", return_value=[STATION])
    def test_live_coordinates_take_priority(self, read, live):
        data = server.predictions()
        read.assert_called_once_with(server.STATIONS)
        self.assertEqual(data["source"], "live")
        self.assertEqual(data["trains"][0]["lat"], 51)

    @patch.object(server, "live_rows", side_effect=[[], ConnectionError()])
    @patch.object(server, "read_csv", side_effect=lambda path: [STATION] if path == server.STATIONS else [PREDICTION])
    def test_fallback_is_identified_as_an_archive(self, read, live):
        for reason in ("empty", "offline"):
            data = server.predictions()
            self.assertEqual(data["source"], "archive")
            self.assertEqual(data["fallback"], reason)
            self.assertEqual(len(data["trains"]), 1)


if __name__ == "__main__":
    unittest.main()
