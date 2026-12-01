import json
import unittest
from datetime import datetime, timezone
from uuid import UUID

from annex_b import make_temperature_record, make_vaccination_record
from districts import DISTRICT_IDS


class AnnexBDataTests(unittest.TestCase):
    def test_vaccination_record_matches_annex_b_shape_and_size(self):
        record = make_vaccination_record(
            child_number=999_999,
            district_id="D150",
            facility_id="F3200",
        )

        self.assertEqual(len(json.dumps(record, separators=(",", ":")).encode()), 1024)
        self.assertEqual(UUID(record["record_id"]).version, 4)
        self.assertEqual(record["child_id"], "SYN-0000999999")
        self.assertEqual(record["district_id"], "D150")
        self.assertEqual(record["facility_id"], "F3200")
        self.assertIn(record["vaccine_code"], {"BCG", "OPV", "PENTA", "PCV", "ROTA", "IPV", "MCV"})
        self.assertIn(record["dose_no"], {1, 2, 3})
        self.assertTrue(record["administered_at"].endswith("Z"))
        self.assertTrue(record["device_ts"].endswith("Z"))

    def test_all_150_district_ids_are_available(self):
        self.assertEqual(len(DISTRICT_IDS), 150)
        self.assertEqual(DISTRICT_IDS[0], "D001")
        self.assertEqual(DISTRICT_IDS[-1], "D150")

    def test_temperature_record_has_annex_b_fields_and_approximate_size(self):
        record = make_temperature_record(
            sensor_number=3200,
            facility_number=3200,
            ts=datetime(2025, 1, 1, 0, 0, 0, 123456, tzinfo=timezone.utc),
            temp_c=5.5,
        )
        encoded = json.dumps(record, separators=(",", ":")).encode()

        self.assertEqual(
            set(record), {"sensor_id", "facility_id", "ts", "temp_c"}
        )
        self.assertGreaterEqual(len(encoded), 100)
        self.assertLessEqual(len(encoded), 140)
        self.assertEqual(record["sensor_id"], "SYN-SENSOR-3200")
        self.assertEqual(record["facility_id"], "F3200")


if __name__ == "__main__":
    unittest.main()
