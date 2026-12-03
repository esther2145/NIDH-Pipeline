import json
import unittest
from unittest.mock import Mock, patch

from milestone4 import (
    Metrics,
    Profile,
    campaign_rate,
    conflict_records,
    queue_snapshot,
    reconciliation_passed,
    split_batches,
    temperature_record_id,
)


class Milestone4ProfileTests(unittest.TestCase):
    def test_campaign_shape_matches_scaled_volume(self):
        divisor = 20
        total = sum(campaign_rate(second, divisor) for second in range(1800))

        self.assertAlmostEqual(total, 1_100_250 / divisor)
        self.assertGreater(campaign_rate(299, divisor), campaign_rate(0, divisor))
        self.assertEqual(campaign_rate(300, divisor), 815 / divisor)
        self.assertGreater(campaign_rate(1200, divisor), campaign_rate(1799, divisor))

    def test_profile_allocates_unique_ids_and_hot_district_share(self):
        profile = Profile(divisor=20, seed=7, used_child_numbers={100_007})
        records = profile.vaccinations(100)

        self.assertEqual(len({record["child_id"] for record in records}), 100)
        self.assertEqual(
            sum(record["district_id"] == "D001" for record in records),
            20,
        )
        self.assertNotIn("SYN-0000100007", {record["child_id"] for record in records})

    def test_conflict_pair_retains_annex_b_serialized_record_size(self):
        profile = Profile(divisor=20, seed=11, used_child_numbers=set())
        first, second, child_ids = conflict_records(profile, 1)

        self.assertEqual(first[0]["child_id"], second[0]["child_id"])
        self.assertEqual(first[0]["record_id"] != second[0]["record_id"], True)
        self.assertEqual(child_ids, [first[0]["child_id"]])
        for record in (first[0], second[0]):
            self.assertEqual(
                len(
                    json.dumps(
                        record,
                        separators=(",", ":"),
                        ensure_ascii=True,
                    ).encode()
                ),
                1024,
            )

    def test_batches_are_capped_at_api_limit(self):
        batches = split_batches([{"record_id": str(index)} for index in range(1001)])

        self.assertEqual([len(batch) for batch in batches], [500, 500, 1])

    def test_temperature_id_matches_api_utc_timestamp_serialization(self):
        timestamp = "2026-12-02T04:53:54.092629+00:00"
        record = {
            "facility_id": "F0001",
            "sensor_id": "SYN-SENSOR-0001",
            "temp_c": 5.0,
            "ts": timestamp,
        }

        self.assertEqual(
            temperature_record_id(record),
            "f6f1bdf6-f374-5618-a255-a32e3bd47bb5",
        )
        self.assertEqual(
            temperature_record_id(
                {**record, "ts": timestamp.replace("+00:00", "Z")}
            ),
            "f6f1bdf6-f374-5618-a255-a32e3bd47bb5",
        )

    def test_reconciliation_fails_when_sent_record_has_no_api_ack(self):
        result = reconciliation_passed(
            sent_ids={"record-1"},
            acknowledged_ids=set(),
            lost_ids=[],
            phantom_ids=[],
            unacknowledged_stored_ids=["record-1"],
            unexpected_rejected_ids=[],
            pending_ids=[],
            logical_duplicate_groups=[],
        )

        self.assertFalse(result)

    def test_invalid_success_response_counts_as_error(self):
        metrics = Metrics()
        metrics.record(
            "vaccinations",
            elapsed=0.1,
            status=202,
            record_count=1,
            error="status missing",
        )

        self.assertEqual(metrics.summary()["error_rate"]["vaccinations"], 1)
        self.assertEqual(
            metrics.summary()["records_acknowledged"].get("vaccinations", 0),
            0,
        )

    @patch("milestone4.subprocess.run")
    @patch("milestone4.requests.get")
    def test_queue_snapshot_reads_each_consumer_from_its_leader(
        self,
        get,
        run,
    ):
        def consumer(name, leader, pending, ack_pending):
            return {
                "name": name,
                "cluster": {"leader": leader},
                "delivered": {"stream_seq": 10},
                "ack_floor": {"stream_seq": 10},
                "num_pending": pending,
                "num_ack_pending": ack_pending,
            }

        def stream(name, consumer_detail):
            return {
                "name": name,
                "state": {"messages": 10, "bytes": 100},
                "consumer_detail": consumer_detail,
            }

        stale_payload = {
            "account_details": [
                {
                    "stream_detail": [
                        stream(
                            "VACCINATION_P0",
                            [consumer("processor_p0", "nidh-nats2", 0, 0)],
                        ),
                        stream(
                            "VACCINATION_P1",
                            [consumer("processor_p1", "nidh-nats2", 0, 0)],
                        ),
                        stream(
                            "VACCINATION_P2",
                            [consumer("processor_p2", "nidh-nats3", 0, 0)],
                        ),
                    ]
                }
            ]
        }
        leader_payloads = {
            "nats2": {
                "account_details": [
                    {
                        "stream_detail": [
                            stream(
                                "VACCINATION_P0",
                                [consumer("processor_p0", "nidh-nats2", 7, 1)],
                            ),
                            stream(
                                "VACCINATION_P1",
                                [consumer("processor_p1", "nidh-nats2", 3, 0)],
                            ),
                        ]
                    }
                ]
            },
            "nats3": {
                "account_details": [
                    {
                        "stream_detail": [
                            stream(
                                "VACCINATION_P2",
                                [consumer("processor_p2", "nidh-nats3", 11, 2)],
                            )
                        ]
                    }
                ]
            },
        }
        get.return_value.json.return_value = stale_payload
        run.side_effect = lambda command, **kwargs: Mock(
            stdout=json.dumps(leader_payloads[command[4]])
        )

        snapshot = queue_snapshot()

        self.assertEqual(snapshot["pending"], 21)
        self.assertEqual(snapshot["ack_pending"], 3)
        self.assertEqual(snapshot["consumers"], 3)
        self.assertEqual(
            {call.args[0][4] for call in run.call_args_list},
            {"nats2", "nats3"},
        )


if __name__ == "__main__":
    unittest.main()
