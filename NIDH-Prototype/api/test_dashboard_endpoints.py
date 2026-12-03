import asyncio
import unittest
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from fastapi import HTTPException
from starlette.requests import Request

import main


class FakeTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_value, traceback):
        return False


class FakeConnectionContext:
    def __init__(self, connection):
        self.connection = connection

    async def __aenter__(self):
        return self.connection

    async def __aexit__(self, exc_type, exc_value, traceback):
        return False


class FakeConnection:
    def __init__(self):
        self.next_child_number = 100000
        self.allocation_lock = asyncio.Lock()
        self.executions = []
        self.fetches = []
        self.batch_status = None
        self.payload_hash = None
        self.record_count = None
        self.record_statuses = {}
        self.alert_total = 51
        self.alert_rows = [
            {
                "record_id": uuid4(),
                "sensor_id": "SYN-SENSOR-0001",
                "facility_id": "F0001",
                "temperature": 9.0,
                "recorded_at": "2025-01-01T00:00:00Z",
                "status": "ALERT",
            }
        ]
        self.vaccination_rows = [
            {
                "record_id": uuid4(),
                "child_id": "SYN-0000100001",
                "district_id": "D001",
                "facility_id": "F0001",
                "vaccine_code": "BCG",
                "dose_no": 1,
            }
        ]

    def transaction(self):
        return FakeTransaction()

    async def execute(self, query, *args):
        self.executions.append((query, args))
        if "INSERT INTO ingestion_batches" in query:
            _, self.payload_hash, self.record_count = args
            if self.batch_status is None:
                self.batch_status = "publishing"
        elif "INSERT INTO ingestion_batch_records" in query:
            self.record_statuses.setdefault(args[1], "pending")
        elif "UPDATE ingestion_batch_records" in query:
            for index, status in self.record_statuses.items():
                if status == "pending":
                    self.record_statuses[index] = "published"
        elif "UPDATE ingestion_batches" in query:
            self.batch_status = "accepted"

    async def fetchval(self, query, *args):
        if "COUNT(*) FROM temperature_records" in query:
            return self.alert_total
        if "COUNT(DISTINCT child_id)" in query:
            return 1
        return None

    async def fetch(self, query, *args):
        self.fetches.append((query, args))
        if "FROM temperature_records" in query:
            return self.alert_rows
        if "FROM vaccination_records" in query:
            return self.vaccination_rows
        if "FROM ingestion_batch_records" in query:
            return [
                {"record_index": index, "status": status}
                for index, status in sorted(self.record_statuses.items())
            ]
        return []

    async def fetchrow(self, query, *args):
        if "UPDATE child_id_allocator" in query:
            async with self.allocation_lock:
                if self.next_child_number >= 1_000_000:
                    return None
                child_number = self.next_child_number
                self.next_child_number += 1
                return {"child_number": child_number}
        return {
            "payload_hash": self.payload_hash,
            "record_count": self.record_count,
            "status": self.batch_status,
        }


class FakePool:
    def __init__(self, connection):
        self.connection = connection

    def acquire(self):
        return FakeConnectionContext(self.connection)


def request_for(path):
    return Request(
        {
            "type": "http",
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": path,
            "raw_path": path.encode(),
            "query_string": b"",
            "headers": [],
            "server": ("test", 80),
            "client": ("test", 1234),
        }
    )


class DashboardEndpointTests(unittest.IsolatedAsyncioTestCase):
    async def test_temperature_alert_endpoint_pages_and_filters_records(self):
        connection = FakeConnection()
        principal = {"role": "national_analyst", "district": ""}
        with (
            patch.object(main, "db_pool", FakePool(connection)),
            patch.object(main, "_authorize_read", new_callable=AsyncMock),
        ):
            result = await main.temperature_alerts(
                request_for("/analytics/temperature-alerts"),
                "F0001",
                25,
                50,
                principal,
            )

        self.assertEqual(result["total"], 51)
        self.assertEqual(result["offset"], 50)
        self.assertEqual(result["records"][0]["facility_id"], "F0001")
        query, args = connection.fetches[0]
        self.assertIn("status = 'ALERT' AND facility_id = $1", query)
        self.assertEqual(args, ("F0001", 25, 50))

    async def test_lookup_limits_district_reader_to_their_district(self):
        connection = FakeConnection()
        principal = {"role": "district_reader", "district": "D001"}
        with (
            patch.object(main, "db_pool", FakePool(connection)),
            patch.object(main, "_authorize_read", new_callable=AsyncMock),
        ):
            result = await main.lookup_records(
                request_for("/analytics/records/lookup"),
                "SYN-0000100001",
                principal,
            )

        self.assertEqual(len(result["vaccinations"]), 1)
        query, args = connection.fetches[0]
        self.assertIn("district_id = $2", query)
        self.assertEqual(args, ("SYN-0000100001", "D001"))
        self.assertEqual(len(connection.fetches), 1)

    async def test_district_reader_cannot_look_up_temperature_sensor(self):
        principal = {
            "username": "district-demo",
            "role": "district_reader",
            "district": "D001",
        }
        with patch.object(main, "_write_audit", new_callable=AsyncMock):
            with self.assertRaises(HTTPException) as raised:
                await main.lookup_records(
                    request_for("/analytics/records/lookup"),
                    "SYN-SENSOR-0001",
                    principal,
                )

        self.assertEqual(raised.exception.status_code, 403)

    async def test_child_id_allocations_are_unique_under_concurrent_requests(self):
        connection = FakeConnection()
        principal = {"role": "national_analyst", "district": ""}
        with (
            patch.object(main, "db_pool", FakePool(connection)),
            patch.object(main, "_authorize_read", new_callable=AsyncMock),
        ):
            results = await asyncio.gather(
                *[
                    main.allocate_child_id(
                        request_for("/analytics/child-ids/allocate"),
                        principal,
                    )
                    for _ in range(20)
                ]
            )

        child_ids = [result["child_id"] for result in results]
        self.assertEqual(len(set(child_ids)), 20)
        self.assertEqual(child_ids[0], "SYN-0000100000")
        self.assertEqual(child_ids[-1], "SYN-0000100019")

    async def test_child_id_allocator_reports_exhaustion(self):
        connection = FakeConnection()
        connection.next_child_number = 1_000_000
        principal = {"role": "national_analyst", "district": ""}
        with (
            patch.object(main, "db_pool", FakePool(connection)),
            patch.object(main, "_authorize_read", new_callable=AsyncMock),
        ):
            with self.assertRaises(HTTPException) as raised:
                await main.allocate_child_id(
                    request_for("/analytics/child-ids/allocate"),
                    principal,
                )

        self.assertEqual(raised.exception.status_code, 409)

    async def test_vaccination_batch_advances_the_allocator_past_used_ids(self):
        connection = FakeConnection()
        jetstream = type("FakeJetStream", (), {"publish": AsyncMock()})()
        connected = type("Connected", (), {"is_connected": True})()
        vaccination = {
            "record_id": str(uuid4()),
            "child_id": "SYN-0000123456",
        }
        with (
            patch.object(main, "db_pool", FakePool(connection)),
            patch.object(main, "js", jetstream),
            patch.object(main, "nc", connected),
        ):
            await main._publish_batch(
                "batch-with-child-id",
                [vaccination],
                lambda record: "vaccination.p0",
                "vaccination",
            )

        allocator_updates = [
            args
            for query, args in connection.executions
            if "UPDATE child_id_allocator" in query
        ]
        self.assertEqual(allocator_updates, [(123457,)])


if __name__ == "__main__":
    unittest.main()
