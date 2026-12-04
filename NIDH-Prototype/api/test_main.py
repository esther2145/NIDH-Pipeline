import asyncio
import unittest
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import asyncpg
from starlette.requests import Request

import main


class FakeTransaction:
    def __init__(self, connection):
        self.connection = connection

    async def __aenter__(self):
        self.connection.in_transaction = True
        return self

    async def __aexit__(self, exc_type, exc_value, traceback):
        self.connection.in_transaction = False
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
        self.batch_status = None
        self.payload_hash = None
        self.record_count = None
        self.record_statuses = {}
        self.executions = []
        self.many_executions = []
        self.fetches = []
        self.in_transaction = False

    def transaction(self):
        return FakeTransaction(self)

    async def execute(self, query, *args):
        self.executions.append((query, args))
        if "INSERT INTO ingestion_batches" in query:
            _, self.payload_hash, self.record_count = args
            if self.batch_status is None:
                self.batch_status = "publishing"
        elif "INSERT INTO ingestion_batch_records" in query:
            for offset in range(1, len(args), 4):
                self.record_statuses.setdefault(args[offset], "pending")
        elif "UPDATE ingestion_batch_records" in query:
            for index, status in self.record_statuses.items():
                if status == "pending":
                    self.record_statuses[index] = "published"
        elif "UPDATE ingestion_batches" in query:
            self.batch_status = "accepted"

    async def executemany(self, query, args_list):
        self.many_executions.append((query, list(args_list)))

    async def fetchrow(self, query, *args):
        return {
            "payload_hash": self.payload_hash,
            "record_count": self.record_count,
            "status": self.batch_status,
        }

    async def fetch(self, query, *args):
        self.fetches.append((query, args))
        if "FROM vaccination_records" in query:
            return [
                {
                    "district": "D001",
                    "total_records": 7,
                    "unique_children": 5,
                    "facilities": 2,
                },
                {
                    "district": "D002",
                    "total_records": 3,
                    "unique_children": 3,
                    "facilities": 1,
                },
            ]
        return [
            {"record_index": index, "status": status}
            for index, status in sorted(self.record_statuses.items())
        ]


class FakePool:
    def __init__(self, connection):
        self.connection = connection

    def acquire(self):
        return FakeConnectionContext(self.connection)


class FakeJetStream:
    def __init__(self, connection=None):
        self.connection = connection
        self.published = []
        self.published_in_transaction = []

    async def publish(self, subject, payload, headers):
        if self.connection is not None:
            self.published_in_transaction.append(self.connection.in_transaction)
        self.published.append((subject, payload, headers))


class BatchPublishTests(unittest.IsolatedAsyncioTestCase):
    async def test_batch_statuses_are_read_and_updated_once_and_replay_is_idempotent(
        self,
    ):
        connection = FakeConnection()
        jetstream = FakeJetStream(connection)
        records = [{"record_id": str(uuid4())} for _ in range(3)]

        with (
            patch.object(main, "db_pool", FakePool(connection)),
            patch.object(main, "js", jetstream),
            patch.object(main, "nc", type("Connected", (), {"is_connected": True})()),
        ):
            result = await main._publish_batch(
                "test-batch",
                records,
                lambda record: "vaccination.p0",
                "vaccination",
            )
            replay_result = await main._publish_batch(
                "test-batch",
                records,
                lambda record: "vaccination.p0",
                "vaccination",
            )

        ledger_inserts = [
            query
            for query, _ in connection.executions
            if "INSERT INTO ingestion_batch_records" in query
        ]
        ledger_reads = [
            query
            for query, _ in connection.fetches
            if "FROM ingestion_batch_records" in query
        ]
        ledger_updates = [
            query
            for query, _ in connection.executions
            if "UPDATE ingestion_batch_records" in query
        ]
        self.assertEqual(len(ledger_inserts), 1)
        self.assertEqual(len(ledger_reads), 1)
        self.assertEqual(len(ledger_updates), 1)
        self.assertEqual(len(jetstream.published), len(records))
        self.assertEqual(jetstream.published_in_transaction, [False, False, False])
        self.assertEqual(result["status"], "accepted")
        self.assertEqual(replay_result["status"], "accepted")

    async def test_allowed_audit_is_buffered_and_flushed_in_batch(self):
        connection = FakeConnection()
        queue: asyncio.Queue = asyncio.Queue(maxsize=10)
        with (
            patch.object(main, "db_pool", FakePool(connection)),
            patch.object(main, "audit_queue", queue),
        ):
            await main._write_audit(
                "national-analyst-demo",
                "national_analyst",
                "/analytics/district-summary",
                "allowed",
            )
            await main._write_audit(
                "national-analyst-demo",
                "national_analyst",
                "/analytics/facility-summary",
                "allowed",
            )
            self.assertEqual(queue.qsize(), 2)
            self.assertEqual(connection.executions, [])
            batch = [queue.get_nowait(), queue.get_nowait()]
            await main._flush_audit_batch(batch)

        self.assertEqual(len(connection.many_executions), 1)
        query, rows = connection.many_executions[0]
        self.assertIn("INSERT INTO read_audit_log", query)
        self.assertEqual(len(rows), 2)

    async def test_district_summary_derives_total_from_grouped_rows(self):
        connection = FakeConnection()
        principal = {
            "username": "national-analyst-demo",
            "role": "national_analyst",
            "district": "",
        }
        request = Request(
            {
                "type": "http",
                "http_version": "1.1",
                "method": "GET",
                "scheme": "http",
                "path": "/analytics/district-summary",
                "raw_path": b"/analytics/district-summary",
                "query_string": b"",
                "headers": [],
                "server": ("test", 80),
                "client": ("test", 1234),
            }
        )

        async def immediate_cached(key, load):
            return await load()

        with (
            patch.object(main, "db_pool", FakePool(connection)),
            patch.object(main, "_authorize_read", new_callable=AsyncMock),
            patch.object(main, "_cached_response", side_effect=immediate_cached),
        ):
            summary = await main.district_summary(request, principal)

        self.assertEqual(summary["total_records"], 10)
        self.assertEqual(len(summary["districts"]), 2)
        self.assertEqual(len(connection.fetches), 1)

    async def test_publish_batch_retries_transient_db_connection_drop(self):
        connection = FakeConnection()
        jetstream = FakeJetStream(connection)
        records = [{"record_id": str(uuid4())} for _ in range(2)]
        original_execute = connection.execute
        attempts = {"count": 0}

        async def flaky_execute(query, *args):
            if "INSERT INTO ingestion_batches" in query and attempts["count"] == 0:
                attempts["count"] += 1
                raise asyncpg.exceptions.ConnectionDoesNotExistError("db1 died")
            return await original_execute(query, *args)

        connection.execute = flaky_execute

        with (
            patch.object(main, "db_pool", FakePool(connection)),
            patch.object(main, "js", jetstream),
            patch.object(main, "nc", type("Connected", (), {"is_connected": True})()),
        ):
            result = await main._publish_batch(
                "retry-batch",
                records,
                lambda record: "vaccination.p0",
                "vaccination",
            )

        self.assertEqual(attempts["count"], 1)
        self.assertEqual(result["status"], "accepted")
        self.assertEqual(len(jetstream.published), 2)


if __name__ == "__main__":
    unittest.main()
