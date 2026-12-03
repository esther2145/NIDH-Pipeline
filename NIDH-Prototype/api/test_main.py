import unittest
from unittest.mock import patch
from uuid import uuid4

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
        self.batch_status = None
        self.payload_hash = None
        self.record_count = None
        self.record_statuses = {}
        self.executions = []
        self.fetches = []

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

    async def fetchrow(self, query, *args):
        return {
            "payload_hash": self.payload_hash,
            "record_count": self.record_count,
            "status": self.batch_status,
        }

    async def fetch(self, query, *args):
        self.fetches.append((query, args))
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
    def __init__(self):
        self.published = []

    async def publish(self, subject, payload, headers):
        self.published.append((subject, payload, headers))


class BatchPublishTests(unittest.IsolatedAsyncioTestCase):
    async def test_batch_statuses_are_read_and_updated_once_and_replay_is_idempotent(
        self,
    ):
        connection = FakeConnection()
        jetstream = FakeJetStream()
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
        self.assertEqual(len(ledger_reads), 1)
        self.assertEqual(len(ledger_updates), 1)
        self.assertEqual(len(jetstream.published), len(records))
        self.assertEqual(result["status"], "accepted")
        self.assertEqual(replay_result["status"], "accepted")


if __name__ == "__main__":
    unittest.main()
