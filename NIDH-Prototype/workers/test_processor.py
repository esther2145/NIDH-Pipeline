import json
import unittest
from uuid import UUID, uuid4

import processor


def make_record(
    *,
    record_id: str | None = None,
    child_id: str = "SYN-0000100001",
    district_id: str = "D001",
    facility_id: str = "F0001",
    vaccine_code: str = "BCG",
    dose_no: int = 1,
) -> dict[str, object]:
    record: dict[str, object] = {
        "record_id": record_id or str(uuid4()),
        "child_id": child_id,
        "district_id": district_id,
        "facility_id": facility_id,
        "vaccine_code": vaccine_code,
        "dose_no": dose_no,
        "batch_no": "SYN-BATCH-000001",
        "device_id": "SYN-DEVICE-0001",
        "administered_at": "2026-12-01T00:00:00Z",
        "device_ts": "2026-12-01T00:00:00Z",
        "payload": "",
    }
    compact_size = len(
        json.dumps(record, separators=(",", ":"), ensure_ascii=True).encode()
    )
    record["payload"] = "x" * (1024 - compact_size)
    return record


class FakeMessage:
    def __init__(self, data: bytes, batch_key: str, index: int):
        self.data = data
        self.headers = {
            "NIDH-Batch-Key": batch_key,
            "NIDH-Batch-Index": str(index),
        }
        self.acked = False
        self.naked = False

    async def ack(self):
        self.acked = True

    async def nak(self):
        self.naked = True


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
    def __init__(self, existing_by_id=None, existing_logical=None, fail_insert=False):
        self.existing_by_id = existing_by_id or {}
        self.existing_logical = existing_logical or set()
        self.fail_insert = fail_insert
        self.inserted_rows = []
        self.rejected_rows = []
        self.ledger_updates = []

    def transaction(self):
        return FakeTransaction()

    async def fetch(self, query, *args):
        if "SELECT record_id, record_hash" in query:
            return [
                {"record_id": rid, "record_hash": rhash}
                for rid, rhash in self.existing_by_id.items()
                if rid in args[0]
            ]
        if "SELECT child_id, vaccine_code, dose_no" in query:
            return [
                {"child_id": c, "vaccine_code": v, "dose_no": d}
                for (c, v, d) in self.existing_logical
                if c in args[0]
            ]
        if "INSERT INTO vaccination_records" in query:
            if self.fail_insert:
                raise RuntimeError("Simulated DB error")
            returned = []
            for i in range(0, len(args), processor.RECORD_COLUMNS):
                rid = args[i]
                self.inserted_rows.append(args[i : i + processor.RECORD_COLUMNS])
                returned.append({"record_id": rid})
            return returned
        return []

    async def fetchval(self, query, *args):
        return self.existing_by_id.get(args[0])

    async def executemany(self, query, args_list):
        items = list(args_list)
        if "INSERT INTO rejected_records" in query:
            self.rejected_rows.extend(items)
        elif "UPDATE ingestion_batch_records" in query:
            self.ledger_updates.extend(items)


class FakePool:
    def __init__(self, connection):
        self.connection = connection

    def acquire(self):
        return FakeConnectionContext(self.connection)


class VaccinationBatchProcessorTests(unittest.IsolatedAsyncioTestCase):
    async def test_valid_batch_inserts_and_updates_ledger_in_bulk(self):
        r1 = make_record(child_id="SYN-0000100001")
        r2 = make_record(child_id="SYN-0000100002")
        messages = [
            FakeMessage(json.dumps(r1).encode(), "vaccination:b1", 0),
            FakeMessage(json.dumps(r2).encode(), "vaccination:b1", 1),
        ]
        conn = FakeConnection()

        await processor.process_batch(messages, FakePool(conn))

        self.assertEqual(len(conn.inserted_rows), 2)
        self.assertEqual(conn.rejected_rows, [])
        self.assertEqual(
            conn.ledger_updates,
            [
                ("vaccination:b1", 0, "stored"),
                ("vaccination:b1", 1, "stored"),
            ],
        )
        self.assertTrue(all(msg.acked and not msg.naked for msg in messages))

    async def test_handles_duplicates_conflicts_and_invalid_json_in_one_batch(self):
        r_valid = make_record(child_id="SYN-0000100010", vaccine_code="BCG", dose_no=1)
        r_replay = dict(r_valid)
        r_uuid_conflict = make_record(
            record_id=str(r_valid["record_id"]),
            child_id="SYN-0000100010",
            district_id="D002",
        )
        r_logical_dup = make_record(
            child_id="SYN-0000100010",
            vaccine_code="BCG",
            dose_no=1,
        )
        existing_id = UUID(str(uuid4()))
        r_db_logical = make_record(
            child_id="SYN-0000100020",
            vaccine_code="PENTA",
            dose_no=2,
        )

        messages = [
            FakeMessage(json.dumps(r_valid).encode(), "vaccination:b2", 0),
            FakeMessage(json.dumps(r_replay).encode(), "vaccination:b2", 1),
            FakeMessage(json.dumps(r_uuid_conflict).encode(), "vaccination:b2", 2),
            FakeMessage(json.dumps(r_logical_dup).encode(), "vaccination:b2", 3),
            FakeMessage(json.dumps(r_db_logical).encode(), "vaccination:b2", 4),
            FakeMessage(b"{not-json", "vaccination:b2", 5),
        ]
        conn = FakeConnection(
            existing_by_id={existing_id: "somehash"},
            existing_logical={("SYN-0000100020", "PENTA", 2)},
        )

        await processor.process_batch(messages, FakePool(conn))

        self.assertEqual(len(conn.inserted_rows), 1)
        self.assertEqual(len(conn.rejected_rows), 4)
        reasons = [reason for _, reason in conn.rejected_rows]
        self.assertIn("Conflicting payload for an existing record UUID", reasons)
        self.assertIn("Logical duplicate for child, vaccine, and dose", reasons)
        self.assertIn("Invalid JSON payload", reasons)
        self.assertEqual(
            conn.ledger_updates,
            [
                ("vaccination:b2", 0, "stored"),
                ("vaccination:b2", 1, "stored"),
                ("vaccination:b2", 2, "rejected"),
                ("vaccination:b2", 3, "rejected"),
                ("vaccination:b2", 4, "rejected"),
                ("vaccination:b2", 5, "rejected"),
            ],
        )
        self.assertTrue(all(msg.acked for msg in messages))

    async def test_naks_all_messages_when_database_fails(self):
        r1 = make_record(child_id="SYN-0000100030")
        messages = [FakeMessage(json.dumps(r1).encode(), "vaccination:b3", 0)]
        conn = FakeConnection(fail_insert=True)

        await processor.process_batch(messages, FakePool(conn))

        self.assertTrue(messages[0].naked)
        self.assertFalse(messages[0].acked)


if __name__ == "__main__":
    unittest.main()
