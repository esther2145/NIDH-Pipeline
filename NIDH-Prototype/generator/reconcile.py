import argparse
import asyncio
import os
import random
import subprocess
import time
import uuid
from datetime import date
from pathlib import Path

import asyncpg
import requests

ROOT = Path(__file__).resolve().parents[1]
API_URL = os.getenv(
    "NIDH_API_URL",
    "https://localhost:8443/sync/vaccinations",
)
CA_BUNDLE = os.getenv("NIDH_CA_BUNDLE") or True
DB_URL = os.getenv(
    "NIDH_TEST_DB_URL",
    "postgresql://root@localhost:26257/nidh",
)


def post_batch(payload, headers):
    last_error = None
    for attempt in range(10):
        try:
            response = requests.post(
                API_URL,
                json=payload,
                headers=headers,
                verify=CA_BUNDLE,
                timeout=30,
            )
            if response.status_code != 503 or attempt == 9:
                return response
            last_error = RuntimeError(
                f"API temporarily unavailable: {response.text}"
            )
        except requests.RequestException as exc:
            last_error = exc
            if attempt == 9:
                raise
        time.sleep(min(2 ** attempt, 10))
    raise RuntimeError("Unable to reach the ingestion API") from last_error


def create_record():
    return {
        "record_id": str(uuid.uuid4()),
        "child_id": f"SYN-{random.randint(0, 9_999_999_999):010d}",
        "district": "Kampala",
        "facility_id": "SYN-TEST-001",
        "vaccine_code": "BCG",
        "dose_no": 1,
        "vaccination_date": date.today().isoformat(),
    }


async def main():
    parser = argparse.ArgumentParser(
        description="Exercise post-ack durability and reconcile synthetic records."
    )
    parser.add_argument("--iterations", type=int, default=20)
    parser.add_argument(
        "--restart-broker",
        action="store_true",
        help="Restart one NATS node after each acknowledged batch.",
    )
    args = parser.parse_args()
    if args.iterations < 1:
        parser.error("--iterations must be greater than zero")

    sent = []
    acknowledged = []
    batch_keys = []
    for iteration in range(args.iterations):
        record = create_record()
        key = f"DURABILITY-{uuid.uuid4()}"
        payload = {"records": [record]}
        headers = {"Idempotency-Key": key}

        response = post_batch(payload, headers)
        response.raise_for_status()
        if response.json().get("status") != "accepted":
            raise RuntimeError(f"Iteration {iteration + 1} was not accepted")

        sent.append(record["record_id"])
        acknowledged.append(record["record_id"])
        batch_keys.append(f"vaccination:{key}")

        if args.restart_broker:
            subprocess.run(
                ["docker", "compose", "restart", "nats1"],
                cwd=ROOT,
                check=True,
            )
            time.sleep(2)

        retry = post_batch(payload, headers)
        retry.raise_for_status()
        if retry.json().get("status") != "accepted":
            raise RuntimeError(f"Retry failed for iteration {iteration + 1}")

        conflicting_record = {**record, "district": "Wakiso"}
        conflict = post_batch({"records": [conflicting_record]}, headers)
        if conflict.status_code != 409:
            raise RuntimeError(
                f"Changed payload reused the idempotency key in iteration "
                f"{iteration + 1}; expected HTTP 409, got {conflict.status_code}"
            )

    connection = await asyncpg.connect(DB_URL, ssl=False)
    try:
        await connection.execute("SET multiple_active_portals_enabled = true")
        stored = []
        duplicate_rows = 0
        phantom_ids = []
        missing_ids = []
        for batch_key, expected_id in zip(batch_keys, sent):
            batch_records = await connection.fetch(
                """
                SELECT record_id, status
                FROM ingestion_batch_records
                WHERE idempotency_key = $1
                """,
                batch_key,
            )
            actual_ids = {str(row["record_id"]) for row in batch_records}
            if expected_id not in actual_ids:
                missing_ids.append(expected_id)
            phantom_ids.extend(actual_ids - {expected_id})
            duplicate_rows += len(batch_records) - len(actual_ids)
            if batch_records and batch_records[0]["status"] == "stored":
                stored.append(expected_id)

        deadline = time.monotonic() + 60
        while len(stored) < len(sent) and time.monotonic() < deadline:
            await asyncio.sleep(1)
            stored = []
            for batch_key, expected_id in zip(batch_keys, sent):
                status = await connection.fetchval(
                    """
                    SELECT status FROM ingestion_batch_records
                    WHERE idempotency_key = $1 AND record_id = $2
                    """,
                    batch_key,
                    uuid.UUID(expected_id),
                )
                if status == "stored":
                    stored.append(expected_id)

        duplicate_records = await connection.fetchval(
            """
            SELECT COUNT(*) FROM (
                SELECT record_id
                FROM vaccination_records
                WHERE record_id = ANY($1::UUID[])
                GROUP BY record_id
                HAVING COUNT(*) > 1
            ) AS duplicates
            """,
            [uuid.UUID(record_id) for record_id in sent],
        )
    finally:
        await connection.close()

    report = {
        "sent": len(sent),
        "acknowledged": len(acknowledged),
        "stored": len(stored),
        "duplicate_database_rows": duplicate_records + duplicate_rows,
        "phantom_ids": phantom_ids,
        "missing_ids": missing_ids + [item for item in sent if item not in stored],
    }
    print(report)
    if (
        report["sent"] != report["acknowledged"]
        or report["acknowledged"] != report["stored"]
        or report["duplicate_database_rows"] != 0
        or report["phantom_ids"]
        or report["missing_ids"]
    ):
        raise SystemExit("Reconciliation failed")


if __name__ == "__main__":
    asyncio.run(main())
