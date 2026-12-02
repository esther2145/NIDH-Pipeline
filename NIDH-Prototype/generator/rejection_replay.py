import argparse
import asyncio
import hashlib
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from collections.abc import Awaitable, Callable
from typing import Any

import asyncpg
import nats
import requests

from annex_b import (
    make_temperature_record,
    make_vaccination_record,
)

ROOT = Path(__file__).resolve().parents[1]
API_URL = os.getenv("NIDH_API_URL", "https://localhost:8443").rstrip("/")
DB_URL = os.getenv("NIDH_TEST_DB_URL", "postgresql://root@localhost:26257/nidh")
NATS_URL = os.getenv("NIDH_NATS_URL", "nats://localhost:4222")
PAIR_COUNT = 3
POLL_INTERVAL_SECONDS = 0.5
WAIT_TIMEOUT_SECONDS = 60
VACCINATION_REJECTION_REASON = (
    "Logical duplicate for child, vaccine, and dose"
)
TEMPERATURE_REJECTION_REASON = (
    "Conflicting payload for an existing temperature record UUID"
)


def json_line(path: Path, payload: dict[str, Any]) -> None:
    payload.setdefault("timestamp", datetime.now(timezone.utc).isoformat())
    with path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(payload, sort_keys=True, separators=(",", ":")))
        file.write("\n")
        file.flush()


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def temperature_subject(sensor_id: str) -> str:
    partition = int(hashlib.sha256(sensor_id.encode()).hexdigest(), 16) % 6
    return f"temperature.p{partition}"


async def wait_for_value(
    fetch_value: Callable[[], Awaitable[Any]],
    *,
    description: str,
) -> Any:
    deadline = asyncio.get_running_loop().time() + WAIT_TIMEOUT_SECONDS
    while asyncio.get_running_loop().time() < deadline:
        value = await fetch_value()
        if value is not None:
            return value
        await asyncio.sleep(POLL_INTERVAL_SECONDS)
    raise TimeoutError(f"Timed out waiting for {description}")


async def unique_vaccination(
    connection: asyncpg.Connection,
    used_children: set[str],
) -> dict[str, object]:
    for _ in range(1000):
        record = make_vaccination_record()
        child_id = str(record["child_id"])
        if child_id in used_children:
            continue
        exists = await connection.fetchval(
            "SELECT EXISTS (SELECT 1 FROM vaccination_records WHERE child_id = $1)",
            child_id,
        )
        if not exists:
            used_children.add(child_id)
            return record
    raise RuntimeError("Could not allocate unused synthetic child IDs")


async def post_vaccination(
    record: dict[str, object],
    idempotency_key: str,
    ca_bundle: Path,
) -> None:
    response = requests.post(
        f"{API_URL}/sync/vaccinations",
        json={"records": [record]},
        headers={"Idempotency-Key": idempotency_key},
        verify=str(ca_bundle),
        timeout=30,
    )
    response.raise_for_status()
    result = response.json()
    if result.get("status") != "accepted":
        raise RuntimeError(f"API did not accept synthetic batch: {result}")


async def vaccination_status(
    connection: asyncpg.Connection,
    batch_key: str,
    record_id: str,
) -> str | None:
    return await connection.fetchval(
        """
        SELECT status
        FROM ingestion_batch_records
        WHERE idempotency_key = $1 AND record_id = $2
        """,
        batch_key,
        uuid.UUID(record_id),
    )


async def rejected_rows_for_id(
    connection: asyncpg.Connection,
    record_id: str,
) -> list[asyncpg.Record]:
    return await connection.fetch(
        """
        SELECT rejection_reason
        FROM rejected_records
        WHERE record_data->>'record_id' = $1
        """,
        record_id,
    )


async def publish_temperature(
    jetstream: Any,
    record: dict[str, object],
    message_id: str,
) -> dict[str, Any]:
    subject = temperature_subject(str(record["sensor_id"]))
    ack = await jetstream.publish(
        subject,
        json.dumps(record, separators=(",", ":")).encode(),
        headers={"Nats-Msg-Id": message_id},
        timeout=10,
    )
    return {
        "stream": ack.stream,
        "sequence": ack.seq,
        "duplicate": ack.duplicate,
    }


async def stream_message_count(jetstream: Any) -> int | None:
    try:
        info = await jetstream.stream_info("REJECTED_RECORDS")
    except nats.js.errors.NotFoundError:
        return None
    return info.state.messages


async def run_replay(
    evidence_dir: Path,
    ca_bundle: Path,
) -> dict[str, Any]:
    connection = await asyncpg.connect(DB_URL, ssl=False)
    nats_connection = None
    events_path = evidence_dir / "events.jsonl"
    run_id = evidence_dir.name.removeprefix("rejection-replay-")

    try:
        await connection.execute("SET multiple_active_portals_enabled = true")
        rejected_columns = await connection.fetch(
            """
            SELECT column_name, column_default
            FROM information_schema.columns
            WHERE table_schema = current_schema()
              AND table_name = 'rejected_records'
            """
        )
        required_columns = {row["column_name"] for row in rejected_columns}
        if not {"record_data", "rejection_reason"} <= required_columns:
            raise RuntimeError(
                "rejected_records must contain record_data and rejection_reason"
            )
        id_columns = {"rejection_id", "reject_id"} & required_columns
        timestamp_columns = {"received_at", "rejected_at"} & required_columns
        if (
            len(id_columns) != 1
            or len(timestamp_columns) != 1
            or any(
                row["column_default"] is None
                for row in rejected_columns
                if row["column_name"] in id_columns | timestamp_columns
            )
        ):
            raise RuntimeError(
                "rejected_records needs one generated ID and one generated "
                "timestamp column"
            )
        table_info = await connection.fetchrow(
            "SELECT current_database() AS database, current_schema() AS schema"
        )
        rejected_rows_before = await connection.fetchval(
            "SELECT COUNT(*) FROM rejected_records"
        )
        await connection.fetchval("SELECT 1")

        health = requests.get(
            f"{API_URL}/health",
            verify=str(ca_bundle),
            timeout=10,
        )
        health.raise_for_status()
        if health.json().get("status") != "healthy":
            raise RuntimeError(f"Ingestion API is not healthy: {health.text}")

        nats_connection = await nats.connect(
            servers=[NATS_URL],
            connect_timeout=5,
            max_reconnect_attempts=3,
        )
        jetstream = nats_connection.jetstream()
        temperature_info = await jetstream.stream_info("TEMPERATURE")
        if "temperature.readings" not in temperature_info.config.subjects:
            raise RuntimeError("TEMPERATURE JetStream stream is not configured")
        rejected_messages_before = await stream_message_count(jetstream)

        used_children: set[str] = set()
        vaccination_results = []
        for pair_number in range(1, PAIR_COUNT + 1):
            first = await unique_vaccination(connection, used_children)
            second = dict(first)
            second["record_id"] = str(uuid.uuid4())
            keys = [
                f"REJECT-REPLAY-{run_id}-V{pair_number}-first",
                f"REJECT-REPLAY-{run_id}-V{pair_number}-duplicate",
            ]
            record_ids = [str(first["record_id"]), str(second["record_id"])]
            batch_keys = [f"vaccination:{key}" for key in keys]

            for record, key, batch_key, record_id, expected_status in zip(
                (first, second),
                keys,
                batch_keys,
                record_ids,
                ("stored", "rejected"),
            ):
                json_line(
                    events_path,
                    {
                        "event": "vaccination_send",
                        "record_id": record_id,
                        "batch_key": batch_key,
                        "expected_worker_status": expected_status,
                    },
                )
                await post_vaccination(record, key, ca_bundle)

                async def fetch_status() -> str | None:
                    status = await vaccination_status(
                        connection,
                        batch_key,
                        record_id,
                    )
                    if status in {"pending", "published"}:
                        return None
                    return status

                actual_status = await wait_for_value(
                    fetch_status,
                    description=(
                        f"vaccination status {expected_status} for {record_id}"
                    ),
                )
                if actual_status != expected_status:
                    raise RuntimeError(
                        f"Expected vaccination status {expected_status} for "
                        f"{record_id}, got {actual_status}"
                    )
                json_line(
                    events_path,
                    {
                        "event": "vaccination_processed",
                        "record_id": record_id,
                        "batch_key": batch_key,
                        "status": actual_status,
                    },
                )

                if expected_status == "rejected":
                    async def fetch_rejection() -> list[asyncpg.Record] | None:
                        rows = await rejected_rows_for_id(connection, record_id)
                        return rows or None

                    rows = await wait_for_value(
                        fetch_rejection,
                        description=f"vaccination rejection row for {record_id}",
                    )
                    reasons = [row["rejection_reason"] for row in rows]
                    if reasons != [VACCINATION_REJECTION_REASON]:
                        raise RuntimeError(
                            f"Expected one '{VACCINATION_REJECTION_REASON}' rejection for "
                            f"{record_id}, got {reasons}"
                        )

            vaccination_results.append(
                {
                    "child_id": first["child_id"],
                    "vaccine_code": first["vaccine_code"],
                    "dose_no": first["dose_no"],
                    "stored_record_id": record_ids[0],
                    "rejected_record_id": record_ids[1],
                    "rejection_reason": VACCINATION_REJECTION_REASON,
                }
            )

        temperature_results = []
        for pair_number in range(1, PAIR_COUNT + 1):
            record_id = str(uuid.uuid4())
            sensor_number = 3100 + pair_number
            timestamp = datetime.now(timezone.utc).isoformat()
            first = make_temperature_record(
                sensor_number=sensor_number,
                facility_number=sensor_number,
                ts=datetime.fromisoformat(timestamp),
                temp_c=5.0,
            )
            first["record_id"] = record_id
            first["ts"] = timestamp
            second = {**first, "temp_c": 7.0}
            test_message_ids = [
                f"REJECT-REPLAY-{run_id}-T{pair_number}-first",
                f"REJECT-REPLAY-{run_id}-T{pair_number}-conflict",
            ]

            json_line(
                events_path,
                {
                    "event": "temperature_send",
                    "record_id": record_id,
                    "message_id": test_message_ids[0],
                    "expected_worker_status": "stored",
                },
            )
            first_ack = await publish_temperature(
                jetstream,
                first,
                test_message_ids[0],
            )
            json_line(
                events_path,
                {
                    "event": "temperature_publish_ack",
                    "record_id": record_id,
                    **first_ack,
                },
            )

            async def fetch_temperature() -> bool | None:
                exists = await connection.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM temperature_records WHERE record_id = $1)",
                    uuid.UUID(record_id),
                )
                return True if exists else None

            await wait_for_value(
                fetch_temperature,
                description=f"temperature first write for {record_id}",
            )
            json_line(
                events_path,
                {
                    "event": "temperature_processed",
                    "record_id": record_id,
                    "status": "stored",
                },
            )

            json_line(
                events_path,
                {
                    "event": "temperature_send",
                    "record_id": record_id,
                    "message_id": test_message_ids[1],
                    "expected_worker_status": "rejected",
                },
            )
            second_ack = await publish_temperature(
                jetstream,
                second,
                test_message_ids[1],
            )
            json_line(
                events_path,
                {
                    "event": "temperature_publish_ack",
                    "record_id": record_id,
                    **second_ack,
                },
            )

            async def fetch_temperature_rejection() -> list[asyncpg.Record] | None:
                rows = await rejected_rows_for_id(connection, record_id)
                return rows or None

            rows = await wait_for_value(
                fetch_temperature_rejection,
                description=f"temperature rejection row for {record_id}",
            )
            reasons = [row["rejection_reason"] for row in rows]
            if reasons != [TEMPERATURE_REJECTION_REASON]:
                raise RuntimeError(
                    f"Expected one '{TEMPERATURE_REJECTION_REASON}' rejection for "
                    f"{record_id}, got {reasons}"
                )
            json_line(
                events_path,
                {
                    "event": "temperature_processed",
                    "record_id": record_id,
                    "status": "rejected",
                    "rejection_reason": TEMPERATURE_REJECTION_REASON,
                },
            )
            temperature_results.append(
                {
                    "record_id": record_id,
                    "sensor_id": first["sensor_id"],
                    "rejection_reason": TEMPERATURE_REJECTION_REASON,
                }
            )

        rejected_messages_after = await stream_message_count(jetstream)
        rejected_rows_after = await connection.fetchval(
            "SELECT COUNT(*) FROM rejected_records"
        )
        return {
            "run_id": run_id,
            "passed": True,
            "synthetic_data_persisted": True,
            "rejected_rows_created": len(vaccination_results)
            + len(temperature_results),
            "rejected_table": {
                **dict(table_info),
                "id_column": (
                    "rejection_id"
                    if "rejection_id" in required_columns
                    else "reject_id"
                    if "reject_id" in required_columns
                    else None
                ),
                "timestamp_column": (
                    "received_at"
                    if "received_at" in required_columns
                    else "rejected_at"
                    if "rejected_at" in required_columns
                    else None
                ),
                "row_count_before": rejected_rows_before,
                "row_count_after": rejected_rows_after,
                "row_count_delta": rejected_rows_after - rejected_rows_before,
            },
            "rejected_stream_messages_before": rejected_messages_before,
            "rejected_stream_messages_after": rejected_messages_after,
            "vaccination_logical_duplicate_pairs": vaccination_results,
            "temperature_conflict_pairs": temperature_results,
            "interpretation": (
                "Workers persist these rejected records in CockroachDB; "
                "the REJECTED_RECORDS JetStream stream is not a rejection sink."
            ),
        }
    finally:
        if nats_connection is not None:
            await nats_connection.drain()
        await connection.close()


async def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Reproduce worker-side vaccination and temperature rejections. "
            "This writes persistent synthetic records."
        )
    )
    parser.add_argument(
        "--confirm-write",
        action="store_true",
        help="Confirm that synthetic records and rejection rows will persist.",
    )
    parser.add_argument(
        "--output-root",
        type=Path,
        default=ROOT / "evidence" / "rejections",
    )
    args = parser.parse_args()
    if not args.confirm_write:
        parser.error("Pass --confirm-write to run the persistent synthetic test")

    ca_value = os.getenv("NIDH_CA_BUNDLE")
    if not ca_value:
        parser.error(
            "Set NIDH_CA_BUNDLE to the Caddy root certificate before running"
        )
    ca_bundle = Path(ca_value)
    if not ca_bundle.is_file():
        parser.error(f"NIDH_CA_BUNDLE does not point to a file: {ca_bundle}")

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
    evidence_dir = args.output_root / f"rejection-replay-{run_id}"
    evidence_dir.mkdir(parents=True, exist_ok=False)
    write_json(
        evidence_dir / "manifest.json",
        {
            "run_id": run_id,
            "started_at": datetime.now(timezone.utc).isoformat(),
            "classification": "Synthetic integration test",
            "pair_count_per_type": PAIR_COUNT,
            "api_url": API_URL,
            "nats_url": NATS_URL,
            "status": "running",
        },
    )
    print(f"Evidence directory: {evidence_dir}")
    try:
        report = await run_replay(evidence_dir, ca_bundle)
    except Exception as error:
        manifest_path = evidence_dir / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["status"] = "failed"
        manifest["finished_at"] = datetime.now(timezone.utc).isoformat()
        write_json(manifest_path, manifest)
        write_json(
            evidence_dir / "result.json",
            {
                "run_id": run_id,
                "passed": False,
                "error": f"{type(error).__name__}: {error}",
                "events_path": str(evidence_dir / "events.jsonl"),
            },
        )
        raise
    manifest_path = evidence_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["status"] = "passed"
    manifest["finished_at"] = datetime.now(timezone.utc).isoformat()
    write_json(manifest_path, manifest)
    write_json(evidence_dir / "result.json", report)
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    asyncio.run(main())
