import asyncio
import hashlib
import json
import math
import os
import re
from datetime import datetime
from uuid import UUID

import asyncpg
import nats
from nats.errors import TimeoutError as NATSTimeoutError

NATS_URLS = os.getenv(
    "NATS_URL",
    "nats://nats1:4222,nats://nats2:4222,nats://nats3:4222",
).split(",")
DB_URL = os.getenv("DB_URL", "postgresql://root@db-lb:26257/nidh")
RECORD_COLUMNS = 9
INSERT_COLUMNS = """
    record_id, sensor_id, facility_id, temp_c, ts, temperature, recorded_at,
    status, record_hash
"""


async def configure_db_connection(conn):
    await conn.execute("SET multiple_active_portals_enabled = true")


def _record_hash(record):
    encoded = json.dumps(
        record,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode()
    return hashlib.sha256(encoded).hexdigest()


def _parse_record(msg):
    raw_payload = msg.data.decode(errors="replace")
    try:
        record = json.loads(raw_payload)
    except ValueError as exc:
        raise ValueError("Invalid JSON payload") from exc
    if not isinstance(record, dict):
        raise ValueError("Message must contain a JSON object")

    required = ["sensor_id", "facility_id"]
    missing = [field for field in required if field not in record]
    if missing:
        raise ValueError(f"Missing field: {missing[0]}")

    record_hash = _record_hash(record)
    sensor_id = record["sensor_id"]
    if not isinstance(sensor_id, str) or not re.fullmatch(
        r"SYN-SENSOR-\d{4}", sensor_id
    ):
        raise ValueError("Invalid synthetic sensor ID")
    if not 1 <= int(sensor_id[-4:]) <= 3200:
        raise ValueError("Sensor ID is outside the synthetic range")
    facility_id = record["facility_id"]
    if not isinstance(facility_id, str) or not (
        re.fullmatch(r"F\d{4}", facility_id)
        or re.fullmatch(r"SYN-FAC-\d{3}", facility_id)
    ):
        raise ValueError("Invalid facility ID")
    if facility_id.startswith("F") and not 1 <= int(facility_id[1:]) <= 3200:
        raise ValueError("Facility ID is outside the synthetic range")

    try:
        record_id = UUID(
            str(
                record.get("record_id")
                or (msg.headers or {}).get("NIDH-Record-ID")
            )
        )
        timestamp_value = record.get("ts", record.get("recorded_at"))
        temperature_value = record.get("temp_c", record.get("temperature"))
        if timestamp_value is None or temperature_value is None:
            raise ValueError
        recorded_at = datetime.fromisoformat(
            str(timestamp_value).replace("Z", "+00:00")
        )
        temperature = float(temperature_value)
    except (ValueError, TypeError) as exc:
        raise ValueError("Invalid record ID, timestamp, or temperature") from exc

    if recorded_at.tzinfo is None or recorded_at.utcoffset() is None:
        raise ValueError("Sensor timestamp must include a timezone")
    if not math.isfinite(temperature) or not -30 <= temperature <= 60:
        raise ValueError("Temperature outside plausible sensor range")

    return {
        "message": msg,
        "record": record,
        "record_id": record_id,
        "sensor_id": sensor_id,
        "facility_id": facility_id,
        "temp_c": temperature,
        "ts": recorded_at,
        "temperature": temperature,
        "recorded_at": recorded_at,
        "status": "NORMAL" if 2 <= temperature <= 8 else "ALERT",
        "record_hash": record_hash,
    }


def _ledger_update(msg, status):
    headers = msg.headers or {}
    batch_key = headers.get("NIDH-Batch-Key")
    record_index = headers.get("NIDH-Batch-Index")
    if batch_key is None or record_index is None:
        return None
    return batch_key, int(record_index), status


async def process_batch(messages, pool):
    valid_records = []
    rejected_records = []
    for msg in messages:
        try:
            valid_records.append(_parse_record(msg))
        except (ValueError, TypeError, KeyError, AttributeError) as exc:
            raw_payload = msg.data.decode(errors="replace")
            try:
                record_data = json.loads(raw_payload)
            except ValueError:
                record_data = {"raw_payload": raw_payload}
            rejected_records.append((msg, record_data, str(exc)))

    status_by_message_id = {}
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                inserted_ids = set()
                if valid_records:
                    params = []
                    value_groups = []
                    for entry in valid_records:
                        first = len(params) + 1
                        value_groups.append(
                            "(" + ", ".join(
                                f"${position}"
                                for position in range(first, first + RECORD_COLUMNS)
                            ) + ")"
                        )
                        params.extend(
                            [
                                entry["record_id"],
                                entry["sensor_id"],
                                entry["facility_id"],
                                entry["temp_c"],
                                entry["ts"],
                                entry["temperature"],
                                entry["recorded_at"],
                                entry["status"],
                                entry["record_hash"],
                            ]
                        )
                    inserted = await conn.fetch(
                        f"""
                        INSERT INTO temperature_records ({INSERT_COLUMNS})
                        VALUES {", ".join(value_groups)}
                        ON CONFLICT (record_id) DO NOTHING
                        RETURNING record_id
                        """,
                        *params,
                    )
                    inserted_ids = {row["record_id"] for row in inserted}

                    existing = {}
                    duplicate_ids = [
                        entry["record_id"]
                        for entry in valid_records
                        if entry["record_id"] not in inserted_ids
                    ]
                    if duplicate_ids:
                        rows = await conn.fetch(
                            """
                            SELECT record_id, record_hash
                            FROM temperature_records
                            WHERE record_id = ANY($1::UUID[])
                            """,
                            duplicate_ids,
                        )
                        existing = {
                            row["record_id"]: row["record_hash"]
                            for row in rows
                        }

                    sensor_totals = {}
                    for entry in valid_records:
                        record_id = entry["record_id"]
                        if record_id in inserted_ids:
                            totals = sensor_totals.setdefault(
                                entry["sensor_id"], [0, 0]
                            )
                            totals[0] += 1
                            totals[1] += entry["status"] == "ALERT"
                            status_by_message_id[id(entry["message"])] = "stored"
                        elif existing.get(record_id) == entry["record_hash"]:
                                status_by_message_id[id(entry["message"])] = "stored"
                        elif record_id in existing:
                            rejected_records.append(
                                (
                                    entry["message"],
                                    entry["record"],
                                    "Conflicting payload for an existing temperature record UUID",
                                )
                            )
                            status_by_message_id[id(entry["message"])] = "rejected"
                        else:
                            raise RuntimeError(
                                "Temperature insert conflict did not match a known record"
                            )

                    if sensor_totals:
                        await conn.executemany(
                            """
                            INSERT INTO temperature_sensor_summary
                                (sensor_id, total_readings, alert_readings)
                            VALUES ($1, $2, $3)
                            ON CONFLICT (sensor_id) DO UPDATE SET
                                total_readings = temperature_sensor_summary.total_readings
                                    + excluded.total_readings,
                                alert_readings = temperature_sensor_summary.alert_readings
                                    + excluded.alert_readings,
                                updated_at = now()
                            """,
                            [
                                (sensor_id, totals[0], totals[1])
                                for sensor_id, totals in sensor_totals.items()
                            ],
                        )

                if rejected_records:
                    await conn.executemany(
                        """
                        INSERT INTO rejected_records (record_data, rejection_reason)
                        VALUES ($1::JSONB, $2)
                        """,
                        [
                            (json.dumps(data, default=str), reason)
                            for _, data, reason in rejected_records
                        ],
                    )
                    for msg, _, _ in rejected_records:
                        status_by_message_id[id(msg)] = "rejected"

                ledger_updates = []
                for msg in messages:
                    update = _ledger_update(msg, status_by_message_id[id(msg)])
                    if update is not None:
                        ledger_updates.append(update)
                if ledger_updates:
                    await conn.executemany(
                        """
                        UPDATE ingestion_batch_records
                        SET status = $3
                        WHERE idempotency_key = $1 AND record_index = $2
                        """,
                        ledger_updates,
                    )
    except Exception as exc:
        print(f"TEMPERATURE BATCH ERROR: {exc}", flush=True)
        for msg in messages:
            await msg.nak()
        return

    for msg in messages:
        try:
            await msg.ack()
        except Exception as exc:
            print(f"TEMPERATURE ACK ERROR: {exc}", flush=True)

    for _, _, reason in rejected_records:
        print(f"TEMPERATURE REJECTED: {reason}", flush=True)
    if valid_records:
        print(
            f"TEMPERATURE BATCH STORED: {len(valid_records)} readings",
            flush=True,
        )


async def main():
    pool = await asyncpg.create_pool(
        DB_URL,
        ssl=False,
        min_size=1,
        max_size=5,
        init=configure_db_connection,
    )
    nc = await nats.connect(NATS_URLS)
    js = nc.jetstream()
    sub = await js.pull_subscribe(
        "temperature.>",
        durable="temperature_processor_all",
        stream="TEMPERATURE",
    )

    print("Batched temperature processor running.", flush=True)
    try:
        while True:
            try:
                messages = await sub.fetch(batch=100, timeout=1)
                await process_batch(messages, pool)
            except NATSTimeoutError:
                continue
    finally:
        await nc.close()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
