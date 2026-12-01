import asyncio
import hashlib
import json
import os
import re
from datetime import date
from uuid import UUID

import asyncpg
import nats
from nats.errors import TimeoutError as NATSTimeoutError

NATS_URLS = os.getenv(
    "NATS_URL",
    "nats://nats1:4222,nats://nats2:4222,nats://nats3:4222",
).split(",")
DB_URL = os.getenv("DB_URL", "postgresql://root@db-lb:26257/nidh")

PARTITIONS = [
    ("vaccination.p0", "VACCINATION_P0", "processor_p0"),
    ("vaccination.p1", "VACCINATION_P1", "processor_p1"),
    ("vaccination.p2", "VACCINATION_P2", "processor_p2"),
]

VALID_VACCINES = {"BCG", "OPV", "PENTA", "PCV", "ROTA", "IPV", "MCV"}


def validate_record(record):
    required = [
        "record_id", "child_id", "district", "facility_id",
        "vaccine_code", "dose_no", "vaccination_date",
    ]

    for field in required:
        if field not in record:
            return False, f"Missing field: {field}"

    try:
        record["record_id"] = UUID(str(record["record_id"]))
    except (ValueError, TypeError):
        return False, "Invalid record UUID"

    if not re.fullmatch(r"SYN-\d{10}", str(record["child_id"])):
        return False, "Invalid synthetic child ID"
    if record["vaccine_code"] not in VALID_VACCINES:
        return False, "Invalid vaccine code"
    if not isinstance(record["dose_no"], int) or not 1 <= record["dose_no"] <= 3:
        return False, "Invalid dose number"

    try:
        record["vaccination_date"] = date.fromisoformat(
            record["vaccination_date"]
        )
    except (ValueError, TypeError):
        return False, "Invalid vaccination date"

    return True, "Valid"


def _record_hash(record):
    encoded = json.dumps(
        record,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode()
    return hashlib.sha256(encoded).hexdigest()


async def configure_db_connection(conn):
    await conn.execute("SET multiple_active_portals_enabled = true")


async def save_rejected(pool, record, reason):
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO rejected_records (record_data, rejection_reason)
            VALUES ($1::JSONB, $2)
            """,
            json.dumps(record, default=str),
            reason,
        )


async def save_valid(pool, record, record_hash):
    async with pool.acquire() as conn:
        async with conn.transaction():
            inserted = await conn.fetchval(
                """
                INSERT INTO vaccination_records
                    (record_id, child_id, district, facility_id,
                     vaccine_code, dose_no, vaccination_date, record_hash)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT DO NOTHING
                RETURNING record_id
                """,
                record["record_id"],
                record["child_id"],
                record["district"],
                record["facility_id"],
                record["vaccine_code"],
                record["dose_no"],
                record["vaccination_date"],
                record_hash,
            )
            if inserted:
                return "inserted"

            stored_hash = await conn.fetchval(
                "SELECT record_hash FROM vaccination_records WHERE record_id = $1",
                record["record_id"],
            )
            if stored_hash is not None:
                return "duplicate" if stored_hash == record_hash else "conflict"

            logical_duplicate = await conn.fetchval(
                """
                SELECT record_id FROM vaccination_records
                WHERE child_id = $1 AND vaccine_code = $2 AND dose_no = $3
                """,
                record["child_id"],
                record["vaccine_code"],
                record["dose_no"],
            )
            if logical_duplicate is not None:
                return "logical_duplicate"
            raise RuntimeError("Insert conflict did not match a known vaccination record")


async def mark_batch_record(msg, pool, status):
    headers = msg.headers or {}
    batch_key = headers.get("NIDH-Batch-Key")
    record_index = headers.get("NIDH-Batch-Index")
    if batch_key is None or record_index is None:
        return
    async with pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE ingestion_batch_records
            SET status = $3
            WHERE idempotency_key = $1 AND record_index = $2
            """,
            batch_key,
            int(record_index),
            status,
        )


async def process_message(msg, pool):
    try:
        raw_payload = msg.data.decode(errors="replace")
        try:
            record = json.loads(raw_payload)
        except ValueError:
            record = {"raw_payload": raw_payload}
            await save_rejected(pool, record, "Invalid JSON payload")
            await mark_batch_record(msg, pool, "rejected")
            await msg.ack()
            return

        if not isinstance(record, dict):
            record = {"raw_payload": raw_payload}
            await save_rejected(pool, record, "Message must contain a JSON object")
            await mark_batch_record(msg, pool, "rejected")
            await msg.ack()
            return

        record_hash = _record_hash(record)
        valid, reason = validate_record(record)

        if valid:
            outcome = await save_valid(pool, record, record_hash)
            if outcome in {"conflict", "logical_duplicate"}:
                reason = (
                    "Logical duplicate for child, vaccine, and dose"
                    if outcome == "logical_duplicate"
                    else "Conflicting payload for an existing record UUID"
                )
                await save_rejected(pool, record, reason)
                await mark_batch_record(msg, pool, "rejected")
                print(f"REJECTED: {reason}", flush=True)
            else:
                await mark_batch_record(msg, pool, "stored")
                label = "PROCESSED" if outcome == "inserted" else "DUPLICATE SKIPPED"
                print(f"{label}: {record['record_id']}", flush=True)
        else:
            await save_rejected(pool, record, reason)
            await mark_batch_record(msg, pool, "rejected")
            print(f"REJECTED: {reason}", flush=True)

        await msg.ack()
    except Exception as exc:
        print(f"PROCESSING ERROR: {exc}", flush=True)
        await msg.nak()


async def main():
    print("Connecting to CockroachDB...", flush=True)
    pool = await asyncpg.create_pool(
        dsn=DB_URL,
        ssl=False,
        min_size=1,
        max_size=3,
        init=configure_db_connection,
    )
    print("Connected to CockroachDB.", flush=True)

    nc = await nats.connect(NATS_URLS)
    js = nc.jetstream()
    print("Connected to NATS JetStream.", flush=True)

    subscriptions = []
    for subject, stream, durable in PARTITIONS:
        sub = await js.pull_subscribe(
            subject,
            durable=durable,
            stream=stream,
        )
        subscriptions.append(sub)
        print(f"Subscribed to {stream}", flush=True)

    print("Vaccination processor is running.", flush=True)
    try:
        while True:
            for sub in subscriptions:
                try:
                    messages = await sub.fetch(batch=10, timeout=1)
                    for msg in messages:
                        await process_message(msg, pool)
                except NATSTimeoutError:
                    continue
            await asyncio.sleep(0.1)
    finally:
        await nc.close()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
