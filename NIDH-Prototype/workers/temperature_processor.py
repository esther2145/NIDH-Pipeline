import asyncio
import hashlib
import json
import os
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


async def process_temperature(msg, pool):
    record = {}
    try:
        record = json.loads(msg.data.decode())
        if not isinstance(record, dict):
            raise ValueError("Message must contain a JSON object")
        required = ["record_id", "facility_id", "temperature", "recorded_at"]
        for field in required:
            if field not in record:
                raise ValueError(f"Missing field: {field}")

        record_hash = hashlib.sha256(
            json.dumps(
                record,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=True,
            ).encode()
        ).hexdigest()
        record["record_id"] = UUID(record["record_id"])
        record["recorded_at"] = datetime.fromisoformat(
            record["recorded_at"].replace("Z", "+00:00")
        )
        temperature = float(record["temperature"])
        if not -30 <= temperature <= 60:
            raise ValueError("Temperature outside plausible sensor range")
        status = "NORMAL" if 2 <= temperature <= 8 else "ALERT"

        conflict = False
        async with pool.acquire() as conn:
            async with conn.transaction():
                inserted = await conn.fetchval(
                    """
                    INSERT INTO temperature_records
                        (record_id, facility_id, temperature, recorded_at,
                         status, record_hash)
                    VALUES ($1, $2, $3, $4, $5, $6)
                    ON CONFLICT (record_id) DO NOTHING
                    RETURNING record_id
                    """,
                    record["record_id"],
                    record["facility_id"],
                    temperature,
                    record["recorded_at"],
                    status,
                    record_hash,
                )
                if not inserted:
                    stored_hash = await conn.fetchval(
                        "SELECT record_hash FROM temperature_records WHERE record_id = $1",
                        record["record_id"],
                    )
                    conflict = stored_hash != record_hash

        if conflict:
            reason = "Conflicting payload for an existing temperature record UUID"
            await save_rejected(pool, record, reason)
            await mark_batch_record(msg, pool, "rejected")
            print(f"TEMPERATURE REJECTED: {reason}", flush=True)
        else:
            await mark_batch_record(msg, pool, "stored")
        print(
            f"TEMPERATURE SAVED: {temperature} C - {status}",
            flush=True,
        )
        await msg.ack()
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        await save_rejected(pool, record, str(exc))
        await mark_batch_record(msg, pool, "rejected")
        print(f"TEMPERATURE REJECTED: {exc}", flush=True)
        await msg.ack()
    except Exception as exc:
        print(f"TEMPERATURE ERROR: {exc}", flush=True)
        await msg.nak()


async def main():
    pool = await asyncpg.create_pool(
        DB_URL,
        ssl=False,
        min_size=1,
        max_size=2,
    )
    nc = await nats.connect(NATS_URLS)
    js = nc.jetstream()
    sub = await js.pull_subscribe(
        "temperature.readings",
        durable="temperature_processor",
        stream="TEMPERATURE",
    )

    print("Temperature processor running.", flush=True)
    try:
        while True:
            try:
                messages = await sub.fetch(batch=10, timeout=2)
                for msg in messages:
                    await process_temperature(msg, pool)
            except NATSTimeoutError:
                continue
    finally:
        await nc.close()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
