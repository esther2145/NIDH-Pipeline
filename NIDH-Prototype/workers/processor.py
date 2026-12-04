import asyncio
import hashlib
import json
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

PARTITIONS = [
    ("vaccination.p0", "VACCINATION_P0", "processor_p0"),
    ("vaccination.p1", "VACCINATION_P1", "processor_p1"),
    ("vaccination.p2", "VACCINATION_P2", "processor_p2"),
]

VALID_VACCINES = {"BCG", "OPV", "PENTA", "PCV", "ROTA", "IPV", "MCV"}
BATCH_SIZE = int(os.getenv("VACCINATION_BATCH_SIZE", "100"))
MAX_TRANSACTION_ATTEMPTS = 5
RECORD_COLUMNS = 14
INSERT_COLUMNS = """
    record_id, child_id, district_id, district, facility_id,
    vaccine_code, dose_no, vaccination_date, batch_no,
    device_id, administered_at, device_ts, payload, record_hash
"""


def validate_record(record):
    required = [
        "record_id", "child_id", "district_id", "facility_id",
        "vaccine_code", "dose_no", "batch_no", "device_id",
        "administered_at", "device_ts", "payload",
    ]

    for field in required:
        if field not in record:
            return False, f"Missing field: {field}"

    if len(
        json.dumps(
            record,
            separators=(",", ":"),
            ensure_ascii=True,
        ).encode()
    ) != 1024:
        return False, "Vaccination record must serialize to 1,024 bytes"

    try:
        record["record_id"] = UUID(str(record["record_id"]))
    except (ValueError, TypeError):
        return False, "Invalid record UUID"

    if not re.fullmatch(r"SYN-\d{10}", str(record["child_id"])):
        return False, "Invalid synthetic child ID"
    if not 0 <= int(record["child_id"][4:]) < 1_000_000:
        return False, "Child ID is outside the synthetic pool"
    if not re.fullmatch(r"D\d{3}", str(record["district_id"])):
        return False, "Invalid synthetic district ID"
    if not 1 <= int(record["district_id"][1:]) <= 150:
        return False, "District ID is outside the synthetic range"
    if not re.fullmatch(r"F\d{4}", str(record["facility_id"])):
        return False, "Invalid synthetic facility ID"
    if not 1 <= int(record["facility_id"][1:]) <= 3200:
        return False, "Facility ID is outside the synthetic range"
    if record["vaccine_code"] not in VALID_VACCINES:
        return False, "Invalid vaccine code"
    if not isinstance(record["dose_no"], int) or not 1 <= record["dose_no"] <= 3:
        return False, "Invalid dose number"
    if not re.fullmatch(r"SYN-BATCH-\d{6}", str(record["batch_no"])):
        return False, "Invalid synthetic batch number"
    device_id = str(record["device_id"])
    if not re.fullmatch(r"SYN-DEVICE-\d{4}", device_id):
        return False, "Invalid synthetic device ID"
    if not 1 <= int(device_id[-4:]) <= 3200:
        return False, "Device ID is outside the synthetic range"
    if not isinstance(record["payload"], str) or len(record["payload"]) > 1024:
        return False, "Invalid payload"

    for field in ("administered_at", "device_ts"):
        try:
            timestamp = datetime.fromisoformat(
                str(record[field]).replace("Z", "+00:00")
            )
        except (ValueError, TypeError):
            return False, f"Invalid {field} timestamp"
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            return False, f"{field} timestamp must include a timezone"
        record[field] = timestamp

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


def _ledger_update(msg, status):
    headers = msg.headers or {}
    batch_key = headers.get("NIDH-Batch-Key")
    record_index = headers.get("NIDH-Batch-Index")
    if batch_key is None or record_index is None:
        return None
    return batch_key, int(record_index), status


def _parse_and_validate(msg):
    raw_payload = msg.data.decode(errors="replace")
    try:
        record = json.loads(raw_payload)
    except ValueError:
        return None, {"raw_payload": raw_payload}, "Invalid JSON payload"

    if not isinstance(record, dict):
        return None, {"raw_payload": raw_payload}, "Message must contain a JSON object"

    record_hash = _record_hash(record)
    valid, reason = validate_record(record)
    if not valid:
        return None, record, reason

    return {
        "message": msg,
        "record": record,
        "record_hash": record_hash,
        "logical_key": (
            record["child_id"],
            record["vaccine_code"],
            record["dose_no"],
        ),
    }, None, None


async def _insert_vaccination_batch(conn, entries):
    if not entries:
        return set()
    params = []
    value_groups = []
    for entry in entries:
        record = entry["record"]
        first = len(params) + 1
        value_groups.append(
            "(" + ", ".join(
                f"${position}"
                for position in range(first, first + RECORD_COLUMNS)
            ) + ")"
        )
        params.extend(
            [
                record["record_id"],
                record["child_id"],
                record["district_id"],
                record["district_id"],
                record["facility_id"],
                record["vaccine_code"],
                record["dose_no"],
                record["administered_at"].date(),
                record["batch_no"],
                record["device_id"],
                record["administered_at"],
                record["device_ts"],
                record["payload"],
                entry["record_hash"],
            ]
        )
    rows = await conn.fetch(
        f"""
        INSERT INTO vaccination_records ({INSERT_COLUMNS})
        VALUES {", ".join(value_groups)}
        ON CONFLICT DO NOTHING
        RETURNING record_id
        """,
        *params,
    )
    return {row["record_id"] for row in rows}


async def process_batch(messages, pool):
    if not messages:
        return

    parsed_valid = []
    rejected_records = []
    for msg in messages:
        entry, bad_record, reason = _parse_and_validate(msg)
        if entry is not None:
            parsed_valid.append(entry)
        else:
            rejected_records.append((msg, bad_record, reason))

    status_by_message_id = {}
    candidate_entries = []
    seen_record_ids = {}
    seen_logical_keys = set()

    for entry in parsed_valid:
        record = entry["record"]
        record_id = record["record_id"]
        logical_key = entry["logical_key"]

        if record_id in seen_record_ids:
            if seen_record_ids[record_id] == entry["record_hash"]:
                status_by_message_id[id(entry["message"])] = "stored"
            else:
                rejected_records.append(
                    (
                        entry["message"],
                        record,
                        "Conflicting payload for an existing record UUID",
                    )
                )
            continue

        if logical_key in seen_logical_keys:
            rejected_records.append(
                (
                    entry["message"],
                    record,
                    "Logical duplicate for child, vaccine, and dose",
                )
            )
            continue

        seen_record_ids[record_id] = entry["record_hash"]
        seen_logical_keys.add(logical_key)
        candidate_entries.append(entry)

    try:
        for attempt in range(MAX_TRANSACTION_ATTEMPTS):
            batch_rejected = list(rejected_records)
            batch_statuses = dict(status_by_message_id)
            stored_count = 0
            duplicate_count = len(status_by_message_id)

            try:
                async with pool.acquire() as conn:
                    async with conn.transaction():
                        to_insert = []
                        if candidate_entries:
                            candidate_ids = [
                                entry["record"]["record_id"]
                                for entry in candidate_entries
                            ]
                            candidate_children = list(
                                {
                                    entry["record"]["child_id"]
                                    for entry in candidate_entries
                                }
                            )
                            existing_by_id = {
                                row["record_id"]: row["record_hash"]
                                for row in await conn.fetch(
                                    """
                                    SELECT record_id, record_hash
                                    FROM vaccination_records
                                    WHERE record_id = ANY($1::UUID[])
                                    """,
                                    candidate_ids,
                                )
                            }
                            existing_logical = {
                                (
                                    row["child_id"],
                                    row["vaccine_code"],
                                    row["dose_no"],
                                )
                                for row in await conn.fetch(
                                    """
                                    SELECT child_id, vaccine_code, dose_no
                                    FROM vaccination_records
                                    WHERE child_id = ANY($1::STRING[])
                                    """,
                                    candidate_children,
                                )
                            }

                            for entry in candidate_entries:
                                record = entry["record"]
                                record_id = record["record_id"]
                                if record_id in existing_by_id:
                                    if existing_by_id[record_id] == entry["record_hash"]:
                                        batch_statuses[id(entry["message"])] = "stored"
                                        duplicate_count += 1
                                    else:
                                        batch_rejected.append(
                                            (
                                                entry["message"],
                                                record,
                                                "Conflicting payload for an existing record UUID",
                                            )
                                        )
                                elif entry["logical_key"] in existing_logical:
                                    batch_rejected.append(
                                        (
                                            entry["message"],
                                            record,
                                            "Logical duplicate for child, vaccine, and dose",
                                        )
                                    )
                                else:
                                    to_insert.append(entry)

                            inserted_ids = await _insert_vaccination_batch(
                                conn, to_insert
                            )
                            stored_count = len(inserted_ids)
                            for entry in to_insert:
                                record = entry["record"]
                                record_id = record["record_id"]
                                if record_id in inserted_ids:
                                    batch_statuses[id(entry["message"])] = "stored"
                                else:
                                    stored_hash = await conn.fetchval(
                                        "SELECT record_hash FROM vaccination_records WHERE record_id = $1",
                                        record_id,
                                    )
                                    if stored_hash == entry["record_hash"]:
                                        batch_statuses[id(entry["message"])] = "stored"
                                        duplicate_count += 1
                                    elif stored_hash is not None:
                                        batch_rejected.append(
                                            (
                                                entry["message"],
                                                record,
                                                "Conflicting payload for an existing record UUID",
                                            )
                                        )
                                    else:
                                        batch_rejected.append(
                                            (
                                                entry["message"],
                                                record,
                                                "Logical duplicate for child, vaccine, and dose",
                                            )
                                        )

                        if batch_rejected:
                            await conn.executemany(
                                """
                                INSERT INTO rejected_records (record_data, rejection_reason)
                                VALUES ($1::JSONB, $2)
                                """,
                                [
                                    (json.dumps(data, default=str), reason)
                                    for _, data, reason in batch_rejected
                                ],
                            )
                            for msg, _, _ in batch_rejected:
                                batch_statuses[id(msg)] = "rejected"

                        ledger_updates = []
                        for msg in messages:
                            update = _ledger_update(msg, batch_statuses[id(msg)])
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
                break
            except asyncpg.exceptions.SerializationError:
                if attempt + 1 == MAX_TRANSACTION_ATTEMPTS:
                    raise
                await asyncio.sleep(min(0.05 * (2**attempt), 0.5))
    except Exception as exc:
        print(f"PROCESSING ERROR: {exc}", flush=True)
        for msg in messages:
            try:
                await msg.nak()
            except Exception as nak_exc:
                print(f"NAK ERROR: {nak_exc}", flush=True)
        return

    for msg in messages:
        try:
            await msg.ack()
        except Exception as exc:
            print(f"ACK ERROR: {exc}", flush=True)

    for _, _, reason in batch_rejected:
        print(f"REJECTED: {reason}", flush=True)
    if stored_count or duplicate_count:
        print(
            f"PROCESSED BATCH: {stored_count} stored, {duplicate_count} duplicates skipped",
            flush=True,
        )


async def consume_partition(sub, stream, pool):
    print(f"Subscribed to {stream}", flush=True)
    while True:
        try:
            messages = await sub.fetch(batch=BATCH_SIZE, timeout=1)
            await process_batch(messages, pool)
        except NATSTimeoutError:
            continue


async def main():
    print("Connecting to CockroachDB...", flush=True)
    pool = await asyncpg.create_pool(
        dsn=DB_URL,
        ssl=False,
        min_size=1,
        max_size=6,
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
        subscriptions.append((sub, stream))

    print("Vaccination processor is running.", flush=True)
    try:
        await asyncio.gather(
            *(consume_partition(sub, stream, pool) for sub, stream in subscriptions)
        )
    finally:
        await nc.close()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
