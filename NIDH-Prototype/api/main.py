import asyncio
import hashlib
import hmac
import json
import logging
import math
import os
import re
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Awaitable, Callable
from uuid import NAMESPACE_URL, UUID, uuid5

import asyncpg
import nats
from redis.asyncio import Redis
from redis.exceptions import LockError
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, Field, field_validator, model_validator
from prometheus_fastapi_instrumentator import Instrumentator

logger = logging.getLogger("nidh.api")
security = HTTPBasic(auto_error=False)
nc = None
js = None
db_pool = None
redis_cache: Redis | None = None
audit_queue: asyncio.Queue[tuple[str, str | None, str, str]] | None = None
audit_task: asyncio.Task | None = None

NATS_SERVERS = os.getenv(
    "NATS_SERVERS",
    "nats://localhost:4222",
).split(",")
DB_URL = os.getenv("DB_URL", "postgresql://root@localhost:26257/nidh")
DB_POOL_MAX_SIZE = int(os.getenv("DB_POOL_MAX_SIZE", "20"))
MAX_IDEMPOTENCY_KEY_LENGTH = 128
CACHE_TTL_SECONDS = 10
CACHE_STALE_TTL_SECONDS = 60
CACHE_COLD_MISS_WAIT_SECONDS = 10
MAX_BATCH_TRANSACTION_ATTEMPTS = 5
TRANSIENT_DB_ERRORS = (
    asyncpg.exceptions.SerializationError,
    asyncpg.exceptions.ConnectionDoesNotExistError,
    asyncpg.exceptions.PostgresConnectionError,
    asyncpg.exceptions.InterfaceError,
    ConnectionResetError,
    OSError,
)
AUDIT_QUEUE_MAX_SIZE = 10_000
AUDIT_BATCH_SIZE = 100
AUDIT_FLUSH_INTERVAL_SECONDS = 0.25


class TemperatureRecord(BaseModel):
    sensor_id: str = Field(pattern=r"^SYN-SENSOR-\d{4}$")
    facility_id: str = Field(pattern=r"^F\d{4}$")
    temp_c: float
    ts: datetime

    @field_validator("facility_id")
    @classmethod
    def facility_in_synthetic_range(cls, value: str) -> str:
        if not 1 <= int(value[1:]) <= 3200:
            raise ValueError("Facility ID must be between F0001 and F3200")
        return value

    @field_validator("sensor_id")
    @classmethod
    def sensor_in_synthetic_range(cls, value: str) -> str:
        if not 1 <= int(value[-4:]) <= 3200:
            raise ValueError("Sensor ID must be between SYN-SENSOR-0001 and SYN-SENSOR-3200")
        return value

    @field_validator("temp_c")
    @classmethod
    def temperature_in_plausible_range(cls, value: float) -> float:
        if not math.isfinite(value) or not -30 <= value <= 60:
            raise ValueError("Temperature outside plausible sensor range")
        return value

    @field_validator("ts")
    @classmethod
    def timestamp_must_include_timezone(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Sensor timestamp must include a timezone")
        return value


class TemperatureBatch(BaseModel):
    records: list[TemperatureRecord] = Field(min_length=1, max_length=500)


class VaccinationRecord(BaseModel):
    record_id: UUID
    child_id: str = Field(pattern=r"^SYN-\d{10}$")
    district_id: str = Field(pattern=r"^D\d{3}$")
    facility_id: str = Field(pattern=r"^F\d{4}$")
    vaccine_code: str = Field(
        pattern=r"^(BCG|OPV|PENTA|PCV|ROTA|IPV|MCV)$"
    )
    dose_no: int = Field(ge=1, le=3)
    batch_no: str = Field(pattern=r"^SYN-BATCH-\d{6}$")
    device_id: str = Field(pattern=r"^SYN-DEVICE-\d{4}$")
    administered_at: datetime
    device_ts: datetime
    payload: str = Field(max_length=1024)

    @field_validator("child_id")
    @classmethod
    def child_in_synthetic_pool(cls, value: str) -> str:
        if int(value[4:]) >= 1_000_000:
            raise ValueError("Child ID is outside the synthetic pool")
        return value

    @field_validator("district_id")
    @classmethod
    def district_in_synthetic_range(cls, value: str) -> str:
        if not 1 <= int(value[1:]) <= 150:
            raise ValueError("District ID must be between D001 and D150")
        return value

    @field_validator("facility_id")
    @classmethod
    def facility_in_synthetic_range(cls, value: str) -> str:
        if not 1 <= int(value[1:]) <= 3200:
            raise ValueError("Facility ID must be between F0001 and F3200")
        return value

    @field_validator("device_id")
    @classmethod
    def device_in_synthetic_range(cls, value: str) -> str:
        if not 1 <= int(value[-4:]) <= 3200:
            raise ValueError("Device ID must be between SYN-DEVICE-0001 and SYN-DEVICE-3200")
        return value

    @field_validator("administered_at", "device_ts")
    @classmethod
    def timestamps_must_include_timezone(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Vaccination timestamps must include a timezone")
        return value

    @model_validator(mode="after")
    def serialized_record_is_one_kilobyte(self):
        serialized = json.dumps(
            self.model_dump(mode="json"),
            separators=(",", ":"),
            ensure_ascii=True,
        ).encode()
        if len(serialized) != 1024:
            raise ValueError("Vaccination record must serialize to 1,024 bytes")
        return self


class BatchRequest(BaseModel):
    records: list[VaccinationRecord] = Field(min_length=1, max_length=500)


def _read_accounts() -> dict[str, dict[str, str]]:
    return {
        os.getenv("NIDH_DISTRICT_READER_USERNAME", "district-reader-demo"): {
            "password": os.getenv(
                "NIDH_DISTRICT_READER_PASSWORD", "district-demo-only"
            ),
            "role": "district_reader",
            "district": os.getenv("NIDH_DISTRICT_READER_DISTRICT", "D001"),
        },
        os.getenv("NIDH_NATIONAL_ANALYST_USERNAME", "national-analyst-demo"): {
            "password": os.getenv(
                "NIDH_NATIONAL_ANALYST_PASSWORD", "analyst-demo-only"
            ),
            "role": "national_analyst",
            "district": "",
        },
    }


async def _flush_audit_batch(
    batch: list[tuple[str, str | None, str, str]],
) -> None:
    if not batch or db_pool is None:
        return
    async with db_pool.acquire() as conn:
        await conn.executemany(
            """
            INSERT INTO read_audit_log (username, role, endpoint, outcome)
            VALUES ($1, $2, $3, $4)
            """,
            batch,
        )


async def _audit_flush_loop() -> None:
    while audit_queue is not None:
        try:
            first = await asyncio.wait_for(
                audit_queue.get(),
                timeout=AUDIT_FLUSH_INTERVAL_SECONDS,
            )
        except asyncio.TimeoutError:
            continue
        except asyncio.CancelledError:
            break

        batch = [first]
        while len(batch) < AUDIT_BATCH_SIZE:
            try:
                batch.append(audit_queue.get_nowait())
            except asyncio.QueueEmpty:
                break

        try:
            await _flush_audit_batch(batch)
        except Exception:
            logger.exception("Failed to flush read audit batch")


async def _write_audit(
    username: str,
    role: str | None,
    endpoint: str,
    outcome: str,
) -> None:
    if db_pool is None:
        raise HTTPException(status_code=503, detail="Audit store unavailable")
    entry = (username[:128], role, endpoint, outcome)
    if outcome == "allowed" and audit_queue is not None:
        try:
            audit_queue.put_nowait(entry)
            return
        except asyncio.QueueFull:
            pass
    await db_pool.execute(
        """
        INSERT INTO read_audit_log (username, role, endpoint, outcome)
        VALUES ($1, $2, $3, $4)
        """,
        *entry,
    )


async def require_reader(
    request: Request,
    credentials: HTTPBasicCredentials | None = Depends(security),
) -> dict[str, str]:
    username = credentials.username if credentials else "anonymous"
    account = _read_accounts().get(username)
    if (
        account is None
        or credentials is None
        or not hmac.compare_digest(credentials.password, account["password"])
    ):
        await _write_audit(username, None, request.url.path, "denied")
        raise HTTPException(
            status_code=401,
            detail="Invalid read credentials",
            headers={"WWW-Authenticate": "Basic"},
        )
    return {"username": username, **account}


async def _authorize_read(
    request: Request,
    principal: dict[str, str],
    allowed_roles: set[str],
) -> None:
    outcome = "allowed" if principal["role"] in allowed_roles else "denied"
    await _write_audit(
        principal["username"],
        principal["role"],
        request.url.path,
        outcome,
    )
    if outcome == "denied":
        raise HTTPException(status_code=403, detail="Insufficient read role")


def _json_hash(value: Any) -> str:
    encoded = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode()
    return hashlib.sha256(encoded).hexdigest()


def _partition(record: dict[str, Any]) -> int:
    digest = hashlib.sha256(record["child_id"].encode()).hexdigest()
    return int(digest, 16) % 3


def _temperature_partition(record: dict[str, Any]) -> int:
    digest = hashlib.sha256(record["sensor_id"].encode()).hexdigest()
    return int(digest, 16) % 6


async def _configure_db_connection(conn: asyncpg.Connection) -> None:
    await conn.execute("SET multiple_active_portals_enabled = true")


async def _cached_response(
    key: str,
    load: Callable[[], Awaitable[dict[str, Any]]],
) -> dict[str, Any]:
    if redis_cache is None:
        raise HTTPException(status_code=503, detail="Analytics cache unavailable")

    cached = await redis_cache.get(key)
    if cached is not None:
        return json.loads(cached)

    stale_key = f"stale:{key}"
    lock = redis_cache.lock(
        f"refresh:{key}",
        timeout=60,
    )
    if await lock.acquire(blocking=False):
        try:
            cached = await redis_cache.get(key)
            if cached is not None:
                return json.loads(cached)

            result = await load()
            serialized = json.dumps(result, default=str)
            await redis_cache.set(
                stale_key,
                serialized,
                ex=CACHE_STALE_TTL_SECONDS,
            )
            await redis_cache.set(key, serialized, ex=CACHE_TTL_SECONDS)
            return result
        finally:
            try:
                await lock.release()
            except LockError:
                logger.warning("Analytics cache refresh lock expired for %s", key)

    stale = await redis_cache.get(stale_key)
    if stale is not None:
        stale_result = json.loads(stale)
        stale_result["_stale"] = True
        return stale_result

    deadline = asyncio.get_running_loop().time() + CACHE_COLD_MISS_WAIT_SECONDS
    while asyncio.get_running_loop().time() < deadline:
        await asyncio.sleep(0.05)
        cached = await redis_cache.get(key)
        if cached is not None:
            return json.loads(cached)
        stale = await redis_cache.get(stale_key)
        if stale is not None:
            stale_result = json.loads(stale)
            stale_result["_stale"] = True
            return stale_result

    raise HTTPException(
        status_code=503,
        detail="Analytics summary is not available during its initial refresh",
    )


async def _publish_batch(
    idempotency_key: str,
    records: list[dict[str, Any]],
    subject_for,
    namespace: str,
    record_id_for: Callable[[dict[str, Any]], UUID] | None = None,
) -> dict[str, Any]:
    if not idempotency_key.strip() or len(idempotency_key) > MAX_IDEMPOTENCY_KEY_LENGTH:
        raise HTTPException(
            status_code=400,
            detail="Idempotency-Key must contain 1 to 128 characters",
        )
    if not js or not nc or not nc.is_connected:
        raise HTTPException(status_code=503, detail="Message broker unavailable")
    if db_pool is None:
        raise HTTPException(status_code=503, detail="Batch ledger unavailable")

    record_ids = [
        UUID(str(record["record_id"]))
        if record_id_for is None
        else record_id_for(record)
        for record in records
    ]
    if len(set(record_ids)) != len(record_ids):
        raise HTTPException(status_code=422, detail="Batch contains duplicate record IDs")

    scoped_key = f"{namespace}:{idempotency_key}"
    payload_hash = _json_hash(records)
    record_hashes = [_json_hash(record) for record in records]

    for attempt in range(MAX_BATCH_TRANSACTION_ATTEMPTS):
        try:
            statuses: dict[int, str] = {}
            already_accepted = False
            async with db_pool.acquire() as conn:
                async with conn.transaction():
                    await conn.execute(
                        """
                        INSERT INTO ingestion_batches
                            (idempotency_key, payload_hash, record_count, status)
                        VALUES ($1, $2, $3, 'publishing')
                        ON CONFLICT (idempotency_key) DO NOTHING
                        """,
                        scoped_key,
                        payload_hash,
                        len(records),
                    )
                    batch = await conn.fetchrow(
                        """
                        SELECT payload_hash, record_count, status
                        FROM ingestion_batches
                        WHERE idempotency_key = $1
                        """,
                        scoped_key,
                    )
                    if batch["payload_hash"] != payload_hash:
                        raise HTTPException(
                            status_code=409,
                            detail=(
                                "Idempotency-Key was already used with a "
                                "different payload"
                            ),
                        )
                    if batch["record_count"] != len(records):
                        raise HTTPException(
                            status_code=409,
                            detail="Batch payload conflicts",
                        )
                    if batch["status"] == "accepted":
                        already_accepted = True
                    else:
                        batch_record_params = []
                        value_groups = []
                        for index in range(len(records)):
                            first = len(batch_record_params) + 1
                            value_groups.append(
                                f"(${first}, ${first + 1}, ${first + 2}, ${first + 3}, 'pending')"
                            )
                            batch_record_params.extend(
                                [
                                    scoped_key,
                                    index,
                                    record_ids[index],
                                    record_hashes[index],
                                ]
                            )
                        await conn.execute(
                            f"""
                            INSERT INTO ingestion_batch_records
                                (idempotency_key, record_index, record_id,
                                 record_hash, status)
                            VALUES {", ".join(value_groups)}
                            ON CONFLICT (idempotency_key, record_index) DO NOTHING
                            """,
                            *batch_record_params,
                        )
                        if namespace == "vaccination" and all(
                            "child_id" in record for record in records
                        ):
                            next_child_number = max(
                                int(record["child_id"][4:]) + 1
                                for record in records
                            )
                            await conn.execute(
                                """
                                UPDATE child_id_allocator
                                SET next_child_number = $1
                                WHERE allocator_id = 1 AND next_child_number < $1
                                """,
                                next_child_number,
                            )
                        saved_rows = await conn.fetch(
                            """
                            SELECT record_index, status
                            FROM ingestion_batch_records
                            WHERE idempotency_key = $1
                            """,
                            scoped_key,
                        )
                        statuses = {
                            row["record_index"]: row["status"] for row in saved_rows
                        }

            if already_accepted:
                return {
                    "status": "accepted",
                    "batch_id": idempotency_key,
                    "records_received": len(records),
                    "records_published": len(records),
                    "message": "Batch was already durably accepted.",
                }

            expected_indexes = set(range(len(records)))
            if set(statuses) != expected_indexes:
                raise RuntimeError(
                    "Batch ledger does not contain the expected record indexes"
                )

            publish_coros = []
            for index, record in enumerate(records):
                if statuses[index] in {"published", "stored", "rejected"}:
                    continue
                encoded = json.dumps(record, default=str)
                record_data = json.loads(encoded)
                message_id = hashlib.sha256(
                    f"{scoped_key}:{index}:{record_ids[index]}".encode()
                ).hexdigest()
                publish_coros.append(
                    js.publish(
                        subject_for(record_data),
                        encoded.encode(),
                        headers={
                            "Nats-Msg-Id": message_id,
                            "NIDH-Batch-Key": scoped_key,
                            "NIDH-Batch-Index": str(index),
                            "NIDH-Record-ID": str(record_ids[index]),
                        },
                    )
                )

            if publish_coros:
                await asyncio.gather(*publish_coros)

            async with db_pool.acquire() as conn:
                async with conn.transaction():
                    await conn.execute(
                        """
                        UPDATE ingestion_batch_records
                        SET status = 'published'
                        WHERE idempotency_key = $1 AND status = 'pending'
                        """,
                        scoped_key,
                    )
                    await conn.execute(
                        """
                        UPDATE ingestion_batches
                        SET status = 'accepted', updated_at = now()
                        WHERE idempotency_key = $1
                        """,
                        scoped_key,
                    )
            break
        except TRANSIENT_DB_ERRORS as exc:
            if attempt + 1 == MAX_BATCH_TRANSACTION_ATTEMPTS:
                raise
            logger.warning(
                "Retrying %s batch after transient CockroachDB error %s "
                "(attempt %s/%s)",
                namespace,
                type(exc).__name__,
                attempt + 1,
                MAX_BATCH_TRANSACTION_ATTEMPTS,
            )
            await asyncio.sleep(min(0.05 * (2**attempt), 0.5))

    return {
        "status": "accepted",
        "batch_id": idempotency_key,
        "records_received": len(records),
        "records_published": len(records),
        "message": "All records received JetStream publish acknowledgements.",
    }


@asynccontextmanager
async def lifespan(app: FastAPI):
    global nc, js, db_pool, redis_cache, audit_queue, audit_task
    accounts = _read_accounts()
    if len(accounts) != 2 or any(not item["password"] for item in accounts.values()):
        raise RuntimeError("Configure distinct credentials for both read roles")

    for attempt in range(30):
        try:
            db_pool = await asyncpg.create_pool(
                DB_URL,
                ssl=False,
                min_size=2,
                max_size=DB_POOL_MAX_SIZE,
                init=_configure_db_connection,
            )
            break
        except Exception as exc:
            logger.warning("Database connection attempt %s failed: %s", attempt + 1, exc)
            await asyncio.sleep(2)
    else:
        raise RuntimeError("Could not connect to CockroachDB")

    redis_cache = Redis.from_url(
        os.getenv("CACHE_URL", "redis://localhost:6379/0"),
        decode_responses=True,
    )
    await redis_cache.ping()

    for attempt in range(30):
        try:
            nc = await nats.connect(
                servers=NATS_SERVERS,
                connect_timeout=3,
                max_reconnect_attempts=-1,
            )
            js = nc.jetstream()
            break
        except Exception as exc:
            logger.warning("NATS connection attempt %s failed: %s", attempt + 1, exc)
            await asyncio.sleep(2)
    else:
        await db_pool.close()
        raise RuntimeError("Could not connect to NATS JetStream")

    audit_queue = asyncio.Queue(maxsize=AUDIT_QUEUE_MAX_SIZE)
    audit_task = asyncio.create_task(_audit_flush_loop())

    try:
        yield
    finally:
        if audit_task:
            audit_task.cancel()
            try:
                await audit_task
            except asyncio.CancelledError:
                pass
            audit_task = None
        if audit_queue:
            remaining = []
            while not audit_queue.empty():
                remaining.append(audit_queue.get_nowait())
            if remaining:
                try:
                    await _flush_audit_batch(remaining)
                except Exception:
                    logger.exception("Failed to flush remaining audit entries")
            audit_queue = None
        if nc:
            await nc.drain()
        if db_pool:
            await db_pool.close()
        if redis_cache:
            await redis_cache.aclose()


app = FastAPI(title="NIDH Ingestion API", lifespan=lifespan)
Instrumentator().instrument(app).expose(app)


@app.get("/health")
async def health(response: Response):
    database_connected = False
    if db_pool is not None:
        try:
            await db_pool.fetchval("SELECT 1")
            database_connected = True
        except Exception:
            logger.exception("Database health check failed")
    broker_connected = nc is not None and nc.is_connected
    if not broker_connected or not database_connected:
        response.status_code = 503
    return {
        "status": "healthy" if broker_connected and database_connected else "degraded",
        "nats_connected": broker_connected,
        "database_connected": database_connected,
    }


@app.post("/sync/vaccinations")
async def sync_vaccinations(
    batch: BatchRequest,
    idempotency_key: str = Header(alias="Idempotency-Key"),
):
    records = [record.model_dump(mode="json") for record in batch.records]
    return await _publish_batch(
        idempotency_key,
        records,
        lambda record: f"vaccination.p{_partition(record)}",
        "vaccination",
    )


@app.post("/sync/temperatures")
async def sync_temperatures(
    batch: TemperatureBatch,
    idempotency_key: str = Header(alias="Idempotency-Key"),
):
    records = [record.model_dump(mode="json") for record in batch.records]
    return await _publish_batch(
        idempotency_key,
        records,
        lambda record: f"temperature.p{_temperature_partition(record)}",
        "temperature",
        lambda record: uuid5(
            NAMESPACE_URL,
            json.dumps(
                record,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=True,
            ),
        ),
    )


@app.get("/analytics/district-summary")
async def district_summary(
    request: Request,
    principal: dict[str, str] = Depends(require_reader),
):
    await _authorize_read(
        request, principal, {"district_reader", "national_analyst"}
    )

    async def load_summary() -> dict[str, Any]:
        async with db_pool.acquire() as conn:
            if principal["role"] == "district_reader":
                rows = await conn.fetch(
                    """
                    SELECT district_id AS district, COUNT(*) AS total_records,
                           COUNT(DISTINCT child_id) AS unique_children,
                           COUNT(DISTINCT facility_id) AS facilities
                    FROM vaccination_records
                    WHERE district_id = $1
                    GROUP BY district_id
                    ORDER BY district_id
                    """,
                    principal["district"],
                )
            else:
                rows = await conn.fetch(
                    """
                    SELECT district_id AS district, COUNT(*) AS total_records,
                           COUNT(DISTINCT child_id) AS unique_children,
                           COUNT(DISTINCT facility_id) AS facilities
                    FROM vaccination_records
                    GROUP BY district_id
                    ORDER BY district_id
                    """
                )
        districts = [dict(row) for row in rows]
        total = sum(row["total_records"] for row in districts)
        return {"total_records": total, "districts": districts}

    cache_key = f"district-summary:{principal['role']}:{principal['district']}"
    return await _cached_response(cache_key, load_summary)


@app.get("/analytics/temperature-summary")
async def temperature_summary(
    request: Request,
    principal: dict[str, str] = Depends(require_reader),
):
    await _authorize_read(request, principal, {"national_analyst"})

    async def load_summary() -> dict[str, Any]:
        async with db_pool.acquire() as conn:
            summary = await conn.fetchrow(
                """
                SELECT COALESCE(SUM(total_readings), 0) AS total_readings,
                       COALESCE(SUM(alert_readings), 0) AS alerts
                FROM temperature_sensor_summary
                """
            )
            rows = await conn.fetch(
                """
                SELECT sensor_id, facility_id, temp_c AS temperature,
                       status, ts AS recorded_at
                FROM temperature_records
                ORDER BY ts DESC
                LIMIT 50
                """
            )
        return {
            "total_readings": summary["total_readings"],
            "alerts": summary["alerts"],
            "readings": [dict(row) for row in rows],
        }

    return await _cached_response("temperature-summary:national", load_summary)


@app.get("/analytics/facility-summary")
async def facility_summary(
    request: Request,
    facility_id: str = Query(pattern=r"^F\d{4}$"),
    principal: dict[str, str] = Depends(require_reader),
):
    await _authorize_read(
        request, principal, {"district_reader", "national_analyst"}
    )
    if not 1 <= int(facility_id[1:]) <= 3200:
        raise HTTPException(
            status_code=422,
            detail="Facility ID must be between F0001 and F3200",
        )

    async def load_summary() -> dict[str, Any]:
        async with db_pool.acquire() as conn:
            if principal["role"] == "district_reader":
                row = await conn.fetchrow(
                    """
                    SELECT COUNT(*) AS total_records,
                           COUNT(DISTINCT child_id) AS unique_children
                    FROM vaccination_records
                    WHERE facility_id = $1 AND district_id = $2
                    """,
                    facility_id,
                    principal["district"],
                )
            else:
                row = await conn.fetchrow(
                    """
                    SELECT COUNT(*) AS total_records,
                           COUNT(DISTINCT child_id) AS unique_children
                    FROM vaccination_records
                    WHERE facility_id = $1
                    """,
                    facility_id,
                )
        return {
            "facility_id": facility_id,
            "total_records": row["total_records"],
            "unique_children": row["unique_children"],
        }

    cache_key = (
        f"facility-summary:{principal['role']}:{principal['district']}:"
        f"{facility_id}"
    )
    return await _cached_response(cache_key, load_summary)


@app.get("/analytics/temperature-alerts")
async def temperature_alerts(
    request: Request,
    facility_id: str | None = Query(default=None, pattern=r"^F\d{4}$"),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0, le=10_000_000),
    principal: dict[str, str] = Depends(require_reader),
):
    await _authorize_read(request, principal, {"national_analyst"})
    if facility_id is not None and not 1 <= int(facility_id[1:]) <= 3200:
        raise HTTPException(
            status_code=422,
            detail="Facility ID must be between F0001 and F3200",
        )

    async with db_pool.acquire() as conn:
        if facility_id is None:
            total = await conn.fetchval(
                "SELECT COUNT(*) FROM temperature_records WHERE status = 'ALERT'"
            )
            rows = await conn.fetch(
                """
                SELECT record_id, sensor_id, facility_id,
                       temp_c AS temperature, ts AS recorded_at, status
                FROM temperature_records
                WHERE status = 'ALERT'
                ORDER BY ts DESC, record_id
                LIMIT $1 OFFSET $2
                """,
                limit,
                offset,
            )
        else:
            total = await conn.fetchval(
                """
                SELECT COUNT(*) FROM temperature_records
                WHERE status = 'ALERT' AND facility_id = $1
                """,
                facility_id,
            )
            rows = await conn.fetch(
                """
                SELECT record_id, sensor_id, facility_id,
                       temp_c AS temperature, ts AS recorded_at, status
                FROM temperature_records
                WHERE status = 'ALERT' AND facility_id = $1
                ORDER BY ts DESC, record_id
                LIMIT $2 OFFSET $3
                """,
                facility_id,
                limit,
                offset,
            )

    return {
        "total": total,
        "limit": limit,
        "offset": offset,
        "records": [dict(row) for row in rows],
    }


@app.get("/analytics/records/lookup")
async def lookup_records(
    request: Request,
    identifier: str = Query(min_length=1, max_length=64),
    principal: dict[str, str] = Depends(require_reader),
):
    is_record_id = False
    try:
        record_id = UUID(identifier)
        is_record_id = True
    except ValueError:
        record_id = None

    is_child_id = bool(
        re.fullmatch(r"SYN-\d{10}", identifier)
        and int(identifier[4:]) < 1_000_000
    )
    is_sensor_id = bool(
        re.fullmatch(r"SYN-SENSOR-\d{4}", identifier)
        and 1 <= int(identifier[-4:]) <= 3200
    )
    if not (is_record_id or is_child_id or is_sensor_id):
        raise HTTPException(
            status_code=422,
            detail="Enter a vaccination record UUID, child ID, or sensor ID",
        )

    allowed_roles = {"national_analyst"}
    if is_child_id or is_record_id:
        allowed_roles.add("district_reader")
    await _authorize_read(request, principal, allowed_roles)

    async with db_pool.acquire() as conn:
        if is_record_id:
            if principal["role"] == "district_reader":
                vaccination_rows = await conn.fetch(
                    """
                    SELECT record_id, child_id, district_id, facility_id,
                           vaccine_code, dose_no, batch_no, device_id,
                           administered_at, device_ts
                    FROM vaccination_records
                    WHERE record_id = $1 AND district_id = $2
                    ORDER BY administered_at DESC
                    """,
                    record_id,
                    principal["district"],
                )
            else:
                vaccination_rows = await conn.fetch(
                    """
                    SELECT record_id, child_id, district_id, facility_id,
                           vaccine_code, dose_no, batch_no, device_id,
                           administered_at, device_ts
                    FROM vaccination_records
                    WHERE record_id = $1
                    ORDER BY administered_at DESC
                    """,
                    record_id,
                )
        elif is_child_id:
            if principal["role"] == "district_reader":
                vaccination_rows = await conn.fetch(
                    """
                    SELECT record_id, child_id, district_id, facility_id,
                           vaccine_code, dose_no, batch_no, device_id,
                           administered_at, device_ts
                    FROM vaccination_records
                    WHERE child_id = $1 AND district_id = $2
                    ORDER BY administered_at DESC
                    LIMIT 100
                    """,
                    identifier,
                    principal["district"],
                )
            else:
                vaccination_rows = await conn.fetch(
                    """
                    SELECT record_id, child_id, district_id, facility_id,
                           vaccine_code, dose_no, batch_no, device_id,
                           administered_at, device_ts
                    FROM vaccination_records
                    WHERE child_id = $1
                    ORDER BY administered_at DESC
                    LIMIT 100
                    """,
                    identifier,
                )
        else:
            vaccination_rows = []

        if principal["role"] == "national_analyst":
            if is_record_id:
                temperature_rows = await conn.fetch(
                    """
                    SELECT record_id, sensor_id, facility_id,
                           temp_c AS temperature, ts AS recorded_at, status
                    FROM temperature_records
                    WHERE record_id = $1
                    """,
                    record_id,
                )
            elif is_sensor_id:
                temperature_rows = await conn.fetch(
                    """
                    SELECT record_id, sensor_id, facility_id,
                           temp_c AS temperature, ts AS recorded_at, status
                    FROM temperature_records
                    WHERE sensor_id = $1
                    ORDER BY ts DESC
                    LIMIT 100
                    """,
                    identifier,
                )
            else:
                temperature_rows = []
        else:
            temperature_rows = []

    return {
        "vaccinations": [dict(row) for row in vaccination_rows],
        "temperature_readings": [dict(row) for row in temperature_rows],
    }


@app.get("/analytics/children")
async def list_children(
    request: Request,
    prefix: str | None = Query(
        default=None,
        min_length=4,
        max_length=14,
        pattern=r"^SYN-\d{0,10}$",
    ),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0, le=1_000_000),
    principal: dict[str, str] = Depends(require_reader),
):
    await _authorize_read(
        request, principal, {"district_reader", "national_analyst"}
    )
    child_pattern = f"{prefix}%" if prefix is not None else None

    async with db_pool.acquire() as conn:
        if principal["role"] == "district_reader":
            if child_pattern is None:
                total = await conn.fetchval(
                    """
                    SELECT COUNT(DISTINCT child_id)
                    FROM vaccination_records
                    WHERE district_id = $1
                    """,
                    principal["district"],
                )
                rows = await conn.fetch(
                    """
                    SELECT DISTINCT child_id
                    FROM vaccination_records
                    WHERE district_id = $1
                    ORDER BY child_id DESC
                    LIMIT $2 OFFSET $3
                    """,
                    principal["district"],
                    limit,
                    offset,
                )
            else:
                total = await conn.fetchval(
                    """
                    SELECT COUNT(DISTINCT child_id)
                    FROM vaccination_records
                    WHERE district_id = $1 AND child_id LIKE $2
                    """,
                    principal["district"],
                    child_pattern,
                )
                rows = await conn.fetch(
                    """
                    SELECT DISTINCT child_id
                    FROM vaccination_records
                    WHERE district_id = $1 AND child_id LIKE $2
                    ORDER BY child_id DESC
                    LIMIT $3 OFFSET $4
                    """,
                    principal["district"],
                    child_pattern,
                    limit,
                    offset,
                )
        elif child_pattern is None:
            total = await conn.fetchval(
                "SELECT COUNT(DISTINCT child_id) FROM vaccination_records"
            )
            rows = await conn.fetch(
                """
                SELECT DISTINCT child_id
                FROM vaccination_records
                ORDER BY child_id DESC
                LIMIT $1 OFFSET $2
                """,
                limit,
                offset,
            )
        else:
            total = await conn.fetchval(
                """
                SELECT COUNT(DISTINCT child_id)
                FROM vaccination_records
                WHERE child_id LIKE $1
                """,
                child_pattern,
            )
            rows = await conn.fetch(
                """
                SELECT DISTINCT child_id
                FROM vaccination_records
                WHERE child_id LIKE $1
                ORDER BY child_id DESC
                LIMIT $2 OFFSET $3
                """,
                child_pattern,
                limit,
                offset,
            )

    return {
        "total": total,
        "limit": limit,
        "offset": offset,
        "child_ids": [row["child_id"] for row in rows],
    }


@app.post("/analytics/child-ids/allocate")
async def allocate_child_id(
    request: Request,
    principal: dict[str, str] = Depends(require_reader),
):
    await _authorize_read(
        request, principal, {"district_reader", "national_analyst"}
    )
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            UPDATE child_id_allocator
            SET next_child_number = next_child_number + 1
            WHERE allocator_id = 1 AND next_child_number < 1000000
            RETURNING next_child_number - 1 AS child_number
            """
        )
    if row is None:
        raise HTTPException(
            status_code=409,
            detail="The synthetic child ID range is exhausted",
        )
    return {"child_id": f"SYN-{row['child_number']:010d}"}
