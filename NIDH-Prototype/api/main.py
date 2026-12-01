import asyncio
import hashlib
import hmac
import json
import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Awaitable, Callable
from uuid import UUID

import asyncpg
import nats
from redis.asyncio import Redis
from redis.exceptions import LockError
from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, Field
from prometheus_fastapi_instrumentator import Instrumentator

logger = logging.getLogger("nidh.api")
security = HTTPBasic(auto_error=False)
nc = None
js = None
db_pool = None
redis_cache: Redis | None = None

NATS_SERVERS = os.getenv(
    "NATS_SERVERS",
    "nats://localhost:4222",
).split(",")
DB_URL = os.getenv("DB_URL", "postgresql://root@localhost:26257/nidh")
MAX_IDEMPOTENCY_KEY_LENGTH = 128
CACHE_TTL_SECONDS = 10


class TemperatureRecord(BaseModel):
    record_id: UUID
    sensor_id: str = Field(pattern=r"^SYN-SENSOR-\d{4}$")
    facility_id: str
    temperature: float
    recorded_at: datetime


class TemperatureBatch(BaseModel):
    records: list[TemperatureRecord] = Field(min_length=1, max_length=500)


class VaccinationRecord(BaseModel):
    record_id: UUID
    child_id: str = Field(pattern=r"^SYN-\d{10}$")
    district: str
    facility_id: str
    vaccine_code: str
    dose_no: int = Field(ge=1, le=3)
    vaccination_date: str


class BatchRequest(BaseModel):
    records: list[VaccinationRecord] = Field(min_length=1, max_length=500)


def _read_accounts() -> dict[str, dict[str, str]]:
    return {
        os.getenv("NIDH_DISTRICT_READER_USERNAME", "district-reader-demo"): {
            "password": os.getenv(
                "NIDH_DISTRICT_READER_PASSWORD", "district-demo-only"
            ),
            "role": "district_reader",
            "district": os.getenv("NIDH_DISTRICT_READER_DISTRICT", "Kampala"),
        },
        os.getenv("NIDH_NATIONAL_ANALYST_USERNAME", "national-analyst-demo"): {
            "password": os.getenv(
                "NIDH_NATIONAL_ANALYST_PASSWORD", "analyst-demo-only"
            ),
            "role": "national_analyst",
            "district": "",
        },
    }


async def _write_audit(
    username: str,
    role: str | None,
    endpoint: str,
    outcome: str,
) -> None:
    if db_pool is None:
        raise HTTPException(status_code=503, detail="Audit store unavailable")
    await db_pool.execute(
        """
        INSERT INTO read_audit_log (username, role, endpoint, outcome)
        VALUES ($1, $2, $3, $4)
        """,
        username[:128],
        role,
        endpoint,
        outcome,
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

    lock = redis_cache.lock(
        f"refresh:{key}",
        timeout=30,
        blocking_timeout=10,
    )
    try:
        async with lock:
            cached = await redis_cache.get(key)
            if cached is not None:
                return json.loads(cached)
            result = await load()
            await redis_cache.set(
                key,
                json.dumps(result, default=str),
                ex=CACHE_TTL_SECONDS,
            )
            return result
    except LockError as exc:
        raise HTTPException(
            status_code=503,
            detail="Analytics summary refresh is busy",
        ) from exc


async def _publish_batch(
    idempotency_key: str,
    records: list[dict[str, Any]],
    subject_for,
    namespace: str,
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

    record_ids = [UUID(str(record["record_id"])) for record in records]
    if len(set(record_ids)) != len(record_ids):
        raise HTTPException(status_code=422, detail="Batch contains duplicate record IDs")

    scoped_key = f"{namespace}:{idempotency_key}"
    payload_hash = _json_hash(records)
    record_hashes = [_json_hash(record) for record in records]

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
                    detail="Idempotency-Key was already used with a different payload",
                )
            if batch["record_count"] != len(records):
                raise HTTPException(status_code=409, detail="Batch payload conflicts")
            for index in range(len(records)):
                await conn.execute(
                    """
                    INSERT INTO ingestion_batch_records
                        (idempotency_key, record_index, record_id, record_hash, status)
                    VALUES ($1, $2, $3, $4, 'pending')
                    ON CONFLICT (idempotency_key, record_index) DO NOTHING
                    """,
                    scoped_key,
                    index,
                    record_ids[index],
                    record_hashes[index],
                )

        async with conn.transaction():
            batch = await conn.fetchrow(
                """
                SELECT payload_hash, record_count, status
                FROM ingestion_batches
                WHERE idempotency_key = $1
                FOR UPDATE
                """,
                scoped_key,
            )
            if batch["status"] == "accepted":
                return {
                    "status": "accepted",
                    "batch_id": idempotency_key,
                    "records_received": len(records),
                    "records_published": len(records),
                    "message": "Batch was already durably accepted.",
                }

            for index, record in enumerate(records):
                saved = await conn.fetchrow(
                    """
                    SELECT status FROM ingestion_batch_records
                    WHERE idempotency_key = $1 AND record_index = $2
                    """,
                    scoped_key,
                    index,
                )
                if saved and saved["status"] == "published":
                    continue
                record_data = json.loads(json.dumps(record, default=str))
                message_id = hashlib.sha256(
                    f"{scoped_key}:{index}:{record_data['record_id']}".encode()
                ).hexdigest()
                await js.publish(
                    subject_for(record_data),
                    json.dumps(record_data).encode(),
                    headers={
                        "Nats-Msg-Id": message_id,
                        "NIDH-Batch-Key": scoped_key,
                        "NIDH-Batch-Index": str(index),
                    },
                )
                await conn.execute(
                    """
                    UPDATE ingestion_batch_records
                    SET status = 'published'
                    WHERE idempotency_key = $1 AND record_index = $2
                      AND status = 'pending'
                    """,
                    scoped_key,
                    index,
                )

            await conn.execute(
                """
                UPDATE ingestion_batches
                SET status = 'accepted', updated_at = now()
                WHERE idempotency_key = $1
                """,
                scoped_key,
            )

    return {
        "status": "accepted",
        "batch_id": idempotency_key,
        "records_received": len(records),
        "records_published": len(records),
        "message": "All records received JetStream publish acknowledgements.",
    }


@asynccontextmanager
async def lifespan(app: FastAPI):
    global nc, js, db_pool, redis_cache
    accounts = _read_accounts()
    if len(accounts) != 2 or any(not item["password"] for item in accounts.values()):
        raise RuntimeError("Configure distinct credentials for both read roles")

    for attempt in range(30):
        try:
            db_pool = await asyncpg.create_pool(
                DB_URL,
                ssl=False,
                min_size=1,
                max_size=5,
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

    try:
        yield
    finally:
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
                    SELECT district, COUNT(*) AS total_records,
                           COUNT(DISTINCT child_id) AS unique_children,
                           COUNT(DISTINCT facility_id) AS facilities
                    FROM vaccination_records
                    WHERE district = $1
                    GROUP BY district
                    ORDER BY district
                    """,
                    principal["district"],
                )
                total = await conn.fetchval(
                    "SELECT COUNT(*) FROM vaccination_records WHERE district = $1",
                    principal["district"],
                )
            else:
                rows = await conn.fetch(
                    """
                    SELECT district, COUNT(*) AS total_records,
                           COUNT(DISTINCT child_id) AS unique_children,
                           COUNT(DISTINCT facility_id) AS facilities
                    FROM vaccination_records
                    GROUP BY district
                    ORDER BY district
                    """
                )
                total = await conn.fetchval("SELECT COUNT(*) FROM vaccination_records")
        return {"total_records": total, "districts": [dict(row) for row in rows]}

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
                SELECT sensor_id, facility_id, temperature, status, recorded_at
                FROM temperature_records
                ORDER BY recorded_at DESC
                LIMIT 50
                """
            )
        return {
            "total_readings": summary["total_readings"],
            "alerts": summary["alerts"],
            "readings": [dict(row) for row in rows],
        }

    return await _cached_response("temperature-summary:national", load_summary)
