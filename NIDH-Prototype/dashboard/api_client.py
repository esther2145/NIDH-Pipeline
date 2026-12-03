import json
import math
import os
import re
import uuid
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlencode

import requests

API_URL = os.getenv("API_URL", "http://ingestion-api:8000")
API_AUTH = (
    os.getenv("NIDH_DASHBOARD_USERNAME", "national-analyst-demo"),
    os.getenv("NIDH_DASHBOARD_PASSWORD", "analyst-demo-only"),
)
DISTRICT_IDS = tuple(f"D{district_number:03d}" for district_number in range(1, 151))
FACILITY_COUNT = 3200
FACILITY_IDS = tuple(
    f"F{facility_number:04d}"
    for facility_number in range(1, FACILITY_COUNT + 1)
)
VACCINE_CODES = ("BCG", "OPV", "PENTA", "PCV", "ROTA", "IPV", "MCV")
VACCINATION_RECORD_BYTES = 1024


def get_data(endpoint: str) -> dict[str, Any]:
    response = requests.get(
        f"{API_URL}{endpoint}",
        timeout=15,
        auth=API_AUTH,
    )
    response.raise_for_status()
    result = response.json()
    if not isinstance(result, dict):
        raise ValueError("Analytics API returned an invalid response")
    return result


def lookup_records(identifier: str) -> dict[str, Any]:
    query = urlencode({"identifier": identifier})
    return get_data(f"/analytics/records/lookup?{query}")


def get_temperature_alerts(
    facility_id: str | None,
    limit: int,
    offset: int,
) -> dict[str, Any]:
    params: dict[str, str | int] = {"limit": limit, "offset": offset}
    if facility_id is not None:
        params["facility_id"] = facility_id
    return get_data(f"/analytics/temperature-alerts?{urlencode(params)}")


def get_children(
    prefix: str | None,
    limit: int,
    offset: int,
) -> dict[str, Any]:
    params: dict[str, str | int] = {"limit": limit, "offset": offset}
    if prefix:
        params["prefix"] = prefix
    return get_data(f"/analytics/children?{urlencode(params)}")


def allocate_child_id() -> str:
    response = requests.post(
        f"{API_URL}/analytics/child-ids/allocate",
        timeout=15,
        auth=API_AUTH,
    )
    response.raise_for_status()
    result = response.json()
    child_id = result.get("child_id") if isinstance(result, dict) else None
    if not isinstance(child_id, str) or not re.fullmatch(r"SYN-\d{10}", child_id):
        raise ValueError("The API returned an invalid child ID")
    return child_id


def submit_record(
    endpoint: str,
    record: dict[str, object],
    stream: str,
) -> dict[str, Any]:
    response = requests.post(
        f"{API_URL}{endpoint}",
        json={"records": [record]},
        headers={"Idempotency-Key": f"DASHBOARD-{stream}-{uuid.uuid4()}"},
        timeout=20,
    )
    if not 200 <= response.status_code < 300:
        try:
            error_response = response.json()
        except ValueError:
            error_response = response.text
        if isinstance(error_response, dict):
            detail = error_response.get("detail", error_response)
        else:
            detail = error_response
        raise RuntimeError(f"HTTP {response.status_code}: {detail}")

    try:
        result = response.json()
    except ValueError as error:
        raise RuntimeError("The ingestion API returned invalid JSON") from error
    if not isinstance(result, dict):
        raise RuntimeError("The ingestion API returned an invalid response")
    if result.get("status") != "accepted":
        raise RuntimeError("The ingestion API did not accept the record")
    return result


def make_vaccination_record(
    child_id: str,
    district_id: str,
    facility_number: int,
    vaccine_code: str,
    dose_no: int,
    batch_number: int,
    device_number: int,
) -> dict[str, object]:
    if not re.fullmatch(r"SYN-\d{10}", child_id):
        raise ValueError("Child ID must use SYN- followed by 10 digits")
    if not 0 <= int(child_id[4:]) < 1_000_000:
        raise ValueError("Child ID is outside the one-million-child pool")
    if district_id not in DISTRICT_IDS:
        raise ValueError("Choose a district between D001 and D150")
    if not 1 <= facility_number <= FACILITY_COUNT:
        raise ValueError("Facility number must be between 1 and 3200")
    if vaccine_code not in VACCINE_CODES:
        raise ValueError("Choose a listed vaccine code")
    if dose_no not in (1, 2, 3):
        raise ValueError("Dose number must be 1, 2, or 3")
    if not 0 <= batch_number <= 999999:
        raise ValueError("Batch number must be between 0 and 999999")
    if not 1 <= device_number <= FACILITY_COUNT:
        raise ValueError("Device number must be between 1 and 3200")

    timestamp = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    record: dict[str, object] = {
        "record_id": str(uuid.uuid4()),
        "child_id": child_id,
        "district_id": district_id,
        "facility_id": f"F{facility_number:04d}",
        "vaccine_code": vaccine_code,
        "dose_no": dose_no,
        "batch_no": f"SYN-BATCH-{batch_number:06d}",
        "device_id": f"SYN-DEVICE-{device_number:04d}",
        "administered_at": timestamp,
        "device_ts": timestamp,
        "payload": "",
    }
    compact_size = len(
        json.dumps(record, separators=(",", ":"), ensure_ascii=True).encode()
    )
    padding_size = VACCINATION_RECORD_BYTES - compact_size
    if padding_size < 0:
        raise ValueError("Vaccination fields exceed the Annex B record size")
    record["payload"] = "x" * padding_size
    return record


def make_temperature_record(
    sensor_number: int,
    facility_number: int,
    temp_c: float,
) -> dict[str, object]:
    if not 1 <= sensor_number <= FACILITY_COUNT:
        raise ValueError("Sensor number must be between 1 and 3200")
    if not 1 <= facility_number <= FACILITY_COUNT:
        raise ValueError("Facility number must be between 1 and 3200")
    if not math.isfinite(temp_c) or not -30 <= temp_c <= 60:
        raise ValueError("Temperature must be between -30 and 60 °C")

    timestamp = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    return {
        "sensor_id": f"SYN-SENSOR-{sensor_number:04d}",
        "facility_id": f"F{facility_number:04d}",
        "ts": timestamp,
        "temp_c": round(temp_c, 1),
    }
