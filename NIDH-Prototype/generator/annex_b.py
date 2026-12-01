import json
import random
import uuid
from datetime import datetime, timedelta, timezone

from districts import DISTRICT_IDS

FACILITY_COUNT = 3200
CHILD_COUNT = 1_000_000
NEW_CHILD_START = 100_000
VACCINATION_RECORD_BYTES = 1024


def make_vaccination_record(
    child_number: int | None = None,
    district_id: str | None = None,
    facility_id: str | None = None,
) -> dict[str, object]:
    if child_number is None:
        child_number = random.randrange(NEW_CHILD_START, CHILD_COUNT)
    if not 0 <= child_number < CHILD_COUNT:
        raise ValueError("Child number must be in the synthetic pool")

    if district_id is None:
        district_id = random.choice(DISTRICT_IDS)
    if district_id not in DISTRICT_IDS:
        raise ValueError("District ID must be between D001 and D150")

    if facility_id is None:
        facility_id = f"F{random.randint(1, FACILITY_COUNT):04d}"
    if (
        len(facility_id) != 5
        or not facility_id.startswith("F")
        or not facility_id[1:].isdigit()
        or not 1 <= int(facility_id[1:]) <= FACILITY_COUNT
    ):
        raise ValueError("Facility ID must be between F0001 and F3200")

    administered_at = datetime.now(timezone.utc)
    device_ts = administered_at + timedelta(
        seconds=random.randint(-120, 120)
    )
    device_number = random.randint(1, FACILITY_COUNT)
    record: dict[str, object] = {
        "record_id": str(uuid.uuid4()),
        "child_id": f"SYN-{child_number:010d}",
        "facility_id": facility_id,
        "district_id": district_id,
        "vaccine_code": random.choice(
            ["BCG", "OPV", "PENTA", "PCV", "ROTA", "IPV", "MCV"]
        ),
        "dose_no": random.randint(1, 3),
        "batch_no": f"SYN-BATCH-{random.randint(0, 999999):06d}",
        "device_id": f"SYN-DEVICE-{device_number:04d}",
        "administered_at": administered_at.isoformat().replace("+00:00", "Z"),
        "device_ts": device_ts.isoformat().replace("+00:00", "Z"),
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
    ts: datetime,
    temp_c: float,
) -> dict[str, object]:
    if not 1 <= sensor_number <= FACILITY_COUNT:
        raise ValueError("Sensor number must be between 1 and 3200")
    if not 1 <= facility_number <= FACILITY_COUNT:
        raise ValueError("Facility number must be between 1 and 3200")
    if ts.tzinfo is None or ts.utcoffset() is None:
        raise ValueError("Sensor timestamp must include a timezone")
    return {
        "sensor_id": f"SYN-SENSOR-{sensor_number:04d}",
        "facility_id": f"F{facility_number:04d}",
        "ts": ts.isoformat(),
        "temp_c": round(temp_c, 1),
    }
