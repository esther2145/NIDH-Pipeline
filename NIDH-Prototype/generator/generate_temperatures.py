import os
import random
import uuid
from datetime import datetime, timedelta, timezone

import requests

from annex_b import make_temperature_record

API_URL = os.getenv(
    "NIDH_API_URL",
    "https://localhost:8443/sync/temperatures",
)
CA_BUNDLE = os.getenv("NIDH_CA_BUNDLE") or True

records = []
now = datetime.now(timezone.utc)
sensor_numbers = random.sample(range(1, 3201), 100)
for index, sensor_number in enumerate(sensor_numbers):
    temp_c = random.uniform(2, 8)
    if index % 10 == 0:
        temp_c = random.choice([1.5, 8.5, 10.0])
    records.append(
        make_temperature_record(
            sensor_number=sensor_number,
            facility_number=random.randint(1, 3200),
            ts=now - timedelta(minutes=random.randint(0, 1440)),
            temp_c=temp_c,
        )
    )

response = requests.post(
    API_URL,
    json={"records": records},
    headers={"Idempotency-Key": f"TEMP-GEN-{uuid.uuid4()}"},
    verify=CA_BUNDLE,
    timeout=30,
)
response.raise_for_status()
print("HTTP status:", response.status_code)
print("Response:", response.text)
