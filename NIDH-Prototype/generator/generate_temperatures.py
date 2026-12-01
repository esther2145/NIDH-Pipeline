import os
import random
import uuid
from datetime import datetime, timedelta, timezone

import requests

API_URL = os.getenv(
    "NIDH_API_URL",
    "https://localhost:8443/sync/temperatures",
)
CA_BUNDLE = os.getenv("NIDH_CA_BUNDLE") or True

records = []
now = datetime.now(timezone.utc)
for index in range(100):
    temperature = round(random.uniform(2, 8), 1)
    if index % 10 == 0:
        temperature = random.choice([1.5, 8.5, 10.0])
    records.append(
        {
            "record_id": str(uuid.uuid4()),
            "sensor_id": f"SYN-SENSOR-{random.randint(1, 3200):04d}",
            "facility_id": f"SYN-FAC-{random.randint(1, 10):03d}",
            "temperature": temperature,
            "recorded_at": (
                now - timedelta(minutes=random.randint(0, 1440))
            ).isoformat(),
        }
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
