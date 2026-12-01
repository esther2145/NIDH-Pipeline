
import os
import uuid

import requests

from annex_b import make_vaccination_record
from districts import DISTRICT_IDS

API_URL = os.getenv(
    "NIDH_API_URL",
    "https://localhost:8443/sync/vaccinations",
)
CA_BUNDLE = os.getenv("NIDH_CA_BUNDLE") or True

records = [
    make_vaccination_record(district_id=district_id)
    for district_id in DISTRICT_IDS
]

# API accepts a maximum of 500 records per batch.
response = requests.post(
    API_URL,
    json={"records": records},
    headers={"Idempotency-Key": f"GEN-{uuid.uuid4()}"},
    verify=CA_BUNDLE,
    timeout=30
)

response.raise_for_status()
print("HTTP status:", response.status_code)
print("Response:", response.text)
