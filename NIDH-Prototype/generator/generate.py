
import os
import requests
import uuid
import random
from datetime import date, timedelta

API_URL = os.getenv(
    "NIDH_API_URL",
    "https://localhost:8443/sync/vaccinations",
)
CA_BUNDLE = os.getenv("NIDH_CA_BUNDLE") or True

districts = ["Kampala", "Wakiso", "Mukono", "Jinja", "Mbarara"]
vaccines = ["BCG", "OPV", "PENTA", "PCV", "ROTA", "IPV", "MCV"]

records = []
synthetic_children = random.sample(range(10_000_000_000), 100)

for child_number in synthetic_children:
    records.append({
        "record_id": str(uuid.uuid4()),
        "child_id": f"SYN-{child_number:010d}",
        "district": random.choice(districts),
        "facility_id": f"SYN-FAC-{random.randint(1, 10):03d}",
        "vaccine_code": random.choice(vaccines),
        "dose_no": random.randint(1, 3),
        "vaccination_date": (
            date.today() - timedelta(days=random.randint(0, 90))
        ).isoformat()
    })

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
