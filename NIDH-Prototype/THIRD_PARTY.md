# Third-party components

The prototype uses the following third-party software and container images.
Versions are pinned for the infrastructure images; Python dependencies are
declared in each component's `requirements.txt`.

| Component | Purpose | Version/source |
| --- | --- | --- |
| FastAPI, Uvicorn, Pydantic | Ingestion and analytics HTTP API | `api/requirements.txt` |
| nats-py and NATS Server | Durable message transport and JetStream | Python dependency; `nats:2.11-alpine` |
| asyncpg and CockroachDB | SQL connectivity and replicated database | Python dependency; `cockroachdb/cockroach:v24.3.13` |
| HAProxy | Local SQL endpoint across database nodes | `haproxy:3.0-alpine` |
| Redis | Shared short-lived dashboard-summary cache | `redis:7.4-alpine`; Python client in `api/requirements.txt` |
| Streamlit, pandas, Requests | Minimal dashboard and local synthetic-data tools | Component `requirements.txt` files |
| Caddy | Local HTTPS termination with an internal development CA | `caddy:2.9-alpine` |
| Prometheus and Grafana | Basic metrics collection and visualization | `prom/prometheus:v2.55.1`; `grafana/grafana:11.4.0` |

Review the respective upstream project notices and the licenses for the exact
versions selected before redistribution or production use. This document is
an attribution/inventory, not a license determination. No production identity,
SMS, or patient-data provider is integrated; all sample records are synthetic.
