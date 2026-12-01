# NIDH Prototype

This prototype demonstrates synthetic vaccination and cold-chain ingestion,
durable messaging, replicated storage, read access controls, and basic
monitoring for Milestone 3. It is a single-host Docker Compose demonstration,
not a multi-site production deployment.

## Start

From this directory, run:

```powershell
docker compose up --build -d
```

Compose starts three CockroachDB nodes and three NATS JetStream nodes. One-shot
bootstrap services initialize the CockroachDB cluster, create the schema, and
create four file-backed JetStream streams with three replicas. The API and
workers wait for these initialization jobs. The database and broker use
persistent Docker volumes; `docker compose down` preserves them.

Useful local endpoints:

| Service | Address |
| --- | --- |
| Dashboard | http://localhost:8501 |
| API over local TLS | https://localhost:8443 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 |
| CockroachDB console | http://localhost:8081 |

Caddy creates a local development CA and a localhost certificate. Browsers
will not trust that CA automatically. To use the host-side Python generator or
reconciliation script, export the Caddy root certificate and point Requests at
it:

```powershell
docker cp nidh-api-https:/data/caddy/pki/authorities/local/root.crt .\caddy-root.crt
$env:NIDH_CA_BUNDLE = (Resolve-Path .\caddy-root.crt).Path
```

Local-only demo credentials are set in Compose. Set these environment
variables, or merge the values from `.env.example` into a local `.env` file,
before use if desired:

| Principal | Default demo username | Default demo password | Scope |
| --- | --- | --- | --- |
| District reader | `district-reader-demo` | `district-demo-only` | Vaccination summary for Kampala |
| National analyst | `national-analyst-demo` | `analyst-demo-only` | National vaccination and temperature summaries |
| Grafana | `admin` | `demo-only-change-me` | Local monitoring |

These are mock credentials, not suitable for a network-exposed environment.
Published service ports are bound to loopback. Host-side API clients use HTTP
Basic authentication over the HTTPS Caddy endpoint; successful and denied
analytics requests are recorded in `read_audit_log`. The dashboard uses HTTP
Basic over the private Compose network for this isolated local demonstration.

## Synthetic data and checks

Generate 100 synthetic vaccination records:

```powershell
python .\generator\generate.py
```

Generate 100 synthetic cold-chain readings, including plausible alert values:

```powershell
python .\generator\generate_temperatures.py
```

For the host-side scripts, install their dependencies in a virtual environment:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r .\generator\requirements.txt
```

Run the 20-iteration post-acknowledgement durability and reconciliation test:

```powershell
python .\generator\reconcile.py
```

The test retries each batch with the same idempotency key and payload, checks
that changing a payload under the same key returns HTTP 409, then compares
sent, acknowledged, and stored IDs and checks for duplicate or unexpected
batch-ledger records. To restart one broker node after each acknowledged
request:

```powershell
python .\generator\reconcile.py --restart-broker
```

This test requires Docker Compose, a running stack, Python dependencies from
`generator\requirements.txt`, and `NIDH_CA_BUNDLE` as described above. All
generated child and facility identifiers are synthetic. No real SMS provider
or external identity service is called.

Inspect service logs with:

```powershell
docker compose logs -f ingestion-api vaccination-processor temperature-processor
```

The Prometheus UI scrapes API request metrics and CockroachDB node metrics.
Grafana is provisioned with Prometheus as its default data source.

## Exam workload and scaling design

The target workload is materially larger than the local demonstration:

| Workload | Daily volume | Average rate |
| --- | ---: | ---: |
| Vaccination records | 500,000 | 5.79/s (about 6/s) |
| Temperature readings (3,200 sensors × 1/minute) | 4,608,000 | 53.33/s (about 53/s) |
| Dashboard | 600 concurrent users | concurrency target, not a record rate |

Temperature produces 9.216 times as many records as vaccination. The prototype
therefore has different processing paths:

- **Vaccinations:** partition by child ID across three logical JetStream
  subjects. Validate each record, enforce record-ID and child/vaccine/dose
  deduplication, and retain every accepted vaccination record in CockroachDB.
- **Temperature:** partition the six `temperature.pN` subjects by stable
  sensor ID. A separate durable consumer fetches up to 100 readings and bulk
  writes them to the readings table. It updates a per-sensor aggregate in the
  same database transaction and classifies out-of-range readings as alerts.
  Raw readings are retained in this prototype; the summary table is a read
  model, not a replacement for raw data.
- **Dashboard:** API summaries are shared through Redis with a 10-second TTL;
  temperature totals use the per-sensor summary table rather than counting
  millions of raw readings on every cache miss. Streamlit also caches its two
  API responses for 10 seconds per running app instance.

For a production design targeting 600 dashboard users, run multiple stateless
dashboard and API instances behind a load balancer, keep Streamlit WebSocket
sessions sticky to an instance, and deploy Redis as a highly available shared
cache. Keep the durable raw and vaccination records on appropriately
partitioned/replicated storage. The average rates above are not peak
throughput targets; synchronized sensor uploads must also be tested or
staggered.

The Compose setup is still a **single-host prototype** with one dashboard,
one API, one vaccination worker, and one temperature worker. Its three-node
databases and brokers are containers on one machine. It demonstrates the
separate durable flows and shared-cache read path, but it does not prove
capacity for 600 concurrent users or sustain a full day's 5.1 million
records. A load test on appropriately sized multi-host infrastructure is
required before making those capacity claims.

## Delivery and duplicate semantics

The API persists the idempotency key, canonical payload hash, and expected
record IDs in CockroachDB. Reusing the key with a different payload returns
HTTP 409. It acknowledges a batch only after each record receives a JetStream
publish acknowledgement and the accepted batch state commits to CockroachDB.
The JetStream streams use file storage, a 10-minute duplicate window, and
three replicas. A publisher retry after an uncertain response uses stable
message IDs; the processor also enforces a unique record UUID in CockroachDB.
Each asyncpg session enables CockroachDB's
`multiple_active_portals_enabled` compatibility setting to support the
driver's query protocol; re-check this requirement when changing CockroachDB
versions or database drivers.

The first successfully stored payload for a record UUID wins. A repeat with
the same canonical payload is a no-op; a different payload using that UUID is
written to the reject store and does not overwrite the original. A second
record for the same child, vaccine, and dose is treated as a logical duplicate
and retained in `rejected_records` instead of being retried indefinitely.
Invalid records are also retained there. Consumers acknowledge only after the
data/reject write succeeds.

## Security and resilience boundaries

- The API's host-facing local entry point is HTTPS. TLS terminates at Caddy;
  dashboard-to-API and Caddy-to-API traffic within the Compose network is
  plain HTTP. CockroachDB is started with `--insecure` for this isolated local
  demonstration. Production deployment must enable TLS and authentication on
  internal service links.
- This Compose file does not configure database-volume encryption. For this
  laptop demo, protect the Docker data location with host full-disk encryption
  (for example BitLocker). A production deployment should use encrypted
  managed disks/volumes with cloud key management and tested key recovery.
- Three CockroachDB nodes and three replicas are separate containers, not
  separate hosts or availability zones. They can demonstrate node-level
  behavior but cannot prove host, site, or regional recovery objectives.
- The project architecture's full-site design target remains RPO at most five
  minutes and RTO at most four hours. Those are design targets, not measured
  guarantees of this local Compose setup; production backups, replication,
  failover, and recovery exercises are still required.
- `docker compose down -v` deletes the persistent data volumes. Use it only
  when intentionally resetting the demonstration.
