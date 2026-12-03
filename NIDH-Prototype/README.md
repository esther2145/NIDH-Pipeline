# NIDH Prototype

This prototype demonstrates synthetic vaccination and cold-chain ingestion,
durable messaging, replicated storage, read access controls, and basic
monitoring for Milestone 3. It is a single-host Docker Compose demonstration,
not a multi-site production deployment.

Milestone 2 selected YugabyteDB for operational records and ClickHouse for
analytics. This Milestone 3 prototype currently substitutes CockroachDB and
its SQL summary tables; the runtime has not been migrated to the selected
Milestone 2 products.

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
| District reader | `district-reader-demo` | `district-demo-only` | Vaccination summary for `D001` |
| National analyst | `national-analyst-demo` | `analyst-demo-only` | National vaccination and temperature summaries |
| Grafana | `admin` | `demo-only-change-me` | Local monitoring |

These are mock credentials, not suitable for a network-exposed environment.
Published service ports are bound to loopback. Host-side API clients use HTTP
Basic authentication over the HTTPS Caddy endpoint; successful and denied
analytics requests are recorded in `read_audit_log`. The dashboard uses HTTP
Basic over the private Compose network for this isolated local demonstration.

The dashboard includes an overview, exact record lookup, a paginated
cold-chain alert list, and forms to submit vaccination and temperature records
to the existing ingestion API. The temperature chart has been removed; select
the cold-chain alert control to review stored alert records across all pages.
Lookup supports vaccination record UUIDs and child IDs, and temperature record
UUIDs and sensor IDs. Read access is audited and remains restricted by reader
role and district.

For a new child, the vaccination form obtains the next synthetic child ID from
the API only when the worker submits. CockroachDB reserves the number with an
atomic counter, starting at `SYN-0000100000` or above the highest existing
synthetic child ID, whichever is later. Accepted vaccination batches also
advance the counter so queued IDs are not reused. Failed submissions retain
the reserved ID in the current dashboard session for retry. For an existing
child, select an ID from the paginated list or find a vaccination and use its
child-selection action. Child IDs and vaccination record UUIDs are distinct.
The vaccination form continues to generate the Annex B 1,024-byte payload;
the temperature form continues to send the existing sensor contract. Use
synthetic prototype identifiers only. Do not enter real patient identifiers
or production clinical data.

When upgrading an already-running Compose stack, rebuild the API and
dashboard and re-run the schema job so the child-ID allocator and lookup
indexes are installed:

```powershell
docker compose run --rm db-schema
docker compose up --build -d ingestion-api dashboard
```

Open `http://localhost:8501`, select **Find records**, **Cold-chain alerts**,
**Record vaccination**, or **Record temperature** as needed. An accepted
submission means the record was queued for processing; it is not a
confirmation that a worker has stored it.

## Synthetic data and checks

Generate one synthetic vaccination record for every Annex B district ID
(`D001`–`D150`):

```powershell
python .\generator\generate.py
```

Vaccination payloads use the Annex B field names and synthetic ID ranges:
child IDs from a one-million-child pool, facility IDs `F0001`–`F3200`,
district IDs `D001`–`D150`, dose numbers 1–3, batch/device IDs, and
timezone-aware administration/device timestamps. Each generated compact JSON
vaccination record is padded to 1,024 bytes. Existing synthetic child IDs are
mapped consistently into the first 100,000 IDs in the one-million-child pool;
new generators use the remaining range to avoid colliding with those records.

Generate 100 Annex B cold-chain readings (`sensor_id`, `facility_id`, `ts`,
and `temp_c`), including plausible alert values. The payload is approximately
120 bytes; the API derives a stable ledger UUID and sends it in a NATS header
so the sensor JSON does not need an extra ID field:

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

Reproduce the worker-side rejected-record cases (three logical vaccination
duplicates and three conflicting temperature payloads):

```powershell
python .\generator\rejection_replay.py --confirm-write
```

This integration test requires the dependencies above, a running API,
CockroachDB, and JetStream, plus `NIDH_CA_BUNDLE` set to the Caddy root
certificate. It sends vaccinations through the API and publishes temperature
conflict pairs directly to JetStream because the API derives temperature record
IDs from each payload. It waits for the expected worker statuses and SQL
rejection reasons, then saves an event log and JSON result under
`evidence\rejections`. The synthetic records and rejection rows are retained;
the test does not delete data.

The workers store rejected records in CockroachDB's `rejected_records` table.
The `REJECTED_RECORDS` JetStream stream is not wired as a rejection sink, so
its message count is not expected to increase during this test.

Verify reader-role boundaries and run a bounded workload check:

```powershell
python .\generator\load_test.py
```

By default, this runs for 30 seconds, schedules the exam's average rates
(6 vaccination records/s and 53 temperature readings/s), and starts 10
concurrent authenticated API readers. It checks district and national access,
including denied requests. If the bounded in-flight request limit is reached,
the report shows skipped batches and achieved rates. Generated synthetic
records remain in the local database. Use `--duration-seconds` (maximum 120)
and `--dashboard-clients` (maximum 20) to adjust the test within its
guardrails. The readers exercise API summaries, not Streamlit WebSocket
sessions, and this single-host test does not validate the 600-user target.

The test retries each batch with the same idempotency key and payload, checks
that changing a payload under the same key returns HTTP 409, then compares
sent, acknowledged, and stored IDs and checks for duplicate or unexpected
batch-ledger records. To restart one broker node after each acknowledged
request:

```powershell
python .\generator\reconcile.py --restart-broker
```

Latest local run (2026-12-01, 20 iterations with `--restart-broker`):
20 records were sent, acknowledged, and stored; there were zero duplicate
database rows, phantom IDs, or missing IDs. Reusing the same idempotency key
and payload was accepted, while changing the payload under that key returned
HTTP 409 in all iterations. The API and all three NATS nodes were healthy after
the run. This exercises restarting the `nats1` container after acknowledgments;
it does not simulate loss of the Docker host, site, or region.

Each reconciliation run writes new synthetic vaccination records to the
persistent local database; it does not clean them up.

The rejection table's columns in an existing database may differ from
`database\init.sql`: the current DDL declares `rejection_id` and `received_at`,
while the inspected local database has `reject_id` and `rejected_at`.
`CREATE TABLE IF NOT EXISTS` does not rename columns on an existing table.
Workers insert only `record_data` and `rejection_reason`, allowing either
schema's generated ID and timestamp defaults to work; this is schema drift,
not the reason the JetStream stream is empty.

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

### Milestone 4 E1 reconciliation

The E1 runner derives temperature UUIDs from the JSON payload. UTC timestamps
arrive as `+00:00` strings but the API's Pydantic JSON serialization emits
`Z`; UUIDv5 therefore differed between the runner's evidence log and the
database ledger even though the records were accepted and stored. The runner
now normalizes UTC timestamps to `Z` before calculating expected IDs. Reports
created before this fix can show temperature IDs as both lost and phantom; do
not use those reports as valid reconciliation evidence. Confirm a short
smoke-run reconciles cleanly before starting the standard three 10-minute E1
repetitions. Reconciliation also fails if a sent request times out without an
API acknowledgement, even if a worker stores the record afterward; that is an
uncertain delivery, not a confirmed successful acknowledgement.
The API reads ledger statuses once and marks pending records published with a
single update per batch. A three-repetition 10-second smoke run passed with no
request errors and 331/331 records acknowledged and reconciled per repetition.
That nonstandard smoke is not a passing standard E1 result.

The standard E1 baseline at `k=20` completed three 600-second repetitions but
did not pass: mean throughput was 24.41 vaccinations/s and 2.12 temperatures/s
against targets of 30.55 and 2.65, and each repetition missed its queue-drain
deadline. Follow-up inspection found that the runner queried JetStream through
a follower; its consumer counters could report zero pending while the consumer
leader still had a backlog. The runner now reads each durable consumer from its
current leader. At the latest diagnostic snapshot, 22,508 messages were
pending and 10 were awaiting acknowledgement; the nearby ledger check found
22,581 vaccination rows still `published` and 21,348 `stored` with matching
physical rows. These are time-sensitive counts while the worker drains the
backlog. Keep E2–E6 and further load tests paused until the backlog drains and
stored-record reconciliation succeeds. The read-only snapshot is in
[`queue-diagnostic-20261202T0806Z.json`](evidence/milestone4/queue-diagnostic-20261202T0806Z.json);
the original E1 report is in
[`experiment-E1-baseline-summary.json`](evidence/milestone4/m4-k20-20261202T064400Z-a028e4/experiment-E1-baseline-summary.json).

The follow-up also found the `db-schema` service repeatedly retrying
`database/init.sql`: CockroachDB rejected the integer cast of the zero-padded
child number `0000000008`. Casting through `DECIMAL` fixes the conversion; the
live schema job then inserted the allocator row and exited successfully after
creating the indexes. This job started after E1's last published message, so it
does not explain E1's measured failure, but its retries and index work added
load during post-run draining. A leader-side snapshot at 08:34Z showed 20,218
pending and 3 awaiting acknowledgement; three CockroachDB schema-change GC jobs
were still running and database-node CPU remained high. See
[`e1-drain-followup-20261202T0822Z.json`](evidence/milestone4/e1-drain-followup-20261202T0822Z.json).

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
  API responses for 10 seconds per running app instance. The dashboard offers
  opt-in 10-, 30-, or 60-second refresh, facility filtering, and an alerts-only
  view for recent temperature readings. The API retains a separate 60-second
  stale snapshot so concurrent readers can get a clearly marked last-known
  summary while another request refreshes an expired cache entry.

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
