# NIDH Bottleneck Analysis, Optimizations, and Test Report

**Prepared:** 2026-12-04  
**Scope:** Code-level bottleneck diagnosis, implemented optimizations, and offline/unit test verification for `NIDH-Prototype`.  
**Important Boundary:** All test runs executed during this review are **offline/mocked unit tests** (`36/36` passing). Live Docker Compose services were **not** rebuilt or re-benchmarked after these edits; therefore, live Milestone 4 experiment metrics (`E1`–`E6`) still reflect the pre-optimization baseline evidence until re-tested on a rebuilt stack.

---

## 1. Baseline Evidence Reviewed (Pre-Optimization)

| Experiment / Check | Evidence File | Outcome | Key Measured Findings |
| :--- | :--- | :--- | :--- |
| **Standard E1 (`k=20`, 3 × 600s)** | `evidence/milestone4/m4-k20-20261202T064400Z-a028e4/experiment-E1-baseline-summary.json` | **Failed** | Mean throughput: `24.41` vax/s (target `30.55`) and `2.12` temp/s (target `2.65`). Mean `p95` request latency: `20,455.41 ms` (vaccinations) and `14,290.39 ms` (temperatures). All 3 repetitions missed the `180s` drain deadline. |
| **E1 Repetition 1 Detail** | `evidence/milestone4/m4-k20-20261202T064400Z-a028e4/experiment-E1-baseline-1.json` | **Failed** | `db1..db3` CPU averaged `136.16%`, `244.84%`, `291.09%` (peaks up to `425.62%`), while `nidh-ingestion-api` averaged `17.94%` and `nidh-vaccination-processor` averaged `3.11%`. `69` batches skipped per stream; `12,989` of `17,591` acknowledged records remained pending at drain timeout. |
| **E1 Drain Follow-up** | `evidence/milestone4/e1-drain-followup-20261202T0822Z.json` | **Diagnostic** | Temperature consumers were at `0` pending while vaccination consumers held `21,218` pending (`08:22:12Z`) and drained at ~`1.3 messages/s` (`20,218` pending at `08:34:50Z`). |
| **Standard E3 (`k=20`, 200 readers, 600s)** | `evidence/milestone4/m4-k20-20261202T120948Z-71d843/experiment-E3-concurrent-users.json` | **Failed** | Error rates: `94.92%` (`dashboard_facility`), `82.15%` (`dashboard_hot`), `65.88%` (`temperatures`), `69.67%` (`vaccinations`) due to 15s/30s `ReadTimeout`s and HTTP `503`s. `389` skipped batches per stream. `nidh-api-https` peaked at `185.3%` CPU; `db2`/`db3` averaged `325.7%`/`281.33%` CPU. |
| **Nonstandard E3 Smoke (`k=20`, 5 readers, 10s)** | `evidence/milestone4/m4-k20-20261203T234154Z-fb097d/experiment-E3-concurrent-users.json` | **Passed (Smoke)** | `331/331` records sent, acknowledged, stored, and reconciled (`0` errors, drained in `38.86s`). Does not replace the failed 200-reader standard E3 run. |
| **Rejection Replay Runs (3 runs)** | `evidence/rejections/rejection-replay-*/result.json` | **Failed (3/3)** | Earlier saved runs failed with status `published` instead of `stored`, a temperature rejection timeout, and CockroachDB clock skew (`604.14ms`). |
| **M4 E2, E4, E5, E6** | `generator/milestone4.py` | **Not Run** | Implemented in the harness, not executed. |

---

## 2. Code-Level Bottleneck Findings

### 2.1 Vaccination Worker (`workers/processor.py`)
* **Root Pattern Found:** Unlike `workers/temperature_processor.py` (which pulls `batch=100` and bulk-inserts/updates inside a single transaction), `workers/processor.py` ran in 1 container with a single sequential loop over `VACCINATION_P0`..`P2`, pulling `batch=10` (blocking up to `1s` on any empty partition) and processing **1 record at a time** with **2 separate CockroachDB transactions per record** (`save_valid` insert + `mark_batch_record` ledger update).
* **Impact:** Explains why `TEMPERATURE` consumers kept `0` pending messages while `VACCINATION_P0..P2` accumulated >`22,000` pending messages and drained at ~`1.3 msg/s` while `nidh-vaccination-processor` CPU stayed under `9%`.

### 2.2 Ingestion API Write Path (`api/main.py`)
* **Row-by-Row Ledger Inserts:** `_publish_batch` executed one `INSERT INTO ingestion_batch_records` round-trip per record in a Python loop (up to 500 SQL round-trips per batch).
* **Unconditional Single-Row Hotspot:** Every vaccination batch ran `UPDATE child_id_allocator SET next_child_number = GREATEST(next_child_number, $1) WHERE allocator_id = 1`, contending on a single CockroachDB row across concurrent batches even when `next_child_number` did not need to advance.
* **`FOR UPDATE` Transaction Held Across Network I/O:** `_publish_batch` opened a `FOR UPDATE` CockroachDB transaction and held both the row lock and the `asyncpg` connection while sequentially awaiting `js.publish(...)` for every record in the batch.
* **Connection Pool Ceiling:** `db_pool` had `max_size=5` shared across ingestion batches, analytics reads, and synchronous audit writes inside a single Uvicorn process.
* **Transient Failover Gap (`E4-F1`):** `_publish_batch` retried `SerializationError`, but did not retry transient connection drops (`ConnectionDoesNotExistError`, `PostgresConnectionError`, `InterfaceError`) when HAProxy failed over away from a killed DB node.

### 2.3 Analytics Read Path & Caching (`api/main.py`)
* **Synchronous Audit DB Write on Every Cache Hit:** `_authorize_read` executed a synchronous `INSERT INTO read_audit_log` in CockroachDB **before** `_cached_response` checked Redis. Under E3's 200 concurrent readers (~40 reads/s), Redis cache hits still consumed `db_pool` connections and generated ~40 DB writes/s.
* **Duplicate Full-Table Scan in `district_summary`:** Executed both `GROUP BY district_id` (with `COUNT(DISTINCT child_id)` and `COUNT(DISTINCT facility_id)`) and a second `SELECT COUNT(*) FROM vaccination_records`.
* **Cold-Miss `503` Timeout (`E3`):** Random `facility-summary` requests across `F0001`–`F3200` with a 10s TTL caused ~96% cache misses; under DB pool saturation, waiting readers hit `CACHE_COLD_MISS_WAIT_SECONDS = 5` and returned HTTP `503` (`"Analytics summary is not available during its initial refresh"`).

### 2.4 Load Harness Bottlenecks (`generator/milestone4.py`)
* **Per-Record File Open/Flush:** `Evidence.log_ids()` opened, wrote 1 line, flushed, and closed `.jsonl` files once **per `record_id`** under a global `threading.Lock` shared with `Monitor`.
* **No TLS Session Reuse on Ingestion:** `post_batch()` used `requests.post(...)` rather than `requests.Session()`, forcing a new TCP + TLS handshake against Caddy (`:8443`) on every batch.
* **Subprocess Monitoring Overhead & Shared Client Cap:** `Monitor` ran `docker stats --no-stream` (which timed out after `15s` in E1) and `docker compose exec` every `5s`, while both streams shared `IN_FLIGHT_LIMIT = 64` and `max_workers=16`.

---

## 3. Optimizations Implemented

### 3.1 `workers/processor.py`
* Added concurrent per-partition consumption (`consume_partition` via `asyncio.gather` across `p0`, `p1`, `p2`) with `BATCH_SIZE=100` (env-configurable via `VACCINATION_BATCH_SIZE`) and `pool` `max_size=6`.
* Implemented batched `process_batch()` and `_insert_vaccination_batch()`:
  * Validates all messages in the pulled batch, deduplicates intra-batch UUID replays, rejects intra-batch UUID payload conflicts and `(child_id, vaccine_code, dose_no)` logical duplicates.
  * Queries existing `record_id`s and `(child_id, vaccine_code, dose_no)` tuples in bulk, performs a single multi-row `INSERT INTO vaccination_records ... ON CONFLICT DO NOTHING RETURNING record_id`, bulk-inserts `rejected_records` (`executemany`), and bulk-updates `ingestion_batch_records` (`executemany`) within **one CockroachDB transaction** (with `SerializationError` retries) before acking.

### 3.2 `api/main.py`
* **Bulk Ledger Insert:** Replaced the per-record `INSERT INTO ingestion_batch_records` loop in `_publish_batch` with a single multi-row `INSERT ... ON CONFLICT (idempotency_key, record_index) DO NOTHING`.
* **Targeted Allocator Update:** Changed `child_id_allocator` update to `WHERE allocator_id = 1 AND next_child_number < $1` to skip unnecessary row writes when the allocator is already ahead.
* **Lock-Free Concurrent NATS Publish:** Released the CockroachDB connection/transaction before publishing pending records concurrently via `asyncio.gather`, then performed a short second transaction to mark records `published` and the batch `accepted`.
* **Transient DB Failover Retries:** Added `TRANSIENT_DB_ERRORS` (`SerializationError`, `ConnectionDoesNotExistError`, `PostgresConnectionError`, `InterfaceError`, `ConnectionResetError`, `OSError`) to `_publish_batch`'s retry loop.
* **Larger DB Pool:** Raised `db_pool` `min_size=2`, `max_size=DB_POOL_MAX_SIZE` (default `20`, up from `5`).
* **Buffered Read Auditing:** Added `_audit_flush_loop` and `_flush_audit_batch` in `lifespan` so `"allowed"` `read_audit_log` entries buffer in a bounded `asyncio.Queue` (`10,000` max) and flush via `executemany` every `0.25s` or `100` entries (and drain on shutdown). `"denied"` entries remain synchronous and fail-closed (`503` if `db_pool is None`).
* **Single-Query `district_summary` & Smoother Cold-Miss Wait:** Computed `total_records` from the grouped `districts` rows (eliminating the second table scan) and tuned `_cached_response` wait polling (`0.05s` interval, `10s` wait).

### 3.3 `generator/milestone4.py`
* **Batched `Evidence.log_ids()`:** Formats all IDs in the batch and performs one `open` + `write` + `flush` under `self.lock`.
* **Persistent Ingestion Sessions:** `post_batch()` now reuses a thread-local `requests.Session()` (`_ingestion_session()`), resetting it (`_reset_ingestion_session()`) on `RequestException`.

---

## 4. Tests Added and Verified

All four component/unit test suites were executed in `.venv` after the final edits and **all 36 tests passed**:

| Suite | Files | Result | Duration | What Was Tested (Mocked / Offline) |
| :--- | :--- | :--- | :--- | :--- |
| **Generator Unit Tests** | `generator/test_annex_b.py`, `generator/test_milestone4.py` | **13/13 passed** | `0.035s` | Annex B 1,024-byte vaccination & ~120-byte temperature contracts, 150 districts, campaign shape, UUIDv5 timestamp normalization, leader-side queue snapshot parsing, strict reconciliation, single-append `Evidence.log_ids`, and `post_batch` session reuse. |
| **Vaccination Worker Unit Tests** *(new)* | `workers/test_processor.py` | **3/3 passed** | `0.036s` | Multi-row `process_batch` inserts + bulk ledger updates, intra-batch/DB UUID replays & conflicts, logical duplicates, invalid JSON rejections in mixed batches, and `nak` behavior on DB errors (fake asyncpg/NATS objects). |
| **API Unit Tests** | `api/test_main.py`, `api/test_dashboard_endpoints.py` | **10/10 passed** | `0.164s` | Single bulk ledger insert, NATS publish outside DB transactions, idempotent batch replay, transient `ConnectionDoesNotExistError` retry, buffered `read_audit_log` batch flushing, single-query `district_summary`, pagination/filtering, RBAC scoping, and concurrent child-ID allocation (fake DB/JetStream). |
| **Dashboard Unit Tests** | `dashboard/test_app.py` | **10/10 passed** | `5.435s` | Streamlit `AppTest` flows for overview, alert pagination, record lookup, child selection, vaccination/temperature form submission, and error handling (mocked `api_client`). |

---

## 5. Remaining Gaps & Recommended Next Steps

1. **Unaddressed Architectural/Schema Items:**
   * `database/init.sql` does not enforce a `UNIQUE` index on `vaccination_records (child_id, vaccine_code, dose_no)`. Keep `vaccination-processor` at `1` replica unless a unique constraint is added, or concurrent worker instances could race on conflicting edits.
   * `facility-summary` (`WHERE facility_id = $1`) still misses Redis frequently under uniform random `F0001`–`F3200` queries and `idx_vaccination_facility_district` does not cover `child_id`.
   * `district_summary` still runs `COUNT(DISTINCT ...)` on `vaccination_records` every 10s rather than reading a pre-aggregated summary table.
   * `E4-F6` (`docker compose restart ingestion-api`) still interrupts the single `ingestion-api` container because `milestone4.py` `post_batch()` does not retry `502`/`503` and `finish_experiment()` fails on any non-zero `error_rate`.
   * Host hardware (`< 16 GiB` RAM, `< 40 GiB` free disk) and 6 co-located Raft/storage nodes on one disk remain a physical ceiling for lower scale divisors (`k <= 5`).

2. **Required Live Verification Before Updating Presentation/Report Numbers:**
   * Rebuild the modified services:
     ```powershell
     docker compose up --build -d ingestion-api vaccination-processor
     ```
   * Verify `GET /health` is healthy and JetStream leader-side consumer pending/ack-pending counts are `0`.
   * Run `python .\generator\reconcile.py` and a short smoke check first, then re-run standard **E1** and **E3** (and **E2**, **E4**–**E6** as time permits) to collect fresh post-optimization measured evidence.
