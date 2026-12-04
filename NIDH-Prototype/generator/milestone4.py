import argparse
import asyncio
import json
import math
import os
import platform
import random
import shutil
import statistics
import subprocess
import threading
import time
import uuid
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable
from uuid import NAMESPACE_URL, uuid5

import asyncpg
import requests

from annex_b import CHILD_COUNT, NEW_CHILD_START, make_temperature_record, make_vaccination_record

ROOT = Path(__file__).resolve().parents[1]
API_URL = os.getenv("NIDH_API_URL", "https://localhost:8443")
CA_BUNDLE = os.getenv("NIDH_CA_BUNDLE") or True
DB_URL = os.getenv("NIDH_TEST_DB_URL", "postgresql://root@localhost:26257/nidh")
NATS_MONITOR_URL = os.getenv("NIDH_NATS_MONITOR_URL", "http://localhost:8222")
NATS_NODE_SERVICES = {
    "nidh-nats1": "nats1",
    "nidh-nats2": "nats2",
    "nidh-nats3": "nats3",
}
OUTPUT_ROOT = ROOT / "evidence" / "milestone4"
SCALE_DIVISORS = (20, 10, 5, 2, 1)
NATIONAL_BASELINE_VACCINATIONS = 611
NATIONAL_BASELINE_TEMPERATURES = 53
NATIONAL_CAMPAIGN_PEAK = 815
NATIONAL_CAMPAIGN_RECORDS = 1_100_000
BASELINE_SECONDS = 600
CAMPAIGN_SECONDS = 1_800
USER_TEST_SECONDS = 600
IN_FLIGHT_LIMIT = 64
MAX_RECORDS_PER_BATCH = 500
READER_INTERVAL_SECONDS = 5
SATURATION_P95_MS = 2_000
FAULT_HOLD_SECONDS = 15
FAULTS = ("F1", "F2", "F6")


def percentile(values: list[float], percent: int) -> float:
    ordered = sorted(values)
    if not ordered:
        return 0.0
    index = max(0, math.ceil(percent / 100 * len(ordered)) - 1)
    return round(ordered[index] * 1000, 2)


def campaign_rate(second: int, divisor: int) -> float:
    if second < 300:
        national_rate = NATIONAL_CAMPAIGN_PEAK * (second + 1) / 300
    elif second < 1_200:
        national_rate = NATIONAL_CAMPAIGN_PEAK
    elif second < CAMPAIGN_SECONDS:
        national_rate = NATIONAL_CAMPAIGN_PEAK * (
            1 - (second - 1_200 + 1) / 600
        )
    else:
        return 0.0
    return national_rate / divisor


def json_line(path: Path, payload: dict[str, Any], lock: threading.Lock) -> None:
    with lock, path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(payload, separators=(",", ":"), sort_keys=True))
        file.write("\n")
        file.flush()


class Evidence:
    def __init__(self, directory: Path, run_id: str, divisor: int):
        self.directory = directory
        self.directory.mkdir(parents=True, exist_ok=True)
        self.run_id = run_id
        self.divisor = divisor
        self.lock = threading.Lock()
        self.sent_path = directory / "sent.jsonl"
        self.ack_path = directory / "acknowledged.jsonl"
        self.resource_path = directory / "resources.jsonl"
        self.queue_path = directory / "queue.jsonl"
        self.expected_rejections: set[str] = set()
        self.manifest_path = directory / "manifest.json"
        self.manifest = {
            "run_id": run_id,
            "scale_divisor": divisor,
            "started_at": datetime.now(timezone.utc).isoformat(),
            "api_url": API_URL,
            "measured_environment": environment_info(),
            "experiments": [],
            "expected_rejected_ids": [],
        }
        self.write_manifest()

    def write_manifest(self) -> None:
        self.manifest["expected_rejected_ids"] = sorted(
            self.expected_rejections
        )
        self.manifest_path.write_text(
            json.dumps(self.manifest, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )

    def log_ids(
        self,
        path: Path,
        ids: list[str],
        batch_key: str,
        stream: str,
        experiment: str,
    ) -> None:
        if not ids:
            return
        now = datetime.now(timezone.utc).isoformat()
        lines = "".join(
            json.dumps(
                {
                    "timestamp": now,
                    "run_id": self.run_id,
                    "experiment": experiment,
                    "stream": stream,
                    "batch_key": batch_key,
                    "record_id": record_id,
                },
                separators=(",", ":"),
                sort_keys=True,
            )
            + "\n"
            for record_id in ids
        )
        with self.lock, path.open("a", encoding="utf-8") as file:
            file.write(lines)
            file.flush()

    def record_experiment(self, result: dict[str, Any]) -> None:
        self.manifest["experiments"].append(result)
        name = "".join(
            character if character.isalnum() or character in "-_" else "-"
            for character in result["experiment"]
        )
        (self.directory / f"experiment-{name}.json").write_text(
            json.dumps(result, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        self.write_manifest()


class Metrics:
    def __init__(self):
        self.lock = threading.Lock()
        self.latencies: dict[str, list[float]] = defaultdict(list)
        self.statuses: dict[str, Counter[str]] = defaultdict(Counter)
        self.errors: dict[str, list[str]] = defaultdict(list)
        self.records_attempted: Counter[str] = Counter()
        self.records_acknowledged: Counter[str] = Counter()
        self.batches_attempted: Counter[str] = Counter()
        self.batches_acknowledged: Counter[str] = Counter()
        self.skipped_batches: Counter[str] = Counter()

    def record(
        self,
        stream: str,
        elapsed: float,
        status: int | None,
        record_count: int,
        error: str | None = None,
    ) -> None:
        with self.lock:
            self.latencies[stream].append(elapsed)
            status_key = str(status) if status is not None else "network_error"
            if error and status is not None and 200 <= status < 300:
                status_key = f"{status}_invalid"
            self.statuses[stream][status_key] += 1
            self.records_attempted[stream] += record_count
            self.batches_attempted[stream] += 1
            if status is not None and 200 <= status < 300 and error is None:
                self.records_acknowledged[stream] += record_count
                self.batches_acknowledged[stream] += 1
            if error and len(self.errors[stream]) < 20:
                self.errors[stream].append(error)

    def summary(self) -> dict[str, Any]:
        with self.lock:
            latency_summary = {
                stream: {
                    "requests": len(values),
                    "p50_ms": percentile(values, 50),
                    "p95_ms": percentile(values, 95),
                    "p99_ms": percentile(values, 99),
                    "max_ms": round(max(values) * 1000, 2) if values else 0,
                }
                for stream, values in self.latencies.items()
            }
            response_summary = {
                stream: dict(counts)
                for stream, counts in self.statuses.items()
            }
            error_rate = {}
            for stream, counts in self.statuses.items():
                total = sum(counts.values())
                failed = sum(
                    count
                    for status, count in counts.items()
                    if not status.startswith("2")
                    or status.endswith("_invalid")
                )
                error_rate[stream] = round(failed / total, 6) if total else 0
            return {
                "request_latency_ms": latency_summary,
                "response_statuses": response_summary,
                "error_rate": error_rate,
                "records_attempted": dict(self.records_attempted),
                "records_acknowledged": dict(self.records_acknowledged),
                "batches_attempted": dict(self.batches_attempted),
                "batches_acknowledged": dict(self.batches_acknowledged),
                "skipped_batches": dict(self.skipped_batches),
                "errors": dict(self.errors),
            }


def queue_snapshot() -> dict[str, Any]:
    response = requests.get(
        f"{NATS_MONITOR_URL}/jsz",
        params={
            "streams": "true",
            "consumers": "true",
            "config": "true",
        },
        timeout=5,
    )
    response.raise_for_status()
    payload = response.json()
    accounts = payload.get("account_details")
    if not isinstance(accounts, list):
        raise ValueError("JetStream monitoring response has no account details")

    stream_details = [
        stream
        for account in accounts
        if isinstance(account, dict)
        for stream in (
            account.get("stream_detail")
            if isinstance(account.get("stream_detail"), list)
            else []
        )
        if isinstance(stream, dict)
    ]
    if not stream_details:
        raise ValueError("JetStream monitoring response has no streams")

    leader_by_consumer: dict[tuple[str, str], str] = {}
    streams = []
    messages = 0
    bytes_stored = 0
    for stream in stream_details:
        stream_name = stream.get("name")
        state = stream.get("state")
        if not stream_name or not isinstance(state, dict):
            raise ValueError("JetStream stream state is incomplete")
        streams.append(stream_name)
        try:
            messages += int(state["messages"])
            bytes_stored += int(state["bytes"])
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError(
                f"JetStream stream counters are invalid for {stream_name}"
            ) from error
        consumers = stream.get("consumer_detail", [])
        if not isinstance(consumers, list):
            raise ValueError(
                f"JetStream consumer details are invalid for {stream_name}"
            )
        for consumer in consumers:
            if not isinstance(consumer, dict):
                raise ValueError(
                    f"JetStream consumer state is invalid for {stream_name}"
                )
            consumer_name = consumer.get("name")
            leader = (consumer.get("cluster") or {}).get("leader")
            if not consumer_name or not leader:
                raise ValueError(
                    f"JetStream consumer state is incomplete for {stream_name}"
                )
            if leader not in NATS_NODE_SERVICES:
                raise ValueError(
                    f"Unknown JetStream consumer leader {leader!r}"
                )
            leader_by_consumer[(stream_name, consumer_name)] = leader

    if not leader_by_consumer:
        raise ValueError("JetStream monitoring response has no consumers")

    leader_payloads: dict[str, dict[str, Any]] = {}
    # Followers can report stale zero-pending counters for active consumers.
    for leader in set(leader_by_consumer.values()):
        service = NATS_NODE_SERVICES[leader]
        result = subprocess.run(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                service,
                "wget",
                "-qO-",
                "http://localhost:8222/jsz?streams=true&consumers=true&config=true",
            ],
            cwd=ROOT,
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
        leader_payload = json.loads(result.stdout)
        if not isinstance(leader_payload, dict):
            raise ValueError(f"Invalid JetStream response from {leader}")
        leader_payloads[leader] = leader_payload

    consumer_details = []
    for (stream_name, consumer_name), leader in leader_by_consumer.items():
        leader_accounts = leader_payloads[leader].get("account_details")
        if not isinstance(leader_accounts, list):
            raise ValueError(f"JetStream leader {leader} returned no account details")
        leader_streams = [
            stream
            for account in leader_accounts
            if isinstance(account, dict)
            for stream in (
                account.get("stream_detail")
                if isinstance(account.get("stream_detail"), list)
                else []
            )
            if isinstance(stream, dict) and stream.get("name") == stream_name
        ]
        if len(leader_streams) != 1:
            raise ValueError(
                f"JetStream leader {leader} did not return stream {stream_name}"
            )
        leader_consumer_details = leader_streams[0].get("consumer_detail", [])
        if not isinstance(leader_consumer_details, list):
            raise ValueError(
                f"JetStream consumers are invalid for {stream_name}"
            )
        leader_consumers = [
            consumer
            for consumer in leader_consumer_details
            if isinstance(consumer, dict)
            if consumer.get("name") == consumer_name
        ]
        if len(leader_consumers) != 1:
            raise ValueError(
                f"JetStream leader {leader} did not return consumer {consumer_name}"
            )
        consumer = leader_consumers[0]
        if (consumer.get("cluster") or {}).get("leader") != leader:
            raise ValueError(
                f"JetStream leadership changed while sampling {consumer_name}"
            )
        delivered = consumer.get("delivered") or {}
        ack_floor = consumer.get("ack_floor") or {}
        try:
            pending = int(consumer["num_pending"])
            ack_pending = int(consumer["num_ack_pending"])
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError(
                f"JetStream counters are invalid for {consumer_name}"
            ) from error
        consumer_details.append(
            {
                "stream": stream_name,
                "consumer": consumer_name,
                "leader": leader,
                "delivered_stream_seq": delivered.get("stream_seq"),
                "ack_floor_stream_seq": ack_floor.get("stream_seq"),
                "pending": pending,
                "ack_pending": ack_pending,
            }
        )

    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "messages": messages,
        "bytes": bytes_stored,
        "streams": len(streams),
        "consumers": len(consumer_details),
        "pending": sum(item["pending"] for item in consumer_details),
        "ack_pending": sum(item["ack_pending"] for item in consumer_details),
        "stream_names": streams,
        "consumer_details": consumer_details,
    }


def resource_snapshot() -> dict[str, Any]:
    result = subprocess.run(
        [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}|{{.MemPerc}}",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=15,
    )
    containers = []
    for line in result.stdout.splitlines():
        name, cpu, memory, memory_percent = line.split("|")
        if not name.startswith("nidh-"):
            continue
        containers.append(
            {
                "name": name,
                "cpu_percent": float(cpu.rstrip("%")),
                "memory_usage": memory,
                "memory_percent": float(memory_percent.rstrip("%")),
            }
        )
    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "containers": containers,
    }


def environment_info() -> dict[str, Any]:
    result = subprocess.run(
        [
            "docker",
            "info",
            "--format",
            "{{.NCPU}}|{{.MemTotal}}",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=15,
    )
    docker_cpus, docker_memory = result.stdout.strip().split("|")
    disk = shutil.disk_usage(ROOT)
    host_memory = None
    if os.name == "nt":
        memory_result = subprocess.run(
            [
                "powershell",
                "-NoProfile",
                "-Command",
                "(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory",
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=15,
        )
        host_memory = int(memory_result.stdout.strip())
    return {
        "classification": "Measured",
        "operating_system": platform.platform(),
        "logical_cpu_count": os.cpu_count(),
        "host_physical_memory_bytes": host_memory,
        "docker_cpu_count": int(docker_cpus),
        "docker_memory_bytes": int(docker_memory),
        "workspace_disk_free_bytes": disk.free,
        "annex_a_reference": {
            "logical_cpus_minimum": 4,
            "memory_minimum_bytes": 16 * 1024**3,
            "free_disk_minimum_bytes": 40 * 1024**3,
        },
        "profile_deviation": {
            "host_memory_below_annex_a": (
                host_memory is not None
                and host_memory < 16 * 1024**3
            ),
            "docker_memory_below_annex_a": int(docker_memory) < 16 * 1024**3,
            "free_disk_below_annex_a": disk.free < 40 * 1024**3,
        },
    }


class Monitor:
    def __init__(
        self,
        evidence: Evidence,
        experiment: str,
        interval: float = 5,
    ):
        self.evidence = evidence
        self.experiment = experiment
        self.interval = interval
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._sample, daemon=True)
        self.errors: list[str] = []

    def _sample(self) -> None:
        while not self.stop_event.is_set():
            for path, sampler in (
                (self.evidence.resource_path, resource_snapshot),
                (self.evidence.queue_path, queue_snapshot),
            ):
                try:
                    sample = sampler()
                    sample["experiment"] = self.experiment
                    json_line(path, sample, self.evidence.lock)
                except (
                    requests.RequestException,
                    subprocess.SubprocessError,
                    ValueError,
                ) as error:
                    self.errors.append(f"{path.name}: {error}")
            self.stop_event.wait(self.interval)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.stop_event.set()
        self.thread.join(timeout=self.interval + 5)


class Profile:
    def __init__(self, divisor: int, seed: int, used_child_numbers: set[int]):
        self.divisor = divisor
        self.random = random.Random(seed)
        self.used_child_numbers = used_child_numbers
        self.next_child = NEW_CHILD_START + seed % (CHILD_COUNT - NEW_CHILD_START)
        self.hot_district_fraction = 0.0
        self.hot_district_records = 0
        self.total_vaccination_records = 0

    def allocate_child(self) -> int:
        starting_number = self.next_child
        while self.next_child in self.used_child_numbers:
            self.next_child += 1
            if self.next_child >= CHILD_COUNT:
                self.next_child = NEW_CHILD_START
            if self.next_child == starting_number:
                raise RuntimeError("Synthetic child ID pool exhausted")
        child_number = self.next_child
        self.used_child_numbers.add(child_number)
        self.next_child += 1
        if self.next_child >= CHILD_COUNT:
            self.next_child = NEW_CHILD_START
        return child_number

    def vaccinations(self, count: int) -> list[dict[str, object]]:
        self.hot_district_fraction += count * 0.2
        hot_count = int(self.hot_district_fraction)
        self.hot_district_fraction -= hot_count
        records = []
        for index in range(count):
            district = (
                "D001"
                if index < hot_count
                else f"D{self.random.randint(2, 150):03d}"
            )
            records.append(
                make_vaccination_record(
                    child_number=self.allocate_child(),
                    district_id=district,
                    facility_id=f"F{self.random.randint(1, 3200):04d}",
                )
            )
            self.total_vaccination_records += 1
            self.hot_district_records += district == "D001"
        return records

    def temperatures(self, count: int) -> list[dict[str, object]]:
        if count > 3200:
            raise ValueError("A one-second sensor batch cannot exceed 3,200")
        sensors = self.random.sample(range(1, 3201), count)
        now = datetime.now(timezone.utc)
        return [
            make_temperature_record(
                sensor_number=sensor,
                facility_number=self.random.randint(1, 3200),
                ts=now,
                temp_c=self.random.uniform(2, 8),
            )
            for sensor in sensors
        ]


def temperature_record_id(record: dict[str, object]) -> str:
    canonical_record = dict(record)
    timestamp = canonical_record.get("ts")
    if isinstance(timestamp, str) and timestamp.endswith("+00:00"):
        canonical_record["ts"] = f"{timestamp[:-6]}Z"
    canonical = json.dumps(
        canonical_record,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return str(uuid5(NAMESPACE_URL, canonical))


def split_batches(
    records: list[dict[str, object]],
) -> list[list[dict[str, object]]]:
    return [
        records[offset : offset + MAX_RECORDS_PER_BATCH]
        for offset in range(0, len(records), MAX_RECORDS_PER_BATCH)
    ]


def record_ids(
    stream: str,
    records: list[dict[str, object]],
) -> list[str]:
    if stream == "vaccinations":
        return [str(record["record_id"]) for record in records]
    return [temperature_record_id(record) for record in records]


_thread_local = threading.local()


def _ingestion_session() -> requests.Session:
    session = getattr(_thread_local, "ingestion_session", None)
    if session is None:
        session = requests.Session()
        _thread_local.ingestion_session = session
    return session


def _reset_ingestion_session() -> None:
    session = getattr(_thread_local, "ingestion_session", None)
    if session is not None:
        session.close()
        _thread_local.ingestion_session = None


def post_batch(
    stream: str,
    records: list[dict[str, object]],
    key: str,
    experiment: str,
    evidence: Evidence,
    metrics: Metrics,
) -> bool:
    ids = record_ids(stream, records)
    batch_key = f"{stream[:-1]}:{key}" if stream == "vaccinations" else f"temperature:{key}"
    evidence.log_ids(evidence.sent_path, ids, batch_key, stream, experiment)
    started = time.perf_counter()
    status: int | None = None
    error = None
    try:
        response = _ingestion_session().post(
            f"{API_URL}/sync/{stream}",
            json={"records": records},
            headers={"Idempotency-Key": key},
            verify=CA_BUNDLE,
            timeout=30,
        )
        status = response.status_code
        if not 200 <= response.status_code < 300:
            try:
                error = str(response.json().get("detail", response.reason))
            except ValueError:
                error = response.reason
        else:
            try:
                accepted = response.json().get("status") == "accepted"
            except ValueError:
                accepted = False
            if not accepted:
                error = "Unexpected success response; status was not accepted"
            else:
                evidence.log_ids(
                    evidence.ack_path,
                    ids,
                    batch_key,
                    stream,
                    experiment,
                )
    except requests.RequestException as exc:
        _reset_ingestion_session()
        error = f"{type(exc).__name__}: {exc}"

    metrics.record(
        stream,
        time.perf_counter() - started,
        status,
        len(records),
        error,
    )
    return status is not None and 200 <= status < 300 and error is None


def read_request(
    endpoint: str,
    stream: str,
    metrics: Metrics,
    session: requests.Session,
) -> bool:
    auth = (
        os.getenv("NIDH_NATIONAL_ANALYST_USERNAME", "national-analyst-demo"),
        os.getenv("NIDH_NATIONAL_ANALYST_PASSWORD", "analyst-demo-only"),
    )
    started = time.perf_counter()
    status: int | None = None
    error = None
    try:
        response = session.get(
            f"{API_URL}{endpoint}",
            auth=auth,
            verify=CA_BUNDLE,
            timeout=15,
        )
        status = response.status_code
        if response.status_code >= 400:
            try:
                error = str(response.json().get("detail", response.reason))
            except ValueError:
                error = response.reason
    except requests.RequestException as exc:
        error = f"{type(exc).__name__}: {exc}"

    metrics.record(stream, time.perf_counter() - started, status, 0, error)
    return status is not None and 200 <= status < 300 and error is None


def reader_worker(
    stop: threading.Event,
    metrics: Metrics,
    random_seed: int,
    mix_counts: Counter[str],
    mix_lock: threading.Lock,
) -> None:
    rng = random.Random(random_seed)
    next_request = time.monotonic()
    with requests.Session() as session:
        while not stop.is_set():
            if rng.random() < 0.7:
                endpoint = "/analytics/district-summary"
                stream = "dashboard_hot"
            else:
                endpoint = (
                    "/analytics/facility-summary?facility_id="
                    f"F{rng.randint(1, 3200):04d}"
                )
                stream = "dashboard_facility"
            read_request(endpoint, stream, metrics, session)
            with mix_lock:
                mix_counts[stream] += 1
            next_request += READER_INTERVAL_SECONDS
            stop.wait(max(0, next_request - time.monotonic()))


def _batches_for(
    records: list[dict[str, object]],
    stream: str,
    second: int,
    evidence: Evidence,
    metrics: Metrics,
    experiment: str,
) -> list[tuple[str, list[dict[str, object]]]]:
    batches = []
    for batch_number, batch in enumerate(split_batches(records)):
        key = f"M4-{evidence.run_id}-{experiment}-{stream}-{second}-{batch_number}"
        batches.append((key, batch))
    return batches


def run_profile_load(
    experiment: str,
    duration: int,
    divisor: int,
    evidence: Evidence,
    vax_rate: Callable[[int], float] | float,
    temperature_rate: float,
    virtual_users: int = 0,
    stop_on_saturation: bool = False,
    profile: Profile | None = None,
) -> dict[str, Any]:
    if profile is None:
        profile = Profile(divisor, 0, set())
    metrics = Metrics()
    monitor = Monitor(evidence, experiment)
    reader_stop = threading.Event()
    reader_seed = divisor * 100_000 + duration
    reader_threads = []
    reader_mix: Counter[str] = Counter()
    reader_mix_lock = threading.Lock()
    if virtual_users:
        reader_threads = [
            threading.Thread(
                target=reader_worker,
                args=(
                    reader_stop,
                    metrics,
                    reader_seed + client_number,
                    reader_mix,
                    reader_mix_lock,
                ),
                daemon=True,
            )
            for client_number in range(virtual_users)
        ]

    intended_records = Counter()
    scheduled_records = Counter()
    vax_fraction = 0.0
    temp_fraction = 0.0
    pending = set()
    saturated = False
    stop_reason = None
    started_at = time.perf_counter()
    initial_hot_records = profile.hot_district_records
    initial_vaccination_records = profile.total_vaccination_records

    with monitor:
        for thread in reader_threads:
            thread.start()

        ticks_executed = 0
        with ThreadPoolExecutor(max_workers=16) as executor:
            for second in range(duration):
                ticks_executed += 1
                second_start = started_at + second
                rate = vax_rate(second) if callable(vax_rate) else vax_rate
                vax_fraction += rate
                temp_fraction += temperature_rate
                vax_count = int(vax_fraction)
                temp_count = int(temp_fraction)
                vax_fraction -= vax_count
                temp_fraction -= temp_count
                intended_records["vaccinations"] += vax_count
                intended_records["temperatures"] += temp_count

                completed = {future for future in pending if future.done()}
                for future in completed:
                    future.result()
                pending.difference_update(completed)

                if len(pending) >= IN_FLIGHT_LIMIT:
                    if vax_count:
                        metrics.skipped_batches["vaccinations"] += 1
                    if temp_count:
                        metrics.skipped_batches["temperatures"] += 1
                else:
                    for stream, records in (
                        ("vaccinations", profile.vaccinations(vax_count)),
                        ("temperatures", profile.temperatures(temp_count)),
                    ):
                        for key, batch in _batches_for(
                            records,
                            stream,
                            second,
                            evidence,
                            metrics,
                            experiment,
                        ):
                            scheduled_records[stream] += len(batch)
                            pending.add(
                                executor.submit(
                                    post_batch,
                                    stream,
                                    batch,
                                    key,
                                    experiment,
                                    evidence,
                                    metrics,
                                )
                            )

                if stop_on_saturation:
                    summary = metrics.summary()
                    has_errors = any(
                        any(
                            not status.startswith("2")
                            for status in counts
                        )
                        for counts in summary["response_statuses"].values()
                    )
                    has_skips = any(metrics.skipped_batches.values())
                    max_p95 = max(
                        (
                            item["p95_ms"]
                            for item in summary["request_latency_ms"].values()
                        ),
                        default=0,
                    )
                    if has_errors or has_skips or max_p95 > SATURATION_P95_MS:
                        saturated = True
                        stop_reason = (
                            "request errors, skipped work, or p95 latency "
                            f"over {SATURATION_P95_MS} ms"
                        )
                        break

                time.sleep(max(0, second_start + 1 - time.perf_counter()))

            for future in pending:
                future.result()

        reader_stop.set()
        for thread in reader_threads:
            thread.join(timeout=20)

    elapsed = time.perf_counter() - started_at
    active_seconds = max(1, ticks_executed)
    with reader_mix_lock:
        actual_mix = dict(reader_mix)
    return {
        "experiment": experiment,
        "scheduled_seconds": ticks_executed,
        "elapsed_seconds": round(elapsed, 2),
        "scale_divisor": divisor,
        "virtual_users": virtual_users,
        "target_records": dict(intended_records),
        "scheduled_records": dict(scheduled_records),
        "hot_district_vaccinations": (
            profile.hot_district_records - initial_hot_records
        ),
        "vaccinations_generated": (
            profile.total_vaccination_records - initial_vaccination_records
        ),
        "records_per_second": {
            stream: round(
                metrics.records_acknowledged[stream] / active_seconds,
                2,
            )
            for stream in ("vaccinations", "temperatures")
        },
        "saturated": saturated,
        "saturation_reason": stop_reason,
        "reader_mix": actual_mix,
        "metrics": metrics.summary(),
        "monitor_errors": monitor.errors,
    }


def wait_for_drain(
    evidence: Evidence,
    experiment: str,
    timeout_seconds: int = 180,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_seconds
    clear_samples = 0
    last_snapshot: dict[str, Any] = {}
    errors = []
    while time.monotonic() < deadline:
        try:
            last_snapshot = queue_snapshot()
            last_snapshot["experiment"] = experiment
            json_line(evidence.queue_path, last_snapshot, evidence.lock)
            if not last_snapshot["pending"] and not last_snapshot["ack_pending"]:
                clear_samples += 1
                if clear_samples >= 3:
                    return {
                        "drained": True,
                        "wait_seconds": round(
                            timeout_seconds - max(0, deadline - time.monotonic()),
                            2,
                        ),
                        "last_snapshot": last_snapshot,
                    }
            else:
                clear_samples = 0
        except (
            requests.RequestException,
            subprocess.SubprocessError,
            ValueError,
        ) as error:
            errors.append(str(error))
        time.sleep(2)
    return {
        "drained": False,
        "wait_seconds": timeout_seconds,
        "last_snapshot": last_snapshot,
        "errors": errors,
    }


def resource_summary(evidence: Evidence, experiment: str) -> dict[str, Any]:
    if not evidence.resource_path.exists():
        return {}
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    with evidence.resource_path.open(encoding="utf-8") as file:
        for line in file:
            sample = json.loads(line)
            if sample.get("experiment") != experiment:
                continue
            for container in sample.get("containers", []):
                grouped[container["name"]].append(container)
    return {
        container: {
            "samples": len(samples),
            "mean_cpu_percent": round(
                statistics.mean(item["cpu_percent"] for item in samples), 2
            ),
            "peak_cpu_percent": max(
                item["cpu_percent"] for item in samples
            ),
            "peak_memory_percent": max(
                item["memory_percent"] for item in samples
            ),
            "memory_at_peak_percent": next(
                item["memory_usage"]
                for item in reversed(samples)
                if item["memory_percent"]
                == max(sample["memory_percent"] for sample in samples)
            ),
        }
        for container, samples in grouped.items()
    }


def queue_summary(evidence: Evidence, experiment: str) -> dict[str, Any]:
    if not evidence.queue_path.exists():
        return {}
    samples = []
    with evidence.queue_path.open(encoding="utf-8") as file:
        for line in file:
            sample = json.loads(line)
            if sample.get("experiment") == experiment:
                samples.append(sample)
    if not samples:
        return {}
    return {
        "samples": len(samples),
        "peak_pending_messages": max(item["pending"] for item in samples),
        "peak_ack_pending_messages": max(
            item["ack_pending"] for item in samples
        ),
        "messages_first_sample": samples[0]["messages"],
        "messages_last_sample": samples[-1]["messages"],
    }


def read_log(path: Path, experiment: str) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as file:
        rows = [json.loads(line) for line in file if line.strip()]
    return [row for row in rows if row.get("experiment") == experiment]


def reconciliation_passed(
    sent_ids: set[str],
    acknowledged_ids: set[str],
    lost_ids: list[str],
    phantom_ids: list[str],
    unacknowledged_stored_ids: list[str],
    unexpected_rejected_ids: list[str],
    pending_ids: list[str],
    logical_duplicate_groups: list[dict[str, Any]],
) -> bool:
    return not (
        sent_ids - acknowledged_ids
        or lost_ids
        or phantom_ids
        or unacknowledged_stored_ids
        or unexpected_rejected_ids
        or pending_ids
        or logical_duplicate_groups
    )


async def reconcile_experiment(
    evidence: Evidence,
    experiment: str,
) -> dict[str, Any]:
    sent_rows = read_log(evidence.sent_path, experiment)
    ack_rows = read_log(evidence.ack_path, experiment)
    sent_ids = {row["record_id"] for row in sent_rows}
    ack_ids = {row["record_id"] for row in ack_rows}
    batch_keys = sorted({row["batch_key"] for row in sent_rows})
    expected_rejected = sent_ids & evidence.expected_rejections
    if not batch_keys:
        return {
            "experiment": experiment,
            "sent_ids": 0,
            "acknowledged_ids": 0,
            "stored_ids": 0,
            "lost_ids": [],
            "phantom_ids": [],
            "expected_rejected_ids": [],
            "queue_drained": False,
        }

    connection = await asyncpg.connect(DB_URL, ssl=False)
    try:
        await connection.execute("SET multiple_active_portals_enabled = true")
        ledger_rows = await connection.fetch(
            """
            SELECT idempotency_key, record_id, status
            FROM ingestion_batch_records
            WHERE idempotency_key = ANY($1::STRING[])
            """,
            batch_keys,
        )
        ledger = {
            str(row["record_id"]): (row["idempotency_key"], row["status"])
            for row in ledger_rows
        }
        vaccination_ids = [
            uuid.UUID(record_id)
            for record_id, (batch_key, _) in ledger.items()
            if batch_key.startswith("vaccination:")
        ]
        temperature_ids = [
            uuid.UUID(record_id)
            for record_id, (batch_key, _) in ledger.items()
            if batch_key.startswith("temperature:")
        ]
        stored_physical = set()
        if vaccination_ids:
            rows = await connection.fetch(
                """
                SELECT record_id FROM vaccination_records
                WHERE record_id = ANY($1::UUID[])
                """,
                vaccination_ids,
            )
            stored_physical.update(str(row["record_id"]) for row in rows)
        if temperature_ids:
            rows = await connection.fetch(
                """
                SELECT record_id FROM temperature_records
                WHERE record_id = ANY($1::UUID[])
                """,
                temperature_ids,
            )
            stored_physical.update(str(row["record_id"]) for row in rows)

        ledger_stored = {
            record_id
            for record_id, (_, status) in ledger.items()
            if status == "stored"
        }
        stored_ids = ledger_stored & stored_physical
        rejected_ids = {
            record_id
            for record_id, (_, status) in ledger.items()
            if status == "rejected"
        }
        if vaccination_ids:
            logical_duplicate_rows = await connection.fetch(
                """
                SELECT child_id, vaccine_code, dose_no, COUNT(*) AS row_count
                FROM vaccination_records
                WHERE record_id = ANY($1::UUID[])
                GROUP BY child_id, vaccine_code, dose_no
                HAVING COUNT(*) > 1
                """,
                vaccination_ids,
            )
        else:
            logical_duplicate_rows = []
    finally:
        await connection.close()

    phantom_ids = sorted(stored_ids - sent_ids)
    lost_ids = sorted(ack_ids - stored_ids - expected_rejected)
    unacknowledged_sent_ids = sorted(sent_ids - ack_ids)
    unacknowledged_stored_ids = sorted(stored_ids - ack_ids)
    pending_ids = sorted(
        record_id
        for record_id, (_, status) in ledger.items()
        if status in {"pending", "published"}
    )
    unexpected_rejected = sorted(rejected_ids - expected_rejected)
    return {
        "experiment": experiment,
        "sent_ids": len(sent_ids),
        "acknowledged_ids": len(ack_ids),
        "stored_ids": len(stored_ids),
        "lost_ids": lost_ids,
        "phantom_ids": phantom_ids,
        "unacknowledged_sent_ids": unacknowledged_sent_ids,
        "unacknowledged_but_stored_ids": unacknowledged_stored_ids,
        "expected_rejected_ids": sorted(expected_rejected),
        "unexpected_rejected_ids": unexpected_rejected,
        "pending_ids": pending_ids,
        "logical_duplicate_groups": [
            {
                "child_id": row["child_id"],
                "vaccine_code": row["vaccine_code"],
                "dose_no": row["dose_no"],
                "row_count": row["row_count"],
            }
            for row in logical_duplicate_rows
        ],
        "reconciliation_passed": reconciliation_passed(
            sent_ids,
            ack_ids,
            lost_ids,
            phantom_ids,
            unacknowledged_stored_ids,
            unexpected_rejected,
            pending_ids,
            logical_duplicate_rows,
        ),
    }


def finish_experiment(
    evidence: Evidence,
    result: dict[str, Any],
    drain_timeout: int = 180,
) -> dict[str, Any]:
    drain = wait_for_drain(
        evidence,
        result["experiment"],
        drain_timeout,
    )
    reconciliation = asyncio.run(
        reconcile_experiment(evidence, result["experiment"])
    )
    result["queue_drain"] = drain
    result["reconciliation"] = reconciliation
    result["resource_use"] = resource_summary(
        evidence,
        result["experiment"],
    )
    result["queue_observations"] = queue_summary(
        evidence,
        result["experiment"],
    )
    result["passed"] = bool(
        result["metrics"]
        and drain["drained"]
        and reconciliation["reconciliation_passed"]
        and not any(
            result["metrics"]["error_rate"].values()
        )
        and not any(result["metrics"]["skipped_batches"].values())
    )
    evidence.record_experiment(result)
    return result


async def existing_child_numbers() -> set[int]:
    connection = await asyncpg.connect(DB_URL, ssl=False)
    try:
        await connection.execute("SET multiple_active_portals_enabled = true")
        rows = await connection.fetch(
            """
            SELECT DISTINCT child_id
            FROM vaccination_records
            WHERE child_id LIKE 'SYN-%'
            """
        )
    finally:
        await connection.close()
    return {
        int(row["child_id"][4:])
        for row in rows
        if row["child_id"][4:].isdigit()
    }


def run_e1(
    evidence: Evidence,
    profile: Profile,
    divisor: int,
    duration: int,
) -> list[dict[str, Any]]:
    results = []
    for repetition in range(1, 4):
        experiment = f"E1-baseline-{repetition}"
        result = run_profile_load(
            experiment=experiment,
            duration=duration,
            divisor=divisor,
            evidence=evidence,
            vax_rate=NATIONAL_BASELINE_VACCINATIONS / divisor,
            temperature_rate=NATIONAL_BASELINE_TEMPERATURES / divisor,
            profile=profile,
        )
        result["repetition"] = repetition
        result["measured_or_calculated"] = {
            "target_rates": {
                "vaccinations_per_second": NATIONAL_BASELINE_VACCINATIONS
                / divisor,
                "temperature_readings_per_second": NATIONAL_BASELINE_TEMPERATURES
                / divisor,
            },
            "classification": "Calculated from Annex A national rates",
        }
        results.append(finish_experiment(evidence, result))
        print(json.dumps(results[-1], indent=2))
    spread = {}
    for metric in ("records_per_second", "request_latency_ms"):
        spread[metric] = {}
        for stream in ("vaccinations", "temperatures"):
            values = []
            for result in results:
                if metric == "records_per_second":
                    values.append(
                        result[metric].get(stream, 0)
                    )
                else:
                    values.append(
                        result["metrics"][metric]
                        .get(stream, {})
                        .get("p95_ms", 0)
                    )
            spread[metric][stream] = {
                "repetitions": values,
                "mean": round(statistics.mean(values), 2),
                "standard_deviation": round(
                    statistics.pstdev(values), 2
                ),
                "minimum": min(values),
                "maximum": max(values),
                "classification": "Measured",
            }
    summary = {
        "experiment": "E1-baseline-summary",
        "repetitions": len(results),
        "spread": spread,
        "all_repetitions_passed": all(
            result["passed"] for result in results
        ),
    }
    evidence.record_experiment(summary)
    print(json.dumps(summary, indent=2))
    return results


def run_e2(
    evidence: Evidence,
    profile: Profile,
    divisor: int,
    campaign_duration: int,
    step_duration: int,
) -> list[dict[str, Any]]:
    results = []
    campaign_scale = CAMPAIGN_SECONDS / campaign_duration
    campaign = run_profile_load(
        experiment="E2-campaign",
        duration=campaign_duration,
        divisor=divisor,
        evidence=evidence,
        vax_rate=lambda second: campaign_rate(
            min(CAMPAIGN_SECONDS - 1, int(second * campaign_scale)),
            divisor,
        ),
        temperature_rate=NATIONAL_BASELINE_TEMPERATURES / divisor,
        profile=profile,
    )
    campaign["campaign_shape"] = "5-minute ramp, 15-minute plateau, 10-minute decay"
    campaign["target_campaign_records"] = round(
        NATIONAL_CAMPAIGN_RECORDS / divisor
    )
    results.append(finish_experiment(evidence, campaign))
    print(json.dumps(results[-1], indent=2))

    plateau_rate = NATIONAL_CAMPAIGN_PEAK / divisor
    for multiplier in (2, 3):
        experiment = f"E2-step-{multiplier}x"
        result = run_profile_load(
            experiment=experiment,
            duration=step_duration,
            divisor=divisor,
            evidence=evidence,
            vax_rate=multiplier * plateau_rate,
            temperature_rate=NATIONAL_BASELINE_TEMPERATURES / divisor,
            stop_on_saturation=True,
            profile=profile,
        )
        result["requested_step_rate"] = multiplier * plateau_rate
        result["saturation_criterion"] = (
            f"Any non-2xx request, skipped batch, or p95 above "
            f"{SATURATION_P95_MS} ms"
        )
        results.append(finish_experiment(evidence, result))
        print(json.dumps(results[-1], indent=2))
        if result["saturated"]:
            break
    summary = {
        "experiment": "E2-campaign-and-step-summary",
        "results": results,
        "saturation_observed": any(
            result.get("saturated", False) for result in results
        ),
        "campaign_shape_classification": "Calculated from Annex A",
    }
    evidence.record_experiment(summary)
    print(json.dumps(summary, indent=2))
    return results


def run_e3(
    evidence: Evidence,
    profile: Profile,
    divisor: int,
    duration: int,
    virtual_users: int,
    experiment: str = "E3-concurrent-users",
) -> dict[str, Any]:
    result = run_profile_load(
        experiment=experiment,
        duration=duration,
        divisor=divisor,
        evidence=evidence,
        vax_rate=NATIONAL_BASELINE_VACCINATIONS / divisor,
        temperature_rate=NATIONAL_BASELINE_TEMPERATURES / divisor,
        virtual_users=virtual_users,
        profile=profile,
    )
    result["query_mix_target"] = {
        "hot_summary_percent": 70,
        "facility_summary_percent": 30,
    }
    result["facility_summary_endpoint"] = (
        f"{API_URL}/analytics/facility-summary"
    )
    finished = finish_experiment(evidence, result)
    print(json.dumps(finished, indent=2))
    return finished


def api_health() -> tuple[bool, str | None]:
    try:
        response = requests.get(
            f"{API_URL}/health",
            verify=CA_BUNDLE,
            timeout=3,
        )
        response.raise_for_status()
        payload = response.json()
        return payload.get("status") == "healthy", None
    except (requests.RequestException, ValueError) as error:
        return False, str(error)


def component_running(container: str) -> bool:
    result = subprocess.run(
        ["docker", "inspect", "--format", "{{.State.Running}}", container],
        capture_output=True,
        text=True,
        timeout=10,
        check=True,
    )
    return result.stdout.strip().lower() == "true"


def run_fault(fault: str) -> dict[str, Any]:
    started = time.monotonic()
    detected_seconds = None
    health_samples = []
    container = {"F1": "nidh-db1", "F2": "nidh-nats1"}.get(fault)

    if container:
        subprocess.run(["docker", "kill", container], check=True, timeout=30)
        hold_until = time.monotonic() + FAULT_HOLD_SECONDS
        while time.monotonic() < hold_until:
            healthy, error = api_health()
            health_samples.append(
                {
                    "elapsed_seconds": round(time.monotonic() - started, 2),
                    "healthy": healthy,
                    "error": error,
                }
            )
            if not healthy and detected_seconds is None:
                detected_seconds = round(time.monotonic() - started, 2)
            time.sleep(0.5)
        subprocess.run(["docker", "start", container], check=True, timeout=30)
    elif fault == "F6":
        process = subprocess.Popen(
            ["docker", "compose", "restart", "ingestion-api"],
            cwd=ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        while process.poll() is None:
            healthy, error = api_health()
            health_samples.append(
                {
                    "elapsed_seconds": round(time.monotonic() - started, 2),
                    "healthy": healthy,
                    "error": error,
                }
            )
            if not healthy and detected_seconds is None:
                detected_seconds = round(time.monotonic() - started, 2)
            time.sleep(0.5)
        output, _ = process.communicate(timeout=10)
        if process.returncode:
            raise RuntimeError(f"API restart failed: {output}")
    else:
        raise ValueError(f"Unsupported E4 fault: {fault}")

    recovery_deadline = time.monotonic() + 180
    required_container = container
    while time.monotonic() < recovery_deadline:
        healthy, error = api_health()
        is_running = (
            component_running(required_container)
            if required_container
            else healthy
        )
        if healthy and is_running:
            return {
                "fault": fault,
                "container": container,
                "detection_seconds": detected_seconds,
                "recovery_seconds": round(time.monotonic() - started, 2),
                "service_healthy_after": healthy,
                "container_running_after": is_running,
                "health_samples": health_samples,
                "hold_seconds": FAULT_HOLD_SECONDS if container else None,
            }
        time.sleep(1)
    raise RuntimeError(
        f"Service did not recover after {fault}; last health error: {error}"
    )


def run_fault_experiments(
    evidence: Evidence,
    profile: Profile,
    divisor: int,
    duration: int,
    faults: list[str],
) -> list[dict[str, Any]]:
    results = []
    pre_fault_seconds = duration // 2
    for fault in faults:
        load_holder: dict[str, Any] = {}
        load_errors: list[str] = []

        def run_load() -> None:
            try:
                load_holder["result"] = run_profile_load(
                    experiment=f"E4-{fault}",
                    duration=duration,
                    divisor=divisor,
                    evidence=evidence,
                    vax_rate=NATIONAL_BASELINE_VACCINATIONS / divisor,
                    temperature_rate=NATIONAL_BASELINE_TEMPERATURES / divisor,
                    profile=profile,
                )
            except Exception as error:
                load_errors.append(str(error))

        load_thread = threading.Thread(target=run_load)
        load_thread.start()
        time.sleep(pre_fault_seconds)
        fault_result = run_fault(fault)
        load_thread.join()
        if load_errors:
            raise RuntimeError(f"Load generator failed during {fault}: {load_errors}")
        result = load_holder["result"]
        result["fault_injection"] = fault_result
        result["steady_load_before_fault_seconds"] = pre_fault_seconds
        result["observation_seconds_after_fault"] = duration - pre_fault_seconds
        finished = finish_experiment(evidence, result)
        results.append(finished)
        print(json.dumps(finished, indent=2))
    return results


def run_e5(
    evidence: Evidence,
    profile: Profile,
    divisor: int,
    duration: int,
) -> dict[str, Any]:
    holder: dict[str, Any] = {}
    errors = []

    def run_load() -> None:
        try:
            holder["result"] = run_profile_load(
                experiment="E5-planned-restart",
                duration=duration,
                divisor=divisor,
                evidence=evidence,
                vax_rate=NATIONAL_BASELINE_VACCINATIONS / divisor,
                temperature_rate=NATIONAL_BASELINE_TEMPERATURES / divisor,
                profile=profile,
            )
        except Exception as error:
            errors.append(str(error))

    load_thread = threading.Thread(target=run_load)
    load_thread.start()
    restart_at = duration // 2
    time.sleep(restart_at)
    restart_started = time.monotonic()
    subprocess.run(
        ["docker", "compose", "restart", "vaccination-processor"],
        cwd=ROOT,
        check=True,
        timeout=120,
    )
    restart_duration = round(time.monotonic() - restart_started, 2)
    load_thread.join()
    if errors:
        raise RuntimeError(f"E5 load generator failed: {errors}")
    result = holder["result"]
    result["component_restarted"] = "vaccination-processor"
    result["restart_at_seconds"] = restart_at
    result["restart_duration_seconds"] = restart_duration
    finished = finish_experiment(evidence, result)
    print(json.dumps(finished, indent=2))
    return finished


def padded_record(record: dict[str, object]) -> dict[str, object]:
    record["payload"] = ""
    compact_size = len(
        json.dumps(record, separators=(",", ":"), ensure_ascii=True).encode()
    )
    padding_size = 1024 - compact_size
    if padding_size < 0:
        raise ValueError("Conflict record exceeds the Annex B size")
    record["payload"] = "x" * padding_size
    return record


def conflict_records(
    profile: Profile,
    child_count: int,
) -> tuple[list[dict[str, object]], list[dict[str, object]], list[str]]:
    first_edits = []
    second_edits = []
    children = []
    for _ in range(child_count):
        first = profile.vaccinations(1)[0]
        child_id = str(first["child_id"])
        children.append(child_id)
        first["vaccine_code"] = "PENTA"
        first["dose_no"] = 1
        padded_record(first)

        second = dict(first)
        second["record_id"] = str(uuid.uuid4())
        second["district_id"] = "D002" if first["district_id"] != "D002" else "D003"
        second["facility_id"] = (
            "F0002" if first["facility_id"] != "F0002" else "F0003"
        )
        second["batch_no"] = "SYN-BATCH-999999"
        second["device_id"] = "SYN-DEVICE-3200"
        second["device_ts"] = datetime.now(timezone.utc).isoformat().replace(
            "+00:00", "Z"
        )
        padded_record(second)
        first_edits.append(first)
        second_edits.append(second)
    return first_edits, second_edits, children


async def verify_conflicts(
    records: list[dict[str, object]],
    batch_keys: list[str],
    child_ids: list[str],
) -> dict[str, Any]:
    connection = await asyncpg.connect(DB_URL, ssl=False)
    try:
        await connection.execute("SET multiple_active_portals_enabled = true")
        rows = await connection.fetch(
            """
            SELECT record_id, status
            FROM ingestion_batch_records
            WHERE idempotency_key = ANY($1::STRING[])
            """,
            batch_keys,
        )
        status_by_id = {
            str(row["record_id"]): row["status"]
            for row in rows
        }
        records_by_child: dict[str, list[str]] = defaultdict(list)
        for record in records:
            records_by_child[str(record["child_id"])].append(
                str(record["record_id"])
            )
        conflicts = []
        rejected_ids = []
        for child_id in child_ids:
            ids = records_by_child[child_id]
            statuses = [status_by_id.get(record_id) for record_id in ids]
            conflicts.append(
                {
                    "child_id": child_id,
                    "record_ids": ids,
                    "statuses": statuses,
                }
            )
            if statuses.count("stored") != 1 or statuses.count("rejected") != 1:
                raise RuntimeError(
                    f"Expected one stored and one rejected edit for {child_id}; "
                    f"got {statuses}"
                )
            rejected_ids.extend(
                record_id
                for record_id, status in zip(ids, statuses)
                if status == "rejected"
            )
    finally:
        await connection.close()
    return {
        "conflict_policy": (
            "First transaction successfully stored for a child/vaccine/dose "
            "wins; the concurrent conflicting edit is retained as rejected."
        ),
        "children_checked": len(child_ids),
        "conflicts": conflicts,
        "expected_rejected_ids": rejected_ids,
    }


def run_e6(
    evidence: Evidence,
    profile: Profile,
) -> dict[str, Any]:
    metrics = Metrics()
    experiment = "E6-duplicates-conflicts"
    request_number = 0

    large_batch = profile.vaccinations(500)
    large_key = f"M4-{evidence.run_id}-E6-500-record-replay"
    post_batch(
        "vaccinations",
        large_batch,
        large_key,
        experiment,
        evidence,
        metrics,
    )
    for _ in range(3):
        request_number += 1
        post_batch(
            "vaccinations",
            large_batch,
            large_key,
            experiment,
            evidence,
            metrics,
        )

    retry_batches = []
    records = profile.vaccinations(1000)
    for batch_number, batch in enumerate(split_batches(records)):
        for record_group in (
            batch[offset : offset + 10]
            for offset in range(0, len(batch), 10)
        ):
            retry_batches.append(record_group)
    if len(retry_batches) != 100:
        raise RuntimeError("E6 setup did not create exactly 100 retry batches")
    for batch_number, batch in enumerate(retry_batches):
        key = f"M4-{evidence.run_id}-E6-small-{batch_number}"
        post_batch(
            "vaccinations",
            batch,
            key,
            experiment,
            evidence,
            metrics,
        )
        if batch_number < 3:
            post_batch(
                "vaccinations",
                batch,
                key,
                experiment,
                evidence,
                metrics,
            )

    first_edits, second_edits, child_ids = conflict_records(profile, 100)
    first_key = f"M4-{evidence.run_id}-E6-conflicts-A"
    second_key = f"M4-{evidence.run_id}-E6-conflicts-B"
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(
                post_batch,
                "vaccinations",
                first_edits,
                first_key,
                experiment,
                evidence,
                metrics,
            ),
            executor.submit(
                post_batch,
                "vaccinations",
                second_edits,
                second_key,
                experiment,
                evidence,
                metrics,
            ),
        ]
        for future in futures:
            future.result()

    drain = wait_for_drain(evidence, experiment, 180)
    conflict_result = asyncio.run(
        verify_conflicts(
            first_edits + second_edits,
            [f"vaccination:{first_key}", f"vaccination:{second_key}"],
            child_ids,
        )
    )
    evidence.expected_rejections.update(
        conflict_result["expected_rejected_ids"]
    )
    evidence.write_manifest()
    result = {
        "experiment": experiment,
        "large_batch_size": len(large_batch),
        "large_batch_replay_count": 3,
        "total_small_batches": len(retry_batches),
        "small_batches_replayed_once": 3,
        "concurrent_conflict_children": len(child_ids),
        "conflict_policy": conflict_result["conflict_policy"],
        "conflict_checks": conflict_result["children_checked"],
        "metrics": metrics.summary(),
        "queue_drain": drain,
        "conflict_records": conflict_result["conflicts"],
    }
    if not drain["drained"]:
        raise RuntimeError("E6 queue did not drain before conflict reconciliation")
    finished = finish_experiment(evidence, result)
    print(json.dumps(finished, indent=2))
    return finished


async def apply_facility_index() -> None:
    connection = await asyncpg.connect(DB_URL, ssl=False)
    try:
        await connection.execute("SET multiple_active_portals_enabled = true")
        await connection.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_vaccination_facility_district
            ON vaccination_records (facility_id, district_id)
            """
        )
    finally:
        await connection.close()


def run_optimization(
    evidence: Evidence,
    profile: Profile,
    divisor: int,
    duration: int,
    virtual_users: int,
    baseline_report: Path,
) -> dict[str, Any]:
    baseline = json.loads(baseline_report.read_text(encoding="utf-8"))
    baseline_p95 = baseline["metrics"]["request_latency_ms"][
        "dashboard_facility"
    ]["p95_ms"]
    asyncio.run(apply_facility_index())
    optimized = run_e3(
        evidence,
        profile,
        divisor,
        duration,
        virtual_users,
        experiment="OPT-post-facility-index",
    )
    optimized_p95 = optimized["metrics"]["request_latency_ms"][
        "dashboard_facility"
    ]["p95_ms"]
    improvement = (
        round((baseline_p95 - optimized_p95) / baseline_p95 * 100, 2)
        if baseline_p95
        else None
    )
    result = {
        "experiment": "Optimization-facility-index",
        "optimization": (
            "Add composite index on (facility_id, district_id) for "
            "audited facility summary queries."
        ),
        "baseline_report": str(baseline_report),
        "baseline_facility_query_p95_ms": baseline_p95,
        "optimized_facility_query_p95_ms": optimized_p95,
        "facility_query_p95_improvement_percent": improvement,
        "classification": {
            "index_change": "Applied",
            "latencies": "Measured",
            "improvement": "Calculated",
        },
        "post_optimization_run": optimized,
        "passed": optimized["passed"],
    }
    evidence.record_experiment(result)
    print(json.dumps(result, indent=2))
    return result


def run_scaling_model(
    evidence: Evidence,
    e2_report: Path,
    e3_report: Path,
    headroom: float,
) -> dict[str, Any]:
    e2_data = json.loads(e2_report.read_text(encoding="utf-8"))
    e3_data = json.loads(e3_report.read_text(encoding="utf-8"))
    e2_results = e2_data if isinstance(e2_data, list) else e2_data["results"]
    sustainable_rates = [
        result.get("records_per_second", {}).get("vaccinations", 0)
        for result in e2_results
        if result.get("metrics")
        and not any(result["metrics"]["error_rate"].values())
        and not any(result["metrics"]["skipped_batches"].values())
    ]
    measured_peak_write_rps = max(sustainable_rates, default=0)
    if measured_peak_write_rps <= 0:
        raise ValueError("E2 report has no measured vaccination throughput")

    read_metrics = e3_data["metrics"]["request_latency_ms"]
    read_request_count = sum(
        detail["requests"]
        for stream, detail in read_metrics.items()
        if stream.startswith("dashboard_")
    )
    e3_duration = e3_data["scheduled_seconds"]
    virtual_users = e3_data["virtual_users"]
    measured_read_rps = read_request_count / max(1, e3_duration)
    measured_read_rps_per_user = measured_read_rps / max(1, virtual_users)

    # Treat evenly distributed three-node cluster capacity as an assumption.
    database_nodes_measured = 3
    assumed_per_node_write = measured_peak_write_rps / database_nodes_measured
    write_capacity_after_headroom = assumed_per_node_write * (1 - headroom)
    write_target = NATIONAL_CAMPAIGN_PEAK + NATIONAL_BASELINE_TEMPERATURES
    write_nodes = math.ceil(write_target / write_capacity_after_headroom)
    assumed_per_node_read = measured_read_rps / database_nodes_measured
    read_target_rps = measured_read_rps_per_user * 20_500
    read_capacity_after_headroom = assumed_per_node_read * (1 - headroom)
    read_nodes = math.ceil(read_target_rps / read_capacity_after_headroom)
    result = {
        "experiment": "Scaling-model",
        "scale_divisor": evidence.divisor,
        "headroom_fraction": headroom,
        "measured": {
            "highest_e2_acknowledged_vaccinations_per_second": measured_peak_write_rps,
            "e3_dashboard_requests_per_second": round(measured_read_rps, 3),
            "e3_virtual_users": virtual_users,
        },
        "calculated": {
            "national_campaign_peak_vaccinations_per_second": NATIONAL_CAMPAIGN_PEAK,
            "assumed_national_temperature_rate_during_campaign": NATIONAL_BASELINE_TEMPERATURES,
            "combined_write_target_per_second": write_target,
            "write_capacity_per_database_node_before_headroom": round(
                assumed_per_node_write, 3
            ),
            "write_nodes_after_headroom": write_nodes,
            "national_read_concurrency": 20_500,
            "read_target_requests_per_second": round(read_target_rps, 3),
            "read_capacity_per_database_node_before_headroom": round(
                assumed_per_node_read, 3
            ),
            "read_nodes_after_headroom": read_nodes,
        },
        "assumptions": [
            "Linear scaling of per-node throughput; coordination and network overhead may invalidate this.",
            "Three CockroachDB nodes share observed cluster throughput evenly.",
            "Campaign sensors continue at the Annex A normal 53 readings/second.",
            "Each public viewer or analyst issues reads at the E3 measured per-user rate.",
            "Redis cache hit ratios and query mix in E3 represent national launch-day demand.",
            "The 30% headroom is a design assumption.",
        ],
        "report_sources": [str(e2_report), str(e3_report)],
        "classification": {
            "observed rates": "Measured",
            "capacity arithmetic": "Calculated",
            "linear scaling, workload equivalence, headroom": "Assumed",
        },
    }
    evidence.record_experiment(result)
    print(json.dumps(result, indent=2))
    return result


def read_hardware_warning(environment: dict[str, Any]) -> list[str]:
    warnings = []
    deviation = environment["profile_deviation"]
    if deviation["host_memory_below_annex_a"]:
        warnings.append(
            "Host physical memory is below Annex A's 16 GiB reference."
        )
    if deviation["docker_memory_below_annex_a"]:
        warnings.append(
            "Docker memory allocation is below Annex A's 16 GiB reference."
        )
    if deviation["free_disk_below_annex_a"]:
        warnings.append(
            "Free workspace disk is below Annex A's 40 GiB reference."
        )
    return warnings


async def database_preflight() -> str:
    connection = await asyncpg.connect(DB_URL, ssl=False)
    try:
        await connection.execute("SET multiple_active_portals_enabled = true")
        return str(await connection.fetchval("SELECT 1"))
    finally:
        await connection.close()


def preflight() -> dict[str, Any]:
    api_response = requests.get(
        f"{API_URL}/health",
        verify=CA_BUNDLE,
        timeout=10,
    )
    api_response.raise_for_status()
    api_health_result = api_response.json()
    if api_health_result.get("status") != "healthy":
        raise RuntimeError(f"API is not healthy: {api_health_result}")
    jetstream = queue_snapshot()
    database_result = asyncio.run(database_preflight())
    return {
        "api_health": api_health_result,
        "jetstream": {
            "streams": jetstream["streams"],
            "consumers": jetstream["consumers"],
            "pending": jetstream["pending"],
            "ack_pending": jetstream["ack_pending"],
        },
        "database_select_1": database_result,
        "ca_bundle_configured": bool(os.getenv("NIDH_CA_BUNDLE")),
        "classification": "Measured preflight",
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run reproducible NIDH Milestone 4 experiments."
    )
    parser.add_argument(
        "--experiment",
        required=True,
        choices=("e1", "e2", "e3", "e4", "e5", "e6", "optimize", "scaling"),
    )
    parser.add_argument(
        "--scale-divisor",
        type=int,
        choices=SCALE_DIVISORS,
        default=20,
    )
    parser.add_argument(
        "--duration-seconds",
        type=int,
        help="Override profile durations for a clearly-labelled non-standard run.",
    )
    parser.add_argument("--virtual-users", type=int, default=200)
    parser.add_argument("--faults", default=",".join(FAULTS))
    parser.add_argument("--seed", type=int, default=20261201)
    parser.add_argument("--baseline-report", type=Path)
    parser.add_argument("--e2-report", type=Path)
    parser.add_argument("--e3-report", type=Path)
    parser.add_argument("--headroom", type=float, default=0.30)
    parser.add_argument("--output-root", type=Path, default=OUTPUT_ROOT)
    args = parser.parse_args()

    if args.duration_seconds is not None and args.duration_seconds < 1:
        parser.error("--duration-seconds must be greater than zero")
    if not 0 < args.headroom < 1:
        parser.error("--headroom must be greater than zero and less than one")
    if args.experiment == "e3" and args.virtual_users < 1:
        parser.error("--virtual-users must be greater than zero")
    faults = [fault.strip().upper() for fault in args.faults.split(",") if fault.strip()]
    if args.experiment == "e4":
        if len(set(faults)) < 3 or not ({"F1", "F5"} & set(faults)):
            parser.error("E4 requires at least three faults and F1 or F5")
        if any(fault not in FAULTS for fault in faults):
            parser.error(f"Supported fault implementations: {', '.join(FAULTS)}")
    if args.experiment == "optimize" and not args.baseline_report:
        parser.error("--baseline-report is required for optimization")
    if args.experiment == "scaling" and not (args.e2_report and args.e3_report):
        parser.error("--e2-report and --e3-report are required for scaling")

    run_id = (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        + "-"
        + uuid.uuid4().hex[:6]
    )
    directory = args.output_root / f"m4-k{args.scale_divisor}-{run_id}"
    evidence = Evidence(directory, run_id, args.scale_divisor)
    environment = evidence.manifest["measured_environment"]
    warnings = read_hardware_warning(environment)
    evidence.manifest["hardware_warnings"] = warnings
    evidence.manifest["profile"] = {
        "standard_scale_divisor": args.scale_divisor,
        "duration_override_seconds": args.duration_seconds,
        "seed": args.seed,
        "classification": {
            "hardware": "Measured",
            "scale_divisor": "Chosen",
            "duration_override": "Assumed deviation" if args.duration_seconds else None,
        },
    }
    evidence.write_manifest()
    print(f"Evidence directory: {directory}")
    if warnings:
        print("HARDWARE PROFILE WARNINGS:")
        for warning in warnings:
            print(f"- {warning}")
    try:
        evidence.manifest["preflight"] = preflight()
    except (requests.RequestException, asyncpg.PostgresError, RuntimeError) as error:
        evidence.manifest["preflight"] = {
            "passed": False,
            "error": f"{type(error).__name__}: {error}",
        }
        evidence.write_manifest()
        raise SystemExit(
            "Milestone 4 preflight failed; no experiment was started: "
            f"{error}"
        ) from error
    evidence.write_manifest()

    if args.experiment == "scaling":
        run_scaling_model(
            evidence,
            args.e2_report,
            args.e3_report,
            args.headroom,
        )
        return

    used_children = asyncio.run(existing_child_numbers())
    profile_seed = args.seed + int(run_id[-6:], 16)
    profile = Profile(args.scale_divisor, profile_seed, used_children)
    default_duration = args.duration_seconds

    if args.experiment == "e1":
        run_e1(
            evidence,
            profile,
            args.scale_divisor,
            default_duration or BASELINE_SECONDS,
        )
    elif args.experiment == "e2":
        run_e2(
            evidence,
            profile,
            args.scale_divisor,
            default_duration or CAMPAIGN_SECONDS,
            default_duration or 300,
        )
    elif args.experiment == "e3":
        run_e3(
            evidence,
            profile,
            args.scale_divisor,
            default_duration or USER_TEST_SECONDS,
            args.virtual_users,
        )
    elif args.experiment == "e4":
        run_fault_experiments(
            evidence,
            profile,
            args.scale_divisor,
            default_duration or 600,
            faults,
        )
    elif args.experiment == "e5":
        run_e5(
            evidence,
            profile,
            args.scale_divisor,
            default_duration or 600,
        )
    elif args.experiment == "e6":
        run_e6(evidence, profile)
    elif args.experiment == "optimize":
        run_optimization(
            evidence,
            profile,
            args.scale_divisor,
            default_duration or USER_TEST_SECONDS,
            args.virtual_users,
            args.baseline_report,
        )


if __name__ == "__main__":
    main()



