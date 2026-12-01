import argparse
import json
import math
import os
import random
import threading
import time
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests

from annex_b import (
    CHILD_COUNT,
    NEW_CHILD_START,
    make_temperature_record,
    make_vaccination_record,
)

API_URL = os.getenv("NIDH_API_URL", "https://localhost:8443")
CA_BUNDLE = os.getenv("NIDH_CA_BUNDLE") or True
VACCINATIONS_PER_SECOND = 6
TEMPERATURES_PER_SECOND = 53
READ_INTERVAL_SECONDS = 5
MAX_IN_FLIGHT_BATCHES = 8


def percentile(values, percent):
    ordered = sorted(values)
    if not ordered:
        return 0
    index = max(0, math.ceil(percent / 100 * len(ordered)) - 1)
    return round(ordered[index] * 1000, 2)


def check_read_roles():
    district_username = os.getenv(
        "NIDH_DISTRICT_READER_USERNAME", "district-reader-demo"
    )
    district_password = os.getenv(
        "NIDH_DISTRICT_READER_PASSWORD", "district-demo-only"
    )
    district_id = os.getenv("NIDH_DISTRICT_READER_DISTRICT", "D001")
    analyst_username = os.getenv(
        "NIDH_NATIONAL_ANALYST_USERNAME", "national-analyst-demo"
    )
    analyst_password = os.getenv(
        "NIDH_NATIONAL_ANALYST_PASSWORD", "analyst-demo-only"
    )

    with requests.Session() as session:
        district_summary = session.get(
            f"{API_URL}/analytics/district-summary",
            auth=(district_username, district_password),
            verify=CA_BUNDLE,
            timeout=15,
        )
        if district_summary.status_code != 200:
            raise RuntimeError(
                "District reader was expected to access its summary; "
                f"received HTTP {district_summary.status_code}"
            )
        district_data = district_summary.json()
        if any(
            row["district"] != district_id
            for row in district_data["districts"]
        ):
            raise RuntimeError("District reader received data outside its scope")

        restricted_temperature = session.get(
            f"{API_URL}/analytics/temperature-summary",
            auth=(district_username, district_password),
            verify=CA_BUNDLE,
            timeout=15,
        )
        if restricted_temperature.status_code != 403:
            raise RuntimeError(
                "District reader temperature access was expected to return "
                f"HTTP 403; received HTTP {restricted_temperature.status_code}"
            )

        analyst_summary = session.get(
            f"{API_URL}/analytics/district-summary",
            auth=(analyst_username, analyst_password),
            verify=CA_BUNDLE,
            timeout=15,
        )
        if analyst_summary.status_code != 200:
            raise RuntimeError(
                "National analyst summary was expected to return HTTP 200; "
                f"received HTTP {analyst_summary.status_code}"
            )
        if (
            analyst_summary.json()["total_records"]
            < district_data["total_records"]
        ):
            raise RuntimeError("National summary is smaller than district scope")

        analyst_temperature = session.get(
            f"{API_URL}/analytics/temperature-summary",
            auth=(analyst_username, analyst_password),
            verify=CA_BUNDLE,
            timeout=15,
        )
        if analyst_temperature.status_code != 200:
            raise RuntimeError(
                "National analyst temperature access was expected to return "
                f"HTTP 200; received HTTP "
                f"{analyst_temperature.status_code}"
            )

        invalid_credentials = session.get(
            f"{API_URL}/analytics/district-summary",
            auth=(district_username, "invalid-password"),
            verify=CA_BUNDLE,
            timeout=15,
        )
        if invalid_credentials.status_code != 401:
            raise RuntimeError(
                "Invalid credentials were expected to return HTTP 401; "
                f"received HTTP {invalid_credentials.status_code}"
            )

    return {
        "district_scope": "passed",
        "district_temperature_denied": "passed",
        "national_analyst_access": "passed",
        "invalid_credentials_denied": "passed",
    }


def vaccination_batch():
    child_numbers = random.sample(
        range(NEW_CHILD_START, CHILD_COUNT), VACCINATIONS_PER_SECOND
    )
    return [
        make_vaccination_record(
            child_number=child_number,
            district_id="D001",
            facility_id="F0001",
        )
        for child_number in child_numbers
    ]


def temperature_batch():
    now = datetime.now(timezone.utc).isoformat()
    return [
        make_temperature_record(
            sensor_number=sensor_number,
            facility_number=random.randint(1, 3200),
            ts=datetime.fromisoformat(now),
            temp_c=random.uniform(2, 8),
        )
        for sensor_number in random.sample(
            range(1, 3201), TEMPERATURES_PER_SECOND
        )
    ]


def record_request(
    latencies,
    responses,
    errors,
    lock,
    endpoint,
    elapsed,
    status,
    error=None,
):
    with lock:
        latencies[endpoint].append(elapsed)
        status_key = str(status) if status is not None else "network_error"
        responses[endpoint][status_key] += 1
        if error and len(errors[endpoint]) < 5:
            errors[endpoint].append(error)


def publish_stream(
    endpoint,
    batch_factory,
    records_per_second,
    duration,
    run_id,
    stream_name,
    start_gate,
    start_time,
    latencies,
    responses,
    errors,
    latency_lock,
):
    def send_batch(tick, records):
        started_at = time.perf_counter()
        with requests.Session() as session:
            try:
                response = session.post(
                    f"{API_URL}{endpoint}",
                    json={"records": records},
                    headers={
                        "Idempotency-Key": f"LOAD-{run_id}-{stream_name}-{tick}"
                    },
                    verify=CA_BUNDLE,
                    timeout=20,
                )
            except requests.RequestException as exc:
                record_request(
                    latencies,
                    responses,
                    errors,
                    latency_lock,
                    stream_name,
                    time.perf_counter() - started_at,
                    None,
                    f"{type(exc).__name__}: {exc}",
                )
                return {"accepted": False, "records": 0}

        if response.status_code >= 400:
            try:
                detail = response.json().get("detail", response.reason)
            except ValueError:
                detail = response.reason
            record_request(
                latencies,
                responses,
                errors,
                latency_lock,
                stream_name,
                time.perf_counter() - started_at,
                response.status_code,
                f"HTTP {response.status_code}: {detail}",
            )
            return {"accepted": False, "records": 0}

        try:
            accepted = response.json().get("status") == "accepted"
        except ValueError:
            accepted = False
        if not accepted:
            record_request(
                latencies,
                responses,
                errors,
                latency_lock,
                stream_name,
                time.perf_counter() - started_at,
                response.status_code,
                f"Unexpected response for {stream_name} batch {tick}",
            )
            return {"accepted": False, "records": 0}

        record_request(
            latencies,
            responses,
            errors,
            latency_lock,
            stream_name,
            time.perf_counter() - started_at,
            response.status_code,
        )
        return {"accepted": True, "records": len(records)}

    scheduled_records = 0
    skipped_batches = 0
    records_sent = 0
    requests_sent = 0
    accepted_batches = 0
    failed_batches = 0
    pending = []
    with ThreadPoolExecutor(max_workers=MAX_IN_FLIGHT_BATCHES) as executor:
        start_gate.wait()
        for tick in range(duration):
            time.sleep(max(0, start_time + tick - time.perf_counter()))
            completed = [future for future in pending if future.done()]
            for future in completed:
                result = future.result()
                records_sent += result["records"]
                requests_sent += 1
                accepted_batches += result["accepted"]
                failed_batches += not result["accepted"]
                pending.remove(future)
            if len(pending) >= MAX_IN_FLIGHT_BATCHES:
                skipped_batches += 1
                continue

            records = batch_factory()
            pending.append(executor.submit(send_batch, tick, records))
            scheduled_records += len(records)

        for future in pending:
            result = future.result()
            records_sent += result["records"]
            requests_sent += 1
            accepted_batches += result["accepted"]
            failed_batches += not result["accepted"]
    return {
        "records": records_sent,
        "target_records": records_per_second * duration,
        "scheduled_records": scheduled_records,
        "skipped_batches": skipped_batches,
        "accepted_batches": accepted_batches,
        "failed_batches": failed_batches,
        "requests": requests_sent,
    }


def read_dashboard_api(
    duration,
    start_gate,
    start_time,
    latencies,
    responses,
    errors,
    latency_lock,
    client_number,
):
    auth = (
        os.getenv("NIDH_NATIONAL_ANALYST_USERNAME", "national-analyst-demo"),
        os.getenv("NIDH_NATIONAL_ANALYST_PASSWORD", "analyst-demo-only"),
    )
    endpoints = (
        "/analytics/district-summary",
        "/analytics/temperature-summary",
    )
    requests_made = 0
    with requests.Session() as session:
        start_gate.wait()
        time.sleep(max(0, start_time - time.perf_counter()))
        while time.perf_counter() < start_time + duration:
            for endpoint in endpoints:
                started_at = time.perf_counter()
                try:
                    response = session.get(
                        f"{API_URL}{endpoint}",
                        auth=auth,
                        verify=CA_BUNDLE,
                        timeout=15,
                    )
                except requests.RequestException as exc:
                    record_request(
                        latencies,
                        responses,
                        errors,
                        latency_lock,
                        "dashboard_reads",
                        time.perf_counter() - started_at,
                        None,
                        f"{type(exc).__name__}: {exc}",
                    )
                    requests_made += 1
                    continue
                error = None
                if response.status_code >= 400:
                    try:
                        detail = response.json().get("detail", response.reason)
                    except ValueError:
                        detail = response.reason
                    error = f"HTTP {response.status_code}: {detail}"
                record_request(
                    latencies,
                    responses,
                    errors,
                    latency_lock,
                    "dashboard_reads",
                    time.perf_counter() - started_at,
                    response.status_code,
                    error,
                )
                requests_made += 1
            remaining = start_time + duration - time.perf_counter()
            if remaining > 0:
                time.sleep(min(READ_INTERVAL_SECONDS, remaining))

    return {"client": client_number, "requests": requests_made}


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Bounded local workload check: average ingestion rates plus "
            "concurrent authenticated dashboard API reads."
        )
    )
    parser.add_argument(
        "--duration-seconds",
        type=int,
        default=30,
        help="Test duration, from 1 to 120 seconds (default: 30).",
    )
    parser.add_argument(
        "--dashboard-clients",
        type=int,
        default=10,
        help="Concurrent read clients, from 1 to 20 (default: 10).",
    )
    args = parser.parse_args()
    if not 1 <= args.duration_seconds <= 120:
        parser.error("--duration-seconds must be between 1 and 120")
    if not 1 <= args.dashboard_clients <= 20:
        parser.error("--dashboard-clients must be between 1 and 20")

    role_checks = check_read_roles()
    run_id = uuid.uuid4().hex[:12]
    start_gate = threading.Event()
    latency_lock = threading.Lock()
    latencies = defaultdict(list)
    responses = defaultdict(lambda: defaultdict(int))
    errors = defaultdict(list)

    start_time = time.perf_counter() + 0.5
    with ThreadPoolExecutor(max_workers=args.dashboard_clients + 2) as executor:
        futures = [
            executor.submit(
                publish_stream,
                "/sync/vaccinations",
                vaccination_batch,
                VACCINATIONS_PER_SECOND,
                args.duration_seconds,
                run_id,
                "VAX",
                start_gate,
                start_time,
                latencies,
                responses,
                errors,
                latency_lock,
            ),
            executor.submit(
                publish_stream,
                "/sync/temperatures",
                temperature_batch,
                TEMPERATURES_PER_SECOND,
                args.duration_seconds,
                run_id,
                "TEMP",
                start_gate,
                start_time,
                latencies,
                responses,
                errors,
                latency_lock,
            ),
        ]
        futures.extend(
            executor.submit(
                read_dashboard_api,
                args.duration_seconds,
                start_gate,
                start_time,
                latencies,
                responses,
                errors,
                latency_lock,
                client_number,
            )
            for client_number in range(1, args.dashboard_clients + 1)
        )
        start_gate.set()
        results = [future.result() for future in futures]

    completion_seconds = time.perf_counter() - start_time
    vaccination_result, temperature_result = results[:2]
    read_results = results[2:]
    output = {
        "run_id": run_id,
        "schedule_window_seconds": args.duration_seconds,
        "completion_seconds": round(completion_seconds, 2),
        "role_checks": role_checks,
        "ingestion": {
            "vaccinations": {
                **vaccination_result,
                "records_per_second": round(
                    vaccination_result["records"] / args.duration_seconds, 2
                ),
            },
            "temperatures": {
                **temperature_result,
                "records_per_second": round(
                    temperature_result["records"] / args.duration_seconds, 2
                ),
            },
        },
        "dashboard_api_read_clients": args.dashboard_clients,
        "dashboard_api_read_requests": sum(
            item["requests"] for item in read_results
        ),
        "request_latency_ms": {
            endpoint: {
                "requests": len(values),
                "p50": percentile(values, 50),
                "p95": percentile(values, 95),
                "max": round(max(values) * 1000, 2) if values else 0,
            }
            for endpoint, values in latencies.items()
        },
        "response_statuses": {
            endpoint: dict(status_counts)
            for endpoint, status_counts in responses.items()
        },
        "errors": dict(errors),
        "scope_note": (
            "Local single-host test; dashboard clients exercise authenticated "
            "API reads, not Streamlit WebSocket sessions or 600-user capacity. "
            f"Ingestion is capped at {MAX_IN_FLIGHT_BATCHES} in-flight batches "
            "per stream."
        ),
    }
    ingestion_complete = all(
        result["records"] == result["target_records"]
        and result["skipped_batches"] == 0
        and result["failed_batches"] == 0
        for result in (vaccination_result, temperature_result)
    )
    requests_successful = all(
        all(status.startswith("2") for status in status_counts)
        for status_counts in responses.values()
    )
    output["passed"] = ingestion_complete and requests_successful
    print(json.dumps(output, indent=2))
    if not output["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
