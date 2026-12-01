"""Run an official Flightgen workload and reconcile it with the application."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from http.client import HTTPException
import json
import math
from pathlib import Path
import re
import statistics
import sys
import threading
import time
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import ProxyHandler, Request, build_opener
import uuid


READ_ROUTES = {
    "summary": "/api/summary",
    "list": "/api/objects",
    "no_hit_search": "/api/objects",
}


def request_json(base, route, *, method="GET", query=None, payload=None, timeout=5):
    url = base.rstrip("/") + route
    if query:
        url += "?" + urlencode(query)
    headers = {"Accept": "application/json"}
    body = None
    if payload is not None:
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        headers["Content-Type"] = "application/json"
    request = Request(url, data=body, headers=headers, method=method)
    # Compose publishes both control ports on loopback. System proxies must not
    # intercept them.
    with build_opener(ProxyHandler({})).open(request, timeout=timeout) as response:
        raw = response.read()
    document = json.loads(raw)
    if not isinstance(document, dict):
        raise ValueError(f"{route} did not return a JSON object")
    return document, raw


def write_json(path: Path, value: dict):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def collect_reads(args, run_id, category, stop, started_at, samples):
    query = {"run": run_id}
    if category != "summary":
        query["limit"] = 25
    if category == "no_hit_search":
        query["q"] = "__missing_benchmark_object_" + run_id
    while not stop.is_set():
        started = time.monotonic()
        sample = {"elapsed_seconds": round(started - started_at, 4)}
        try:
            document, _ = request_json(
                args.app_url, READ_ROUTES[category], query=query, timeout=args.read_timeout
            )
            if category == "summary" and type(document.get("objects")) is not int:
                raise ValueError("summary response has no object count")
            if category != "summary" and not isinstance(document.get("items"), list):
                raise ValueError("list response has no items array")
            if category == "no_hit_search":
                if document["items"]:
                    raise ValueError("the no-hit query unexpectedly found objects")
                sample["scan_limited"] = document.get("scan_limited") is True
            sample["ok"] = True
        except (OSError, HTTPException, ValueError) as error:
            sample["ok"] = False
            sample["error"] = str(error)
            if isinstance(error, HTTPError):
                sample["status"] = error.code
                error.close()
        elapsed = time.monotonic() - started
        sample["latency_ms"] = round(elapsed * 1000, 3)
        samples.append(sample)
        stop.wait(max(0, args.read_interval - elapsed))


def summarize_reads(samples):
    durations = sorted(sample["latency_ms"] for sample in samples if sample["ok"])
    summary = {
        "requests": len(samples),
        "successful_requests": len(durations),
        "errors": len(samples) - len(durations),
        "scan_limited_responses": sum(sample.get("scan_limited", False) for sample in samples),
        "latency_ms": {},
        "samples": samples,
    }
    if durations:
        values = summary["latency_ms"]
        values["mean"] = round(statistics.mean(durations), 3)
        values["p50"] = round(statistics.median(durations), 3)
        values["max"] = durations[-1]
        # Do not report tail percentiles below the minimum sample count.
        if len(durations) >= 20:
            values["p95"] = durations[math.ceil(0.95 * len(durations)) - 1]
        if len(durations) >= 100:
            values["p99"] = durations[math.ceil(0.99 * len(durations)) - 1]
    return summary


def settings_for(args, run_id):
    cap = args.max_batches
    if cap is None:
        nominal_objects = args.rate * args.duration_seconds
        nominal_batches = (nominal_objects + args.batch_size - 1) // args.batch_size
        cap = max(1000, 3 * nominal_batches)
    return {
        "workload": "objects",
        "target_url": args.target_url,
        "test_id": run_id,
        "seed": args.seed,
        "batch_size": args.batch_size,
        "workers": args.workers,
        "objects_per_second": args.rate,
        "rate_profile": "bursty",
        "ramp_seconds": args.ramp_seconds,
        "duration_seconds": args.duration_seconds,
        "max_batches": cap,
        "retries": 2,
        "objects": {"scenario": "evolving", "tree_every_batches": 10},
    }


def poll_run(args, directory, started_at, samples, stop, workers):
    deadline = started_at + args.duration_seconds + 30
    previous_print = started_at
    while time.monotonic() < deadline:
        status, raw = request_json(args.generator_url, "/status")
        stats = status.get("stats") or {}
        if status.get("state") == "finished":
            (directory / "status.json").write_bytes(raw)
            return
        if (
            args.read_interval > 0
            and not workers
            and stats.get("tree_acknowledged_revision", 0) >= 1
        ):
            for category, category_samples in samples.items():
                worker = threading.Thread(
                    target=collect_reads,
                    args=(args, directory.name, category, stop, started_at, category_samples),
                    name=f"read-{category}",
                )
                workers.append(worker)
                worker.start()
        now = time.monotonic()
        if now - previous_print >= 5:
            print(
                f"  {now - started_at:.1f}s: "
                f"{stats.get('acknowledged_objects', 0):,} acknowledged objects, "
                f"tree {stats.get('tree_acknowledged_revision', 0)}",
                flush=True,
            )
            previous_print = now
        time.sleep(args.status_interval)
    raise RuntimeError("generator did not reach finished state before the deadline")


def receipt_metrics(receipt):
    stats = receipt["stats"]
    elapsed = stats["elapsed_seconds"]
    objects = stats["acknowledged_objects"]
    return {
        "offered_objects_per_second": stats["target_objects_per_second"],
        "acknowledged_objects_per_second": round(objects / elapsed, 3) if elapsed else None,
        "elapsed_seconds": elapsed,
        "finish_reason": stats.get("finish_reason"),
        "acknowledged_objects": objects,
        "acknowledged_batches": stats["acknowledged_batches"],
        "http_attempts": stats.get("http_attempts"),
        "http_429": stats.get("http_429"),
        "http_4xx": stats.get("http_4xx"),
        "http_5xx": stats.get("http_5xx"),
        "network_errors": stats.get("network_errors"),
        "timeouts": stats.get("timeouts"),
        "retries": stats.get("retries"),
        "interrupted_requests": stats.get("interrupted_requests"),
        "latency_ms": {"mean": stats.get("average_latency_ms"), "max": stats.get("max_latency_ms")},
    }


def stop_if_owned(args, run_id):
    status, _ = request_json(args.generator_url, "/status", timeout=3)
    config = status.get("config") or {}
    if config.get("test_id") == run_id and status.get("state") not in ("idle", "finished"):
        request_json(args.generator_url, "/stop", method="POST", timeout=3)


def benchmark(args, verify_receipt):
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    run_id = args.test_id or f"bench-{stamp}-{uuid.uuid4().hex[:10]}"
    directory = args.output_dir / run_id
    directory.mkdir(parents=True, exist_ok=False)
    settings = settings_for(args, run_id)
    report = {
        "test_id": run_id,
        "requested_config": settings,
        "read_interval_seconds": args.read_interval,
        "ok": False,
    }
    samples = {category: [] for category in READ_ROUTES}
    stop = threading.Event()
    workers = []
    start_attempted = False
    finished = False
    print(f"Run {run_id}. Evidence directory: {directory}", flush=True)
    try:
        health, _ = request_json(args.app_url, "/healthz")
        status, _ = request_json(args.generator_url, "/status")
        if health.get("status") != "ok" or status.get("state") not in ("idle", "finished"):
            raise RuntimeError("application must be healthy and generator available before starting")
        started_at = time.monotonic()
        start_attempted = True
        applied, raw = request_json(args.generator_url, "/start", method="POST", payload=settings)
        (directory / "start.json").write_bytes(raw)
        if applied.get("test_id") != run_id:
            raise RuntimeError("generator returned a different test ID")
        poll_run(args, directory, started_at, samples, stop, workers)
        finished = True
        stop.set()
        receipt, raw = request_json(args.generator_url, "/receipt", timeout=15)
        (directory / "receipt.json").write_bytes(raw)
        observed, raw = request_json(
            args.app_url, "/api/verify", query={"run": run_id}, timeout=30
        )
        (directory / "verification.json").write_bytes(raw)
        report["applied_config"] = receipt["config"]
        report["ingest"] = receipt_metrics(receipt)
        report["reconciliation"] = verify_receipt(receipt, observed)
        if not report["reconciliation"]["ok"]:
            report["recovery_reconciliation"] = verify_receipt(receipt, observed, recovery=True)
        report["ended_by_duration"] = report["ingest"]["finish_reason"] == "duration"
        report["ok"] = (
            report["reconciliation"]["ok"]
            and report["ended_by_duration"]
            and report["ingest"]["acknowledged_objects"] > 0
        )
    except (KeyboardInterrupt, OSError, HTTPException, RuntimeError, ValueError, KeyError) as error:
        report["error"] = "interrupted" if isinstance(error, KeyboardInterrupt) else str(error)
        if isinstance(error, HTTPError):
            error.close()
    finally:
        stop.set()
        for worker in workers:
            worker.join()
        if start_attempted and not finished:
            try:
                stop_if_owned(args, run_id)
            except (OSError, HTTPException, ValueError) as error:
                report["stop_error"] = str(error)
                if isinstance(error, HTTPError):
                    error.close()
        report["reads"] = {category: summarize_reads(data) for category, data in samples.items()}
        write_json(directory / "report.json", report)
    if "error" in report:
        print("Benchmark failed:", report["error"], file=sys.stderr)
    if "ingest" in report:
        print(json.dumps(report["ingest"], ensure_ascii=True))
    print(f"Report: {directory / 'report.json'}", flush=True)
    return 0 if report["ok"] else 1


def integer_at_least(minimum):
    def validate(raw):
        try:
            value = int(raw)
        except ValueError as error:
            raise argparse.ArgumentTypeError("expected an integer") from error
        if value < minimum:
            raise argparse.ArgumentTypeError(f"must be at least {minimum}")
        return value
    return validate


def url_argument(raw):
    parsed = urlsplit(raw)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise argparse.ArgumentTypeError("expected an HTTP URL")
    return raw


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--app-url", type=url_argument, default="http://127.0.0.1:8000")
    parser.add_argument("--generator-url", type=url_argument, default="http://127.0.0.1:9001")
    parser.add_argument("--target-url", type=url_argument, default="http://app:8000/ingest")
    parser.add_argument("--rate", type=integer_at_least(1), required=True, help="offered objects per second")
    parser.add_argument("--batch-size", type=integer_at_least(1), default=20)
    parser.add_argument("--duration-seconds", type=integer_at_least(1), default=45)
    parser.add_argument("--ramp-seconds", type=integer_at_least(0), default=5)
    parser.add_argument("--workers", type=integer_at_least(1), default=4)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--max-batches", type=integer_at_least(1), help="defaults to 3 times the nominal batch count, minimum 1,000")
    parser.add_argument("--read-interval", type=float, default=2, help="seconds between samples of each read route; 0 disables reads")
    parser.add_argument("--read-timeout", type=float, default=2, help="timeout in seconds for each application read")
    parser.add_argument("--status-interval", type=float, default=1, help="seconds between generator status checks")
    parser.add_argument("--test-id", help="unique run ID; defaults to a timestamp and random suffix")
    parser.add_argument("--output-dir", type=Path, required=True, help="directory for raw receipts and JSON reports")
    args = parser.parse_args()
    if args.ramp_seconds > args.duration_seconds:
        parser.error("--ramp-seconds cannot exceed --duration-seconds")
    if not math.isfinite(args.read_interval) or args.read_interval < 0:
        parser.error("--read-interval must be finite and nonnegative")
    if any(not math.isfinite(value) or value <= 0 for value in (args.read_timeout, args.status_interval)):
        parser.error("--read-timeout and --status-interval must be finite and positive")
    if args.test_id and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,79}", args.test_id):
        parser.error("--test-id must use 1 to 80 ASCII letters, numbers, dots, hyphens or underscores")
    if __package__:
        from .verify import verify_receipt
    else:
        from verify import verify_receipt
    return benchmark(args, verify_receipt)


if __name__ == "__main__":
    raise SystemExit(main())
