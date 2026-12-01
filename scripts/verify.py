"""Compare an official generator receipt with the application's verification API."""

import argparse
import base64
from itertools import islice
import json
import math
from pathlib import Path
import sys
from urllib.parse import urlencode
from urllib.request import urlopen


def bitmap_indices(encoded):
    """Return the numeric indices set in an LSB0 receipt bitmap."""
    data = base64.b64decode(encoded, validate=True)
    return {
        index * 8 + bit
        for index, byte in enumerate(data)
        if byte
        for bit in range(8)
        if byte & (1 << bit)
    }


def structured_difference(expected, actual):
    ordered = sorted(expected) if isinstance(expected, set) else expected
    extra = {key for key in actual if key not in expected}
    return {
        "missing": len(expected) - (len(actual) - len(extra)),
        "missing_examples": list(islice((key for key in ordered if key not in actual), 10)),
        "unexpected": len(extra),
        "unexpected_examples": sorted(extra)[:10],
    }


def nonnegative_int(value, name):
    if type(value) is not int or value < 0:
        raise ValueError(f"{name} must be a nonnegative integer")
    return value


def observed_ids(values, name):
    if not isinstance(values, list):
        raise ValueError(f"{name} must be an array of unique IDs")
    ids = {nonnegative_int(value, name) for value in values}
    if len(ids) != len(values):
        raise ValueError(f"{name} contains repeated IDs")
    return ids


def verify_receipt(receipt: dict, observed: dict, *, recovery: bool = False) -> dict:
    """Reconcile the official acknowledgment ledger with the application ledger."""
    config = receipt["config"]
    if receipt["format_version"] != 1 or receipt["bitmap_encoding"] != "lsb0" or config["workload"] != "objects":
        raise ValueError("expected a format-1 LSB0 objects-workload receipt")
    run = config["test_id"]
    if not isinstance(run, str) or not run.strip():
        raise ValueError("test_id must be a nonempty string")
    stats = receipt["stats"]
    sent = bitmap_indices(receipt["sent_bitmap"])
    acknowledged = bitmap_indices(receipt["ack_bitmap"])
    acknowledged_objects = nonnegative_int(stats["acknowledged_objects"], "acknowledged_objects")
    attempted_objects = nonnegative_int(stats["attempted_objects"], "attempted_objects")
    sent_tree = nonnegative_int(receipt["tree"]["attempted_revision"], "attempted_revision")
    ack_tree = nonnegative_int(receipt["tree"]["acknowledged_revision"], "acknowledged_revision")
    expected_revisions = range(1, ack_tree + 1)
    injections = receipt["injections"]
    duplicate_sent = bitmap_indices(injections["duplicate_sent_bitmap"])
    duplicate_acked = bitmap_indices(injections["duplicate_ack_bitmap"])
    fault_sent = bitmap_indices(injections["fault_sent_bitmap"])
    fault_acked = bitmap_indices(injections["fault_ack_bitmap"])
    fault_rejected = bitmap_indices(injections["fault_rejected_bitmap"])
    fault_offset = nonnegative_int(config["max_batches"], "max_batches")
    batch_size = nonnegative_int(config["batch_size"], "batch_size")
    injection_stats = stats.get("injections", {})
    fault_stats = [injection_stats.get(kind, {}) for kind in ("incomplete", "invalid")]
    fault_http_4xx = sum(stat.get("http_4xx", 0) for stat in fault_stats)
    fault_http_2xx = sum(stat.get("http_2xx", 0) for stat in fault_stats)

    actual_batches = observed_ids(observed["batch_ids"], "batch_ids")
    actual_revisions = observed_ids(observed["tree_revisions"], "tree_revisions")
    actual_objects = nonnegative_int(observed["objects"], "stored objects")
    actual_max_tree = max(actual_revisions, default=0)
    saved_faults = actual_batches & {fault_offset + index for index in fault_sent}
    batch_delta = structured_difference(acknowledged, actual_batches)
    tree_delta = structured_difference(expected_revisions, actual_revisions)
    mismatches = []
    if observed["run"] != run:
        mismatches.append("verification API returned another run")
    if not acknowledged or not acknowledged_objects or not ack_tree:
        mismatches.append("a verification run must acknowledge an object batch and its type tree")
    if (
        not acknowledged <= sent
        or len(acknowledged) != stats["acknowledged_batches"]
        or fault_offset <= 0
        or any(batch_id >= fault_offset for batch_id in sent)
        or batch_size <= 0
        or not len(acknowledged) <= acknowledged_objects <= len(acknowledged) * batch_size
        or not acknowledged_objects <= attempted_objects <= len(sent) * batch_size
    ):
        mismatches.append("the normal receipt counters or bitmaps are inconsistent")
    if ack_tree > sent_tree:
        mismatches.append("the receipt acknowledges a type-tree revision it did not attempt")
    if not duplicate_acked <= duplicate_sent <= sent or not duplicate_acked <= actual_batches:
        mismatches.append("the duplicate acknowledgment ledger is inconsistent")
    if (
        not (fault_acked | fault_rejected) <= fault_sent
        or not fault_sent <= sent
        or len(fault_rejected) > fault_http_4xx
    ):
        mismatches.append("the fault receipt bitmaps or HTTP counters are inconsistent")
    if fault_acked or fault_http_2xx or saved_faults:
        mismatches.append("the application accepted a fault-injected batch")
    if not recovery and fault_sent != fault_rejected:
        mismatches.append("not every sent fault-injected batch received a definitive 4xx rejection")

    if recovery:
        if not acknowledged <= actual_batches <= sent:
            mismatches.append("recovery must preserve every acknowledged batch and only store sent batches")
        extra_batches = len(actual_batches - acknowledged)
        minimum_objects = acknowledged_objects + extra_batches
        maximum_objects = min(attempted_objects, acknowledged_objects + extra_batches * batch_size)
        if not minimum_objects <= actual_objects <= maximum_objects:
            mismatches.append("recovered observation count falls outside the sent/acknowledged bounds")
        if (
            tree_delta["missing"] or 0 in actual_revisions
            or actual_max_tree != len(actual_revisions) or actual_max_tree > sent_tree
        ):
            mismatches.append("recovered type-tree revisions must be contiguous and within receipt bounds")
    else:
        minimum_objects = maximum_objects = acknowledged_objects
        if batch_delta["missing"] or batch_delta["unexpected"]:
            mismatches.append("stored batch IDs differ from normal acknowledged batch IDs")
        if actual_objects != acknowledged_objects:
            mismatches.append("stored observation count differs from normal acknowledged object count")
        if tree_delta["missing"] or tree_delta["unexpected"]:
            mismatches.append("stored type-tree revisions differ from the acknowledged revision range")

    elapsed = stats["elapsed_seconds"]
    if type(elapsed) not in (int, float) or not math.isfinite(elapsed) or elapsed < 0:
        raise ValueError("elapsed_seconds must be a finite nonnegative number")
    return {
        "run": run,
        "mode": "recovery" if recovery else "strict",
        "ok": not mismatches,
        "mismatches": mismatches,
        "batches": {
            "sent": len(sent),
            "acknowledged": len(acknowledged),
            "stored": len(actual_batches),
            "unacknowledged": len(sent - acknowledged),
            "stored_without_acknowledgment": len(actual_batches - acknowledged),
            **batch_delta,
        },
        "objects": {
            "attempted": attempted_objects, "acknowledged": acknowledged_objects,
            "stored": actual_objects, "minimum": minimum_objects, "maximum": maximum_objects,
        },
        "tree_revisions": {
            "attempted": sent_tree, "acknowledged": ack_tree, "stored": len(actual_revisions),
            **tree_delta,
        },
        "injections": {
            "duplicate_sent": len(duplicate_sent),
            "duplicate_acknowledged": len(duplicate_acked),
            "duplicate_unacknowledged": len(duplicate_sent - duplicate_acked),
            "application_duplicate_attempts": observed["duplicates"],
            "fault_sent": len(fault_sent),
            "fault_acknowledged": len(fault_acked),
            "fault_rejected": len(fault_rejected),
            "fault_http_2xx": fault_http_2xx,
            "fault_http_4xx": fault_http_4xx,
            "fault_without_definitive_response": len(fault_sent - fault_acked - fault_rejected),
            "fault_batch_ids_stored": sorted(saved_faults),
            "application_invalid_attempts": observed["invalid"],
            "generator_http": injection_stats,
        },
        "performance": {
            "elapsed_seconds": elapsed,
            "acknowledged_objects_per_second": round(acknowledged_objects / elapsed, 2) if elapsed else None,
            "average_latency_ms": stats["average_latency_ms"],
            "max_latency_ms": stats["max_latency_ms"],
            "retries": stats["retries"],
            "timeouts": stats["timeouts"],
            "http_429": stats["http_429"],
            "http_5xx": stats["http_5xx"],
            "network_errors": stats.get("network_errors", 0),
            "interrupted_requests": stats.get("interrupted_requests", 0),
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path, help="Downloaded generator receipt JSON")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--observed", type=Path, help="Read a saved application ledger instead of issuing HTTP")
    parser.add_argument("--recovery", action="store_true", help="Allow durably stored messages whose ACK was lost")
    args = parser.parse_args()
    try:
        receipt = json.loads(args.receipt.read_text(encoding="utf-8-sig"))
        if args.observed:
            observed = json.loads(args.observed.read_text(encoding="utf-8-sig"))
        else:
            query = urlencode({"run": receipt["config"]["test_id"]})
            url = f"{args.base_url.rstrip('/')}/api/verify?{query}"
            with urlopen(url, timeout=30) as response:
                observed = json.load(response)
        result = verify_receipt(receipt, observed, recovery=args.recovery)
    except (OSError, KeyError, OverflowError, TypeError, ValueError) as exc:
        print(f"Verification failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
