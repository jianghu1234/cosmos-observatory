import base64
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import textwrap
import threading
import unittest
from unittest.mock import patch

from observatory.protocol import decode_envelope
from observatory.storage import ObservatoryStore, StoreError


RUN = "storage-check"
LIMIT = 64 * 1024**2


def change(type_id, name, parent_id=0, op="create"):
    return {"op": op, "node": {"type_id": type_id, "name": name, "parent_id": parent_id}}


def tree(revision, *changes, run=RUN):
    return {"kind": "types", "test_id": run, "revision": revision, "changes": changes}


def record(object_id, sequence, *, type_id=1, name=None):
    return {
        "id": object_id,
        "sequence": sequence,
        "type_id": type_id,
        "name": name or object_id,
        "timestamp_ms": 1_792_627_200_000 + sequence,
        "position": {"frame_id": "sol", "frame_kind": "stellar", "unit": "au", "x": 1, "y": 2, "z": 3},
        "attributes": {"measurements": [{"label": "光谱", "value": 42}]},
    }


def batch(batch_id, *records, revision=1, run=RUN):
    return {
        "kind": "objects", "test_id": run, "batch_id": batch_id,
        "tree_revision": revision, "objects": records,
    }


def encode(payload):
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    return decode_envelope(raw), raw


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.store = ObservatoryStore(self.directory, LIMIT)
        self.addCleanup(lambda: self.store.close())

    def ingest(self, payload):
        return self.store.ingest(*encode(payload))

    def assert_rejected(self, payload, status, code):
        with self.assertRaises(StoreError) as result:
            self.ingest(payload)
        self.assertEqual((result.exception.status, result.exception.code), (status, code))

    def test_concurrent_replay_commits_once_and_conflicting_body_is_rejected(self):
        self.assertFalse(self.ingest(tree(1, change(1, "恒星"))))
        self.assertTrue(self.ingest(tree(1, change(1, "恒星"))))
        workers = 8
        ready = threading.Barrier(workers, timeout=5)
        message = encode(batch(0, record("star", 1)))

        def submit():
            ready.wait()
            return self.store.ingest(*message)

        with ThreadPoolExecutor(max_workers=workers) as pool:
            pending = [pool.submit(submit) for _ in range(workers)]
            results = [future.result(timeout=10) for future in pending]

        self.assertEqual(results.count(False), 1)
        self.assertEqual(results.count(True), workers - 1)
        self.assert_rejected(batch(0, record("different-body", 2)), 409, "message_key_conflict")
        receipt = self.store.verification(RUN)
        self.assertEqual(receipt["batch_ids"], [0])
        self.assertEqual(receipt["tree_revisions"], [1])
        self.assertEqual(receipt["objects"], 1)
        self.assertEqual(receipt["duplicates"], workers)

    def test_identity_conflict_rolls_back_already_inserted_rows(self):
        self.ingest(tree(1, change(1, "恒星")))
        self.ingest(batch(0, record("existing", 1)))
        before = self.store.verification(RUN)

        self.assert_rejected(
            batch(1, record("inserted-first", 2), record("existing", 3)),
            409, "object_identity_conflict",
        )
        self.assertEqual(self.store.verification(RUN), before)
        with self.assertRaises(StoreError) as missing:
            self.store.detail(RUN, "inserted-first")
        self.assertEqual(missing.exception.code, "object_not_found")

        self.assertFalse(self.ingest(batch(1, record("inserted-first", 2))))
        summary = self.store.summary(RUN)
        self.assertEqual(summary["objects"], 2)
        self.assertEqual(summary["types"][0]["count"], 2)
        self.assertEqual(sum(interval["count"] for interval in summary["trend"]), 2)

    def test_revision_gaps_and_partial_type_changes_roll_back(self):
        self.ingest(tree(1, change(1, "恒星"), change(2, "行星", parent_id=1)))
        self.assert_rejected(tree(3, change(3, "卫星")), 503, "tree_revision_gap")
        self.assert_rejected(
            batch(0, record("future", 0), revision=2), 503, "tree_not_available"
        )
        self.assert_rejected(
            tree(2, change(4, "待发现"), change(1, "恒星", parent_id=2, op="move")),
            422, "invalid_type_tree",
        )
        self.assertEqual(self.store.verification(RUN)["tree_revisions"], [1])
        self.assertEqual({node["id"] for node in self.store.summary(RUN)["types"]}, {1, 2})
        self.assertFalse(self.ingest(tree(2, change(4, "已发现"))))

    def test_batch_can_reference_old_revision_with_eligible_types_only(self):
        self.ingest(tree(1, change(1, "恒星")))
        self.ingest(tree(2, change(2, "行星")))
        self.assertFalse(self.ingest(batch(0, record("known-earlier", 1), revision=1)))
        self.assert_rejected(
            batch(1, record("valid-first", 2), record("new-type", 3, type_id=2), revision=1),
            422, "object_type_not_in_revision",
        )
        self.assertEqual(self.store.verification(RUN)["batch_ids"], [0])
        self.assertEqual(self.store.summary(RUN)["objects"], 1)
        self.assertFalse(self.ingest(batch(1, record("new-type", 3, type_id=2), revision=2)))
        self.assertEqual(self.store.summary(RUN)["objects"], 2)

    def test_pagination_filter_and_raw_detail_survive_restart(self):
        self.ingest(tree(1, change(1, "恒星"), change(2, "行星")))
        mars = record("mars/1", 2, type_id=2, name="Mars 100%")
        mars["extension"] = {"uncatalogued": ["光谱", True, None]}
        payload = batch(12, record("sun", 1, name="Sun"), mars, record("moon", 3, name="Moon"))
        self.ingest(payload)
        self.store.close()
        self.store = ObservatoryStore(self.directory, LIMIT)

        first = self.store.objects(RUN, None, "", 2, "")
        second = self.store.objects(RUN, None, "", 2, first["next_cursor"])
        self.assertEqual([row["id"] for row in first["items"]], ["moon", "mars/1"])
        self.assertEqual([row["id"] for row in second["items"]], ["sun"])
        self.assertIsNone(second["next_cursor"])
        filtered = self.store.objects(RUN, 2, "mARS 100%", 2, "")
        self.assertEqual([row["id"] for row in filtered["items"]], ["mars/1"])
        with self.assertRaises(StoreError) as invalid_cursor:
            self.store.objects(RUN, None, "", 2, "not a cursor")
        self.assertEqual(invalid_cursor.exception.code, "invalid_cursor")

        detail = self.store.detail(RUN, "mars/1")
        self.assertEqual(detail["data"], mars)
        self.assertEqual(detail["batch_id"], 12)
        self.assertEqual(detail["tree_revision"], 1)
        self.assertTrue(self.ingest(payload))
        self.assertEqual(self.store.summary(RUN)["objects"], 3)

    def test_runs_with_shared_keys_and_rejection_totals_are_isolated(self):
        other = "storage-check-other"
        for run in (RUN, other):
            self.ingest(tree(1, change(1, run), run=run))
            self.ingest(batch(0, record("shared-id", 1, name=run), run=run))
        self.store.record_rejection(RUN, "invalid_payload")
        self.store.record_rejection(RUN, "invalid_payload")
        self.store.record_rejection("unknown-run", "invalid_payload")
        self.assertEqual(self.store.detail(RUN, "shared-id")["name"], RUN)
        self.assertEqual(self.store.detail(other, "shared-id")["name"], other)
        self.assertEqual(self.store.verification(RUN)["rejection_reasons"], {"invalid_payload": 2})
        self.assertEqual(self.store.verification(other)["invalid"], 0)
        with self.assertRaises(StoreError) as unknown:
            self.store.verification("unknown-run")
        self.assertEqual(unknown.exception.code, "run_not_found")

    def test_full_protocol_timestamp_range_can_be_read(self):
        self.ingest(tree(1, change(1, "恒星")))
        earliest = record("earliest", 1)
        latest = record("latest", 2)
        earliest["timestamp_ms"] = -62_135_596_800_000
        latest["timestamp_ms"] = 253_402_300_799_999
        self.ingest(batch(0, earliest, latest))

        page = self.store.objects(RUN, None, "", 2, "")
        dates = [row["updated_at"] for row in page["items"]]
        self.assertEqual(dates, ["9999-12-31T23:59:59.999Z", "0001-01-01T00:00:00.000Z"])

    def test_pagination_rejects_bad_or_unbounded_input(self):
        for limit in (-1, 0, 10**6, True, 2.0, "2"):
            with self.subTest(limit=limit):
                with self.assertRaises(StoreError) as result:
                    self.store.objects(None, None, "", limit, "")
                self.assertEqual((result.exception.status, result.exception.code), (400, "invalid_limit"))

        invalid_keys = ([0, 0], [0, True, 0], [0, -1, 0], [2**63, 0, 0])
        invalid_tokens = [
            base64.urlsafe_b64encode(json.dumps(key).encode()).decode() for key in invalid_keys
        ]
        invalid_tokens.extend(("bad cursor", "A" * 1024))
        for token in invalid_tokens:
            with self.subTest(token=token[:40]):
                with self.assertRaises(StoreError) as result:
                    self.store.objects(None, None, "", 2, token)
                self.assertEqual((result.exception.status, result.exception.code), (400, "invalid_cursor"))

        with self.assertRaises(StoreError) as result:
            self.store.objects(None, None, "x" * 10_000, 1, "")
        self.assertEqual((result.exception.status, result.exception.code), (400, "query_too_long"))

    def test_committed_wal_is_recovered_after_abrupt_process_exit(self):
        directory = self.directory / "crash-recovery"
        raw_tree = encode(tree(1, change(1, "恒星")))[1]
        payload = batch(12, record("before-process-exit", 2))
        raw_batch = encode(payload)[1]
        child = textwrap.dedent("""
            import os
            from pathlib import Path
            import sys

            from observatory.protocol import decode_envelope
            from observatory.storage import ObservatoryStore

            store = ObservatoryStore(Path(sys.argv[1]), int(sys.argv[2]))
            for body in sys.argv[3:]:
                raw = body.encode("utf-8")
                store.ingest(decode_envelope(raw), raw)
            os._exit(0)
        """)
        process = subprocess.run(
            [sys.executable, "-B", "-c", child, str(directory), str(LIMIT),
             raw_tree.decode(), raw_batch.decode()],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
            timeout=20,
        )
        self.assertEqual(process.returncode, 0, process.stderr.decode(errors="replace"))
        self.assertGreater((directory / "observatory.sqlite3-wal").stat().st_size, 32)

        recovered = ObservatoryStore(directory, LIMIT)
        self.addCleanup(recovered.close)
        self.assertEqual(recovered.verification(RUN)["batch_ids"], [12])
        self.assertEqual(recovered.detail(RUN, "before-process-exit")["data"], payload["objects"][0])
        self.assertTrue(recovered.ingest(*encode(payload)))
        self.assertFalse(recovered.ingest(*encode(batch(13, record("after-recovery", 3)))))
        self.assertEqual(recovered.summary(RUN)["objects"], 2)

    def test_disk_high_water_preserves_exact_replay(self):
        self.ingest(tree(1, change(1, "恒星")))
        payload = batch(0, record("already-committed", 1))
        self.ingest(payload)
        before = self.store.verification(RUN)

        with patch.object(self.store, "disk_bytes", return_value=LIMIT):
            self.assertTrue(self.ingest(payload))
            self.assert_rejected(batch(1, record("too-late", 2)), 503, "storage_high_water")
        self.assertEqual(self.store.verification(RUN), before)


if __name__ == "__main__":
    unittest.main()
