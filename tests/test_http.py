from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.client import HTTPConnection
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest.mock import patch
from urllib.parse import quote, urlencode

from observatory.http import make_server
from observatory.storage import ObservatoryStore, StoreError


RUN = "http-check"
STORAGE_LIMIT = 64 * 1024**2
TREE = {
    "kind": "types",
    "test_id": RUN,
    "revision": 1,
    "changes": [{"op": "create", "node": {"type_id": 1, "name": "恒星", "parent_id": 0}}],
}


def observation(object_id, sequence, name):
    return {
        "id": object_id,
        "sequence": sequence,
        "type_id": 1,
        "name": name,
        "timestamp_ms": 1_792_627_200_000 + sequence,
        "position": None,
        "attributes": {"spectrum": ["紫外", 42]},
    }


def batch(batch_id, *rows, revision=1):
    return {
        "kind": "objects",
        "test_id": RUN,
        "batch_id": batch_id,
        "tree_revision": revision,
        "objects": rows,
    }


def encode(payload):
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")


class HttpTests(unittest.TestCase):
    def setUp(self):
        data = Path(self.enterContext(TemporaryDirectory()))
        self.store = ObservatoryStore(data, STORAGE_LIMIT)
        self.addCleanup(self.store.close)

    def start_server(self, **settings):
        server = make_server(self.store, host="127.0.0.1", port=0, **settings)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()

        def stop_server():
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        self.addCleanup(stop_server)
        self.port = server.server_address[1]

    def request(self, method, path, *, body=None, headers=None):
        with closing(HTTPConnection("127.0.0.1", self.port, timeout=5)) as connection:
            connection.request(method, path, body=body, headers=headers or {})
            with connection.getresponse() as response:
                return response.status, response.getheader("Content-Type"), response.read()

    def json_request(self, method, path, *, body=None, headers=None):
        status, content_type, raw = self.request(method, path, body=body, headers=headers)
        self.assertIsNotNone(content_type)
        self.assertEqual(content_type.split(";", 1)[0], "application/json")
        return status, json.loads(raw)

    def post(self, payload):
        return self.json_request(
            "POST", "/ingest", body=encode(payload), headers={"Content-Type": "application/json"}
        )

    def assert_accepted(self, payload, duplicate=False):
        status, body = self.post(payload)
        self.assertEqual(status, 200, body)
        self.assertTrue(body["accepted"])
        self.assertIs(body["duplicate"], duplicate)

    def test_health_durable_ack_exact_duplicate_and_conflict(self):
        self.start_server()
        status, health = self.json_request("GET", "/healthz")
        self.assertEqual(status, 200, health)
        self.assertEqual(health["status"], "ok")
        self.assertEqual(health["storage_limit_bytes"], STORAGE_LIMIT)
        self.assertGreaterEqual(health["storage_bytes"], 0)

        self.assert_accepted(TREE)
        payload = batch(0, observation("star", 1, "Star"))
        self.assert_accepted(payload)
        self.assertEqual(self.store.verification(RUN)["batch_ids"], [0])
        self.assert_accepted(payload, duplicate=True)

        status, conflict = self.post(batch(0, observation("other", 2, "Other")))
        self.assertEqual((status, conflict["error"]), (409, "message_key_conflict"))
        status, verification = self.json_request("GET", f"/api/verify?run={RUN}")
        self.assertEqual(status, 200, verification)
        self.assertEqual(verification["objects"], 1)
        self.assertEqual(verification["batch_ids"], [0])
        self.assertEqual(verification["tree_revisions"], [1])
        self.assertEqual(verification["duplicates"], 1)

    def test_post_rejects_bad_body_unsupported_type_and_oversized_length(self):
        self.start_server(max_body_bytes=1024)
        self.assert_accepted(TREE)
        broken = observation("missing-attributes", 1, "Malformed")
        del broken["attributes"]
        status, invalid = self.post(batch(0, broken))
        self.assertEqual(status, 422, invalid)
        self.assertIsInstance(invalid["error"], str)
        status, malformed = self.json_request(
            "POST", "/ingest", body=b"{", headers={"Content-Type": "application/json"}
        )
        self.assertEqual(status, 422, malformed)

        status, unsupported = self.json_request(
            "POST", "/ingest", body=encode(TREE), headers={"Content-Type": "text/plain"}
        )
        self.assertEqual(status, 415, unsupported)

        status, oversized = self.json_request(
            "POST", "/ingest", headers={"Content-Type": "application/json", "Content-Length": "1025"}
        )
        self.assertEqual(status, 413, oversized)
        self.assertEqual(self.store.verification(RUN)["batch_ids"], [])

    def test_future_tree_and_uncommitted_store_error_are_not_acknowledged(self):
        self.start_server()
        self.assert_accepted(TREE)
        payload = batch(0, observation("star", 1, "Star"))
        deferred = {**payload, "tree_revision": 2}

        status, unavailable = self.post(deferred)
        self.assertEqual((status, unavailable["error"]), (503, "tree_not_available"))
        with patch.object(self.store, "ingest", side_effect=StoreError(503, "storage_busy")):
            status, busy = self.post(payload)
        self.assertEqual((status, busy["error"]), (503, "storage_busy"))
        self.assertEqual(self.store.verification(RUN)["batch_ids"], [])
        self.assert_accepted(payload)

    def test_query_summary_page_cursor_filter_and_encoded_detail(self):
        self.start_server()
        self.assert_accepted(TREE)
        special = observation("星/9 #%?", 2, "Binary Star")
        other = observation("another-star", 1, "Another Star")
        self.assert_accepted(batch(0, other, special))

        status, summary = self.json_request("GET", f"/api/summary?run={RUN}")
        self.assertEqual(status, 200, summary)
        self.assertEqual(summary["run"], RUN)
        self.assertEqual(summary["objects"], 2)

        query = {"run": RUN, "type": 1, "q": "sTaR", "limit": 1}
        status, first = self.json_request("GET", "/api/objects?" + urlencode(query))
        self.assertEqual(status, 200, first)
        self.assertEqual([item["id"] for item in first["items"]], [special["id"]])
        query["cursor"] = first["next_cursor"]
        status, second = self.json_request("GET", "/api/objects?" + urlencode(query))
        self.assertEqual(status, 200, second)
        self.assertEqual([item["id"] for item in second["items"]], [other["id"]])
        self.assertIsNone(second["next_cursor"])

        path = "/api/objects/" + quote(special["id"], safe="")
        status, detail = self.json_request("GET", f"{path}?run={RUN}")
        self.assertEqual(status, 200, detail)
        self.assertEqual(detail["data"], special)
        status, missing = self.json_request("GET", f"/api/objects/do-not-exist?run={RUN}")
        self.assertEqual((status, missing["error"]), (404, "object_not_found"))

        for query in ("limit=101", "limit=bad", "cursor=bad"):
            with self.subTest(query=query):
                status, body = self.json_request("GET", f"/api/objects?run={RUN}&{query}")
                self.assertEqual(status, 400, body)
                self.assertIsInstance(body["error"], str)

    def test_worker_limit_refuses_new_socket_while_one_request_is_active(self):
        self.start_server(max_workers=1)
        entered = threading.Event()
        release = threading.Event()
        original_ingest = self.store.ingest

        def hold_ingest(*args):
            entered.set()
            if not release.wait(timeout=5):
                raise RuntimeError("test never released the first request")
            return original_ingest(*args)

        with patch.object(self.store, "ingest", side_effect=hold_ingest):
            with ThreadPoolExecutor(max_workers=1) as pool:
                first = pool.submit(self.post, TREE)
                try:
                    self.assertTrue(entered.wait(timeout=5))
                    status, _, _ = self.request("GET", "/healthz")
                    self.assertEqual(status, 503)
                finally:
                    release.set()
                self.assertEqual(first.result(timeout=5)[0], 200)
        self.assertEqual(self.store.verification(RUN)["tree_revisions"], [1])

    def test_body_budget_refuses_valid_input_and_still_accepts_smaller_input(self):
        byte_budget = len(encode(TREE))
        self.start_server(inflight_bytes=byte_budget)
        self.assert_accepted(TREE)
        payload = batch(0, observation("star", 1, "Star"))
        self.assertGreater(len(encode(payload)), byte_budget)

        status, busy = self.post(payload)
        self.assertEqual((status, busy["error"]), (503, "ingest_capacity_busy"))
        self.assert_accepted(TREE, duplicate=True)
        self.assertEqual(self.store.verification(RUN)["batch_ids"], [])

    def test_get_with_request_body_is_rejected_and_connection_is_closed(self):
        self.start_server()
        with closing(HTTPConnection("127.0.0.1", self.port, timeout=5)) as connection:
            connection.request("GET", "/healthz", body=b"x")
            with connection.getresponse() as response:
                self.assertEqual(response.status, 400)
                self.assertEqual(response.getheader("Connection"), "close")
                self.assertTrue(response.will_close)
                self.assertIsInstance(json.loads(response.read())["error"], str)


if __name__ == "__main__":
    unittest.main()
