from contextlib import closing
from http.client import HTTPConnection, parse_headers
import json
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
import threading
import unittest

from observatory.http import make_server
from observatory.protocol import decode_envelope
from observatory.storage import ObservatoryStore


class WebRouteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        directory = Path(cls.enterClassContext(TemporaryDirectory()))
        store = ObservatoryStore(directory, 64 * 1024**2)
        cls.addClassCleanup(store.close)
        server = make_server(store, host="127.0.0.1", port=0)
        cls.port = server.server_address[1]
        cls.store = store
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()

        def stop_server():
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        cls.addClassCleanup(stop_server)

    def request(self, path):
        with closing(HTTPConnection("127.0.0.1", self.port, timeout=5)) as connection:
            connection.request("GET", path)
            with connection.getresponse() as response:
                return response.status, response.headers, response.read()

    def raw_head(self, path):
        with socket.create_connection(("127.0.0.1", self.port), timeout=5) as connection:
            message = f"HEAD {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
            connection.sendall(message.encode("ascii"))
            with connection.makefile("rb") as stream:
                status = stream.readline().split()[1]
                headers = parse_headers(stream)
                return int(status), headers, stream.read()

    def test_page_links_to_utf8_stylesheet_and_javascript(self):
        status, headers, body = self.request("/")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get_content_type(), "text/html")
        self.assertEqual(headers.get_content_charset(), "utf-8")
        page = body.decode("utf-8")
        self.assertIn("<title>宇宙万物观测站</title>", page)
        self.assertIn('href="/styles.css"', page)
        self.assertIn('src="/app.js"', page)

        assets = (("/styles.css", {"text/css"}), ("/app.js", {"text/javascript", "application/javascript"}))
        for path, media_types in assets:
            with self.subTest(path=path):
                status, headers, body = self.request(path)
                self.assertEqual(status, 200)
                self.assertIn(headers.get_content_type(), media_types)
                self.assertEqual(headers.get_content_charset(), "utf-8")
                self.assertTrue(body.decode("utf-8").strip())

    def test_head_has_get_metadata_and_sends_no_payload(self):
        for path in ("/", "/styles.css", "/app.js"):
            with self.subTest(path=path):
                status, get_headers, body = self.request(path)
                head_status, head_headers, head_body = self.raw_head(path)
                self.assertEqual(status, 200)
                self.assertEqual(head_status, 200)
                self.assertEqual(int(get_headers["Content-Length"]), len(body))
                self.assertEqual(head_headers["Content-Length"], get_headers["Content-Length"])
                self.assertEqual(head_headers["Content-Type"], get_headers["Content-Type"])
                self.assertEqual(head_body, b"")

    def test_non_asset_paths_cannot_expose_files_or_directories(self):
        paths = (
            "/index.html", "/web/", "/web/index.html", "/README.md", "/../README.md",
            "/%2e%2e/README.md", "/styles.css/", "/app.js/../README.md",
        )
        for path in paths:
            with self.subTest(path=path):
                status, _, _ = self.request(path)
                self.assertIn(status, (400, 404))

    def test_summary_endpoint_remains_a_json_api(self):
        status, headers, body = self.request("/api/summary")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get_content_type(), "application/json")
        self.assertIsInstance(json.loads(body)["objects"], int)


    def test_inspector_can_request_opaque_identifiers_as_query_parameters(self):
        tree = {
            "kind": "types", "test_id": "opaque-ids", "revision": 1,
            "changes": [{"op": "create", "node": {"type_id": 1, "parent_id": 0, "name": "Root"}}],
        }
        batch = {
            "kind": "objects", "test_id": "opaque-ids", "batch_id": 0, "tree_revision": 1,
            "objects": [
                {"id": identifier, "sequence": sequence, "type_id": 1, "name": "Body",
                 "timestamp_ms": sequence, "attributes": {"observed": True}}
                for sequence, identifier in enumerate((".", "..", "a/b + %"))
            ],
        }
        for message in (tree, batch):
            raw = json.dumps(message).encode()
            self.store.ingest(decode_envelope(raw), raw)
        for identifier, encoded in ((".", "."), ("..", ".."), ("a/b + %", "a%2Fb+%2B+%25")):
            with self.subTest(identifier=identifier):
                status, _, body = self.request(f"/api/object?run=opaque-ids&id={encoded}")
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(body)["id"], identifier)


if __name__ == "__main__":
    unittest.main()
