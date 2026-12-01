"""Bounded HTTP access for Flightgen ingestion and observatory queries."""

from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
from pathlib import Path
import threading
import time
from urllib.parse import parse_qs, unquote, urlsplit

from .protocol import ProtocolError, decode_envelope
from .storage import MAX_OBJECT_PAGE, MAX_SQLITE_INT, ObservatoryStore, StoreError

LOGGER = logging.getLogger(__name__)
MIB = 1024**2
MAX_WORKERS = 24
MAX_BODY_BYTES = 8 * MIB
INFLIGHT_BYTES = 64 * MIB
SOCKET_TIMEOUT = 1.5
BODY_TIMEOUT = 1.5
BODY_CHUNK_BYTES = 64 * 1024
DEFAULT_PAGE_SIZE = 25
WEB_DIRECTORY = Path(__file__).resolve().parents[1] / "web"
WEB_ROUTES = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/styles.css": ("styles.css", "text/css; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
}
OVERLOAD_BODY = b'{"error":"server_busy"}'
OVERLOAD_RESPONSE = (
    b"HTTP/1.1 503 Service Unavailable\r\n"
    b"Connection: close\r\nRetry-After: 1\r\nContent-Type: application/json\r\n"
    + f"Content-Length: {len(OVERLOAD_BODY)}\r\n\r\n".encode("ascii")
    + OVERLOAD_BODY
)


class HttpProblem(Exception):
    def __init__(self, status: int, code: str, message: str | None = None) -> None:
        super().__init__(code)
        self.status = status
        self.code = code
        self.message = message


class ObservatoryHTTPServer(ThreadingHTTPServer):
    request_queue_size = 64
    # Drain active workers on graceful shutdown before closing the SQLite writer.
    daemon_threads = False

    def __init__(
        self, address: tuple[str, int], store: ObservatoryStore, *,
        max_workers: int, max_body_bytes: int, inflight_bytes: int,
    ) -> None:
        for value in (max_workers, max_body_bytes, inflight_bytes):
            if type(value) is not int or value < 1:
                raise ValueError("HTTP resource limits must be positive integers")
        self.store = store
        self.worker_slots = threading.BoundedSemaphore(max_workers)
        self.max_body_bytes = max_body_bytes
        self.remaining_body_bytes = inflight_bytes
        self.body_lock = threading.Lock()
        super().__init__(address, ObservatoryHandler)

    def get_request(self):
        request, address = super().get_request()
        request.settimeout(SOCKET_TIMEOUT)
        return request, address

    def process_request(self, request, client_address):
        if not self.worker_slots.acquire(blocking=False):
            try:
                request.settimeout(0.1)
                request.sendall(OVERLOAD_RESPONSE)
            except OSError:
                pass
            finally:
                self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.worker_slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.worker_slots.release()

    @contextmanager
    def reserve_body(self, length: int):
        with self.body_lock:
            if length > self.remaining_body_bytes:
                raise HttpProblem(503, "ingest_capacity_busy")
            self.remaining_body_bytes -= length
        try:
            yield
        finally:
            with self.body_lock:
                self.remaining_body_bytes += length


def make_server(
    store: ObservatoryStore, host: str = "127.0.0.1", port: int = 0, *,
    max_workers: int = MAX_WORKERS, max_body_bytes: int = MAX_BODY_BYTES,
    inflight_bytes: int = INFLIGHT_BYTES,
) -> ObservatoryHTTPServer:
    return ObservatoryHTTPServer(
        (host, port), store, max_workers=max_workers, max_body_bytes=max_body_bytes,
        inflight_bytes=inflight_bytes,
    )


def _unsigned(value: str, field: str, upper: int) -> int:
    if not value or len(value) > 19 or not value.isascii() or not value.isdecimal():
        raise HttpProblem(400, f"invalid_{field}")
    number = int(value)
    if not 1 <= number <= upper:
        raise HttpProblem(400, f"invalid_{field}")
    return number


def _query(raw: str, allowed: set[str]) -> dict[str, str]:
    try:
        values = parse_qs(raw, keep_blank_values=True, max_num_fields=12, errors="strict")
    except ValueError as error:
        raise HttpProblem(400, "invalid_query") from error
    if any(key not in allowed or len(options) != 1 for key, options in values.items()):
        raise HttpProblem(400, "invalid_query")
    return {key: options[0] for key, options in values.items()}


class ObservatoryHandler(BaseHTTPRequestHandler):
    server: ObservatoryHTTPServer
    protocol_version = "HTTP/1.1"
    server_version = "Observatory"
    sys_version = ""

    def log_message(self, format: str, *args) -> None:
        # Request bodies and user-supplied query strings stay out of container logs.
        pass

    def _reply(self, status: int, payload: dict, *, close: bool = False) -> None:
        encoded = json.dumps(
            payload, ensure_ascii=True, allow_nan=False, separators=(",", ":")
        ).encode()
        self._send(status, "application/json; charset=utf-8", encoded, close=close)

    def _send(self, status: int, content_type: str, body: bytes, *, close: bool = False) -> None:
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if status == 503:
                self.send_header("Retry-After", "1")
            if close:
                self.close_connection = True
                self.send_header("Connection", "close")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        except OSError:
            # A disconnected generator may resend. SQLite remains authoritative.
            self.close_connection = True

    def _dispatch(self, action, *, close_errors: bool = False) -> None:
        try:
            payload = action()
        except (HttpProblem, StoreError) as error:
            payload = {"error": error.code}
            if isinstance(error, HttpProblem) and error.message:
                payload["message"] = error.message
            self._reply(error.status, payload, close=close_errors)
            return
        except Exception:
            LOGGER.exception("Observatory request failed")
            self._reply(500, {"error": "internal_error"}, close=True)
            return
        if isinstance(payload, tuple):
            content_type, body = payload
            self._send(200, content_type, body)
        else:
            self._reply(200, payload)

    def _target(self):
        try:
            parts = urlsplit(self.path)
        except ValueError as error:
            raise HttpProblem(400, "invalid_target") from error
        if not parts.path.startswith("/") or parts.netloc or parts.scheme or parts.fragment:
            raise HttpProblem(400, "invalid_target")
        return parts

    def _incoming_length(self) -> int:
        if self.headers.get_all("Transfer-Encoding"):
            raise HttpProblem(400, "unsupported_transfer_encoding")
        encodings = self.headers.get_all("Content-Encoding", ["identity"])
        if len(encodings) != 1 or encodings[0].strip().lower() != "identity":
            raise HttpProblem(415, "unsupported_content_encoding")
        content_types = self.headers.get_all("Content-Type", [])
        if len(content_types) != 1 or self.headers.get_content_type() != "application/json":
            raise HttpProblem(415, "unsupported_content_type")
        lengths = self.headers.get_all("Content-Length")
        if not lengths:
            raise HttpProblem(411, "content_length_required")
        if len(lengths) != 1:
            raise HttpProblem(400, "invalid_content_length")
        value = lengths[0].strip()
        if not value or len(value) > 19 or not value.isascii() or not value.isdecimal():
            raise HttpProblem(400, "invalid_content_length")
        length = int(value)
        if length > self.server.max_body_bytes:
            raise HttpProblem(413, "request_body_too_large")
        return length

    def handle_expect_100(self) -> bool:
        try:
            target = self._target()
            if self.command != "POST" or target.path != "/ingest" or target.query:
                raise HttpProblem(417, "expectation_failed")
            self._incoming_length()
        except HttpProblem as error:
            self._reply(error.status, {"error": error.code}, close=True)
            return False
        return super().handle_expect_100()

    def _read_body(self, length: int) -> bytes:
        body = bytearray()
        deadline = time.monotonic() + BODY_TIMEOUT
        try:
            while len(body) < length:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError
                self.connection.settimeout(remaining)
                chunk = self.rfile.read1(min(length - len(body), BODY_CHUNK_BYTES))
                if not chunk:
                    raise HttpProblem(400, "request_body_truncated")
                body.extend(chunk)
        except TimeoutError as error:
            raise HttpProblem(408, "request_body_timeout") from error
        except OSError as error:
            raise HttpProblem(400, "request_body_unreadable") from error
        finally:
            self.connection.settimeout(SOCKET_TIMEOUT)
        return bytes(body)

    def do_POST(self) -> None:
        self._dispatch(self._ingest, close_errors=True)

    def _ingest(self) -> dict:
        target = self._target()
        if target.path != "/ingest":
            raise HttpProblem(404, "route_not_found")
        if target.query:
            raise HttpProblem(400, "invalid_query")
        length = self._incoming_length()
        store = self.server.store
        with self.server.reserve_body(length):
            raw = self._read_body(length)
            try:
                message = decode_envelope(raw)
            except ProtocolError as error:
                store.record_rejection(error.test_id, "invalid_envelope")
                raise HttpProblem(422, "invalid_envelope", str(error)) from error
            try:
                duplicate = store.ingest(message, raw)
            except StoreError as error:
                if 400 <= error.status < 500:
                    store.record_rejection(message.test_id, error.code)
                raise
        # Both original and duplicate paths return here only after a durable record exists.
        return {"accepted": True, "duplicate": duplicate}

    def do_GET(self) -> None:
        self._dispatch(self._get, close_errors=True)

    def do_HEAD(self) -> None:
        self.do_GET()

    def _get(self) -> dict | tuple[str, bytes]:
        lengths = self.headers.get_all("Content-Length", [])
        if self.headers.get_all("Transfer-Encoding") or (
            lengths and (len(lengths) != 1 or lengths[0].strip() != "0")
        ):
            raise HttpProblem(400, "unexpected_request_body")
        target = self._target()
        store = self.server.store
        path = target.path
        if path in WEB_ROUTES:
            filename, content_type = WEB_ROUTES[path]
            try:
                return content_type, (WEB_DIRECTORY / filename).read_bytes()
            except FileNotFoundError as error:
                raise HttpProblem(404, "asset_not_found") from error
        if path == "/healthz":
            _query(target.query, set())
            return {
                "status": "ok", "storage_bytes": store.disk_bytes(),
                "storage_limit_bytes": store.storage_bytes,
            }
        if path in ("/api/summary", "/api/verify"):
            run = _query(target.query, {"run"}).get("run")
            return store.summary(run) if path == "/api/summary" else store.verification(run)
        if path == "/api/objects":
            options = _query(target.query, {"run", "type", "q", "limit", "cursor"})
            limit = DEFAULT_PAGE_SIZE
            if "limit" in options:
                limit = _unsigned(options["limit"], "limit", MAX_OBJECT_PAGE)
            type_id = _unsigned(options["type"], "type", MAX_SQLITE_INT) if options.get("type") else None
            return store.objects(
                options.get("run"), type_id, options.get("q", ""), limit, options.get("cursor", ""),
            )
        if path == "/api/object":
            options = _query(target.query, {"run", "id"})
            if not options.get("id"):
                raise HttpProblem(400, "missing_object_id")
            return store.detail(options.get("run"), options["id"])
        if path.startswith("/api/objects/"):
            run = _query(target.query, {"run"}).get("run")
            try:
                object_id = unquote(path[len("/api/objects/"):], errors="strict")
            except ValueError as error:
                raise HttpProblem(400, "invalid_object_id") from error
            return store.detail(run, object_id)
        raise HttpProblem(404, "route_not_found")
