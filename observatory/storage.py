"""Single-writer SQLite persistence and bounded read queries."""

import base64
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import threading
import time
import zlib

from .protocol import Envelope


SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    test_id TEXT PRIMARY KEY,
    current_revision INTEGER NOT NULL DEFAULT 0,
    last_ingest_ms INTEGER,
    messages INTEGER NOT NULL DEFAULT 0,
    objects INTEGER NOT NULL DEFAULT 0,
    duplicates INTEGER NOT NULL DEFAULT 0,
    invalid INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS runs_by_intake
    ON runs (last_ingest_ms DESC, test_id DESC);
CREATE TABLE IF NOT EXISTS messages (
    test_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    message_key INTEGER NOT NULL,
    received_ms INTEGER NOT NULL,
    digest BLOB NOT NULL,
    body BLOB NOT NULL,
    PRIMARY KEY (test_id, kind, message_key)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS types (
    test_id TEXT NOT NULL,
    type_id INTEGER NOT NULL,
    parent_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    first_revision INTEGER NOT NULL,
    object_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (test_id, type_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS objects (
    test_id TEXT NOT NULL,
    object_id TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    type_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    timestamp_ms INTEGER NOT NULL,
    batch_id INTEGER NOT NULL,
    ordinal INTEGER NOT NULL,
    PRIMARY KEY (test_id, object_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS objects_by_sequence
    ON objects (test_id, sequence DESC, batch_id DESC, ordinal DESC);
CREATE INDEX IF NOT EXISTS objects_by_type
    ON objects (test_id, type_id, sequence DESC, batch_id DESC, ordinal DESC);
CREATE TABLE IF NOT EXISTS intake_minutes (
    test_id TEXT NOT NULL,
    minute INTEGER NOT NULL,
    object_count INTEGER NOT NULL,
    PRIMARY KEY (test_id, minute)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS rejected (
    test_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (test_id, reason)
) WITHOUT ROWID;
"""

OBJECT_COLUMNS = """
    object.object_id, object.sequence, object.type_id, type.name AS type_name,
    object.name, object.timestamp_ms, object.batch_id, object.ordinal
"""
OBJECT_POSITION = "(object.sequence, object.batch_id, object.ordinal)"
OBJECT_ORDER = "object.sequence DESC, object.batch_id DESC, object.ordinal DESC"
MAX_SQLITE_INT = 2**63 - 1
MIB = 1024**2
MIN_STORAGE_BYTES = 4 * MIB
MAX_OBJECT_PAGE = 100
MAX_SEARCH_LENGTH = 160
SEARCH_SCAN_LIMIT = 4096
MAX_RUNS_IN_MENU = 100
TREND_MINUTES = 30
READ_TIME_BUDGET_SECONDS = 1.25
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
WRITE_ERRORS = {
    sqlite3.SQLITE_BUSY: "storage_busy",
    sqlite3.SQLITE_LOCKED: "storage_busy",
    sqlite3.SQLITE_FULL: "storage_high_water",
    sqlite3.SQLITE_IOERR: "storage_io_unavailable",
}


class StoreError(Exception):
    def __init__(self, status: int, code: str) -> None:
        super().__init__(code)
        self.status = status
        self.code = code


def milliseconds() -> int:
    return time.time_ns() // 1_000_000


def iso_time(ms: int | None) -> str | None:
    if ms is None:
        return None
    time = EPOCH + timedelta(milliseconds=ms)
    return time.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def encode_cursor(sequence: int, batch_id: int, ordinal: int) -> str:
    key = json.dumps([sequence, batch_id, ordinal], separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(key).decode("ascii")


def decode_cursor(token: str) -> tuple[int, int, int]:
    try:
        if not isinstance(token, str) or len(token) > 128:
            raise ValueError
        sequence, batch_id, ordinal = json.loads(
            base64.b64decode(token.encode("ascii"), altchars=b"-_", validate=True)
        )
        if any(
            type(value) is not int or not 0 <= value <= MAX_SQLITE_INT
            for value in (sequence, batch_id, ordinal)
        ):
            raise ValueError
        return sequence, batch_id, ordinal
    except (ValueError, TypeError, OverflowError, RecursionError) as error:
        raise StoreError(400, "invalid_cursor") from error


class ObservatoryStore:
    def __init__(self, directory: Path, storage_bytes: int) -> None:
        if type(storage_bytes) is not int or storage_bytes < MIN_STORAGE_BYTES:
            raise ValueError("storage_bytes must be an integer of at least 4 MiB")
        directory.mkdir(parents=True, exist_ok=True)
        self.path = (directory / "observatory.sqlite3").resolve()
        self.storage_bytes = storage_bytes
        self.lock = threading.Lock()
        self.writer = sqlite3.connect(
            self.path, isolation_level=None, timeout=0.7, check_same_thread=False
        )
        self.writer.row_factory = sqlite3.Row
        self.writer.execute("PRAGMA journal_mode = WAL")
        self.writer.execute("PRAGMA synchronous = FULL")
        page_size = self.writer.execute("PRAGMA page_size").fetchone()[0]
        checkpoint_pages = min(1024, max(32, storage_bytes // 16 // page_size))
        self.writer.execute(f"PRAGMA wal_autocheckpoint = {checkpoint_pages}")
        self.writer.execute(f"PRAGMA journal_size_limit = {min(8 * MIB, storage_bytes // 8)}")
        # Keep room for the WAL and for finishing the current transaction.
        self.writer.execute(f"PRAGMA max_page_count = {(storage_bytes * 9 // 10) // page_size}")
        self.writer.executescript(SCHEMA)

    def disk_bytes(self) -> int:
        total = 0
        for path in (self.path, Path(f"{self.path}-wal"), Path(f"{self.path}-shm")):
            try:
                total += path.stat().st_size
            except FileNotFoundError:
                continue
        return total

    @contextmanager
    def write_slot(self):
        if not self.lock.acquire(timeout=1.25):
            raise StoreError(503, "write_queue_busy")
        try:
            yield self.writer
        except sqlite3.OperationalError as error:
            code = WRITE_ERRORS.get(getattr(error, "sqlite_errorcode", 0) & 0xFF)
            if code is None:
                raise
            raise StoreError(503, code) from error
        finally:
            self.lock.release()

    @contextmanager
    def reader(self):
        db = sqlite3.connect(
            f"{self.path.as_uri()}?mode=ro", uri=True, isolation_level=None, timeout=0.7
        )
        db.row_factory = sqlite3.Row
        deadline = time.monotonic() + READ_TIME_BUDGET_SECONDS
        db.set_progress_handler(lambda: time.monotonic() >= deadline, 10_000)
        try:
            db.execute("BEGIN")
            yield db
        except sqlite3.OperationalError as error:
            code = getattr(error, "sqlite_errorcode", 0) & 0xFF
            if code == sqlite3.SQLITE_INTERRUPT:
                raise StoreError(503, "query_budget_exceeded") from error
            if code in WRITE_ERRORS:
                raise StoreError(503, WRITE_ERRORS[code]) from error
            raise
        finally:
            db.close()

    def close(self) -> None:
        with self.lock:
            self.writer.close()

    def record_rejection(self, run: str | None, reason: str) -> None:
        # The caller supplies a stable reason code, never the payload or exception text.
        if not run:
            return
        try:
            with self.write_slot() as db:
                if self.disk_bytes() + MIB >= self.storage_bytes:
                    return
                if db.execute("SELECT 1 FROM runs WHERE test_id = ?", (run,)).fetchone() is None:
                    return
                db.execute("BEGIN IMMEDIATE")
                try:
                    db.execute("UPDATE runs SET invalid = invalid + 1 WHERE test_id = ?", (run,))
                    db.execute(
                        """INSERT INTO rejected VALUES (?, ?, 1)
                           ON CONFLICT (test_id, reason) DO UPDATE SET attempts = attempts + 1""",
                        (run, reason),
                    )
                    db.execute("COMMIT")
                except BaseException:
                    if db.in_transaction:
                        db.execute("ROLLBACK")
                    raise
        except StoreError:
            # Failure to record the diagnostic must not alter the 4xx response.
            return

    def ingest(self, message: Envelope, raw: bytes) -> bool:
        """Return True for a replay of an already committed identical envelope."""
        run, kind, key = message.test_id, message.kind, message.key
        digest = hashlib.sha256(raw).digest()
        packed = zlib.compress(raw, level=1)
        now = milliseconds()
        with self.write_slot() as db:
            existing = db.execute(
                "SELECT digest FROM messages WHERE test_id = ? AND kind = ? AND message_key = ?",
                (run, kind, key),
            ).fetchone()
            if existing is not None:
                if existing["digest"] != digest:
                    raise StoreError(409, "message_key_conflict")
                if self.disk_bytes() + MIB < self.storage_bytes:
                    try:
                        db.execute(
                            "UPDATE runs SET duplicates = duplicates + 1 WHERE test_id = ?", (run,)
                        )
                    except sqlite3.OperationalError as error:
                        code = getattr(error, "sqlite_errorcode", 0) & 0xFF
                        if code not in WRITE_ERRORS:
                            raise
                return True

            # Account for the raw-size projection as well as WAL and index pages.
            reserve = max(MIB, len(raw) * 3 + len(message.objects) * 1024)
            if self.disk_bytes() + reserve >= self.storage_bytes:
                # Reclaim checkpoints before rejecting a write on the volume budget.
                db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                if self.disk_bytes() + reserve >= self.storage_bytes:
                    raise StoreError(503, "storage_high_water")
            db.execute("BEGIN IMMEDIATE")
            try:
                db.execute("INSERT INTO runs (test_id) VALUES (?) ON CONFLICT DO NOTHING", (run,))
                current = db.execute(
                    "SELECT current_revision FROM runs WHERE test_id = ?", (run,)
                ).fetchone()[0]
                if kind == "types":
                    if key > current + 1:
                        raise StoreError(503, "tree_revision_gap")
                    if key != current + 1:
                        raise StoreError(409, "tree_revision_conflict")
                    self._apply_types(db, message)
                    db.execute(
                        "UPDATE runs SET current_revision = ? WHERE test_id = ?", (key, run)
                    )
                else:
                    if message.tree_revision > current:
                        raise StoreError(503, "tree_not_available")
                    self._apply_objects(db, message, now // 60_000)

                db.execute(
                    "INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?)",
                    (run, kind, key, now, digest, packed),
                )
                db.execute(
                    """UPDATE runs SET messages = messages + 1, objects = objects + ?,
                       last_ingest_ms = max(coalesce(last_ingest_ms, 0), ?) WHERE test_id = ?""",
                    (len(message.objects), now, run),
                )
                db.execute("COMMIT")
            except sqlite3.IntegrityError as error:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise StoreError(409, "object_identity_conflict") from error
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise
        return False

    @staticmethod
    def _apply_types(db: sqlite3.Connection, message: Envelope) -> None:
        run = message.test_id
        graph = {
            row["type_id"]: (row["parent_id"], row["name"])
            for row in db.execute("SELECT type_id, parent_id, name FROM types WHERE test_id = ?", (run,))
        }
        modified = set()
        for node in message.changes:
            exists = node.type_id in graph
            if (node.op == "create" and exists) or (node.op != "create" and not exists):
                raise StoreError(422, "invalid_type_change")
            if exists:
                parent_id, name = graph[node.type_id]
                if node.op == "rename" and parent_id != node.parent_id:
                    raise StoreError(422, "invalid_type_change")
                if node.op == "move" and name != node.name:
                    raise StoreError(422, "invalid_type_change")
            graph[node.type_id] = (node.parent_id, node.name)
            modified.add(node.type_id)

        checked = {0}
        for node_id in modified:
            chain = set()
            while node_id not in checked:
                if node_id not in graph or node_id in chain:
                    raise StoreError(422, "invalid_type_tree")
                chain.add(node_id)
                node_id = graph[node_id][0]
            checked.update(chain)
        db.executemany(
            """INSERT INTO types (test_id, type_id, parent_id, name, first_revision)
               VALUES (?, ?, ?, ?, ?)
               ON CONFLICT (test_id, type_id) DO UPDATE SET
                 parent_id = excluded.parent_id, name = excluded.name""",
            ((run, node_id, *graph[node_id], message.key) for node_id in modified),
        )

    @staticmethod
    def _apply_objects(db: sqlite3.Connection, message: Envelope, minute: int) -> None:
        run = message.test_id
        counts = Counter(obj.type_id for obj in message.objects)
        for type_id in counts:
            exists = db.execute(
                "SELECT 1 FROM types WHERE test_id = ? AND type_id = ? AND first_revision <= ?",
                (run, type_id, message.tree_revision),
            ).fetchone()
            if exists is None:
                raise StoreError(422, "object_type_not_in_revision")
        db.executemany(
            "INSERT INTO objects VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                (run, obj.id, obj.sequence, obj.type_id, obj.name, obj.timestamp_ms,
                 message.key, obj.ordinal)
                for obj in message.objects
            ),
        )
        db.executemany(
            "UPDATE types SET object_count = object_count + ? WHERE test_id = ? AND type_id = ?",
            ((count, run, type_id) for type_id, count in counts.items()),
        )
        db.execute(
            """INSERT INTO intake_minutes VALUES (?, ?, ?)
               ON CONFLICT (test_id, minute) DO UPDATE
               SET object_count = object_count + excluded.object_count""",
            (run, minute, len(message.objects)),
        )

    @staticmethod
    def _select_run(db: sqlite3.Connection, run: str | None) -> sqlite3.Row | None:
        if run:
            row = db.execute("SELECT * FROM runs WHERE test_id = ?", (run,)).fetchone()
            if row is None:
                raise StoreError(404, "run_not_found")
            return row
        return db.execute(
            "SELECT * FROM runs ORDER BY last_ingest_ms DESC, test_id DESC LIMIT 1"
        ).fetchone()

    def summary(self, run: str | None) -> dict:
        with self.reader() as db:
            selected = self._select_run(db, run)
            runs = [
                {"id": item["test_id"], "objects": item["objects"],
                 "last_ingest_at": iso_time(item["last_ingest_ms"])}
                for item in db.execute(
                    """SELECT test_id, objects, last_ingest_ms FROM runs
                       ORDER BY last_ingest_ms DESC, test_id DESC LIMIT ?""",
                    (MAX_RUNS_IN_MENU,),
                )
            ]
            if selected is None:
                return {
                    "run": None, "runs": runs, "objects": 0, "messages": 0,
                    "invalid": 0, "duplicates": 0, "last_ingest_at": None,
                    "types": [], "trend": [],
                }
            run = selected["test_id"]
            last = selected["last_ingest_ms"] // 60_000
            first = last - TREND_MINUTES + 1
            minutes = dict(db.execute(
                "SELECT minute, object_count FROM intake_minutes WHERE test_id = ? AND minute >= ?",
                (run, first),
            ))
            return {
                "run": run,
                "runs": runs,
                "objects": selected["objects"],
                "messages": selected["messages"],
                "invalid": selected["invalid"],
                "duplicates": selected["duplicates"],
                "last_ingest_at": iso_time(selected["last_ingest_ms"]),
                "types": [
                    dict(row) for row in db.execute(
                        """SELECT type_id AS id, parent_id, name AS type, object_count AS count
                           FROM types WHERE test_id = ? ORDER BY object_count DESC, type_id""",
                        (run,),
                    )
                ],
                "trend": [
                    {"minute": iso_time(minute * 60_000), "count": minutes.get(minute, 0)}
                    for minute in range(first, last + 1)
                ],
            }

    @staticmethod
    def _object(row: sqlite3.Row) -> dict:
        return {
            "id": row["object_id"], "type": row["type_name"], "type_id": row["type_id"],
            "name": row["name"], "updated_at": iso_time(row["timestamp_ms"]),
        }

    def objects(self, run: str | None, type_id: int | None, query: str, limit: int, cursor: str) -> dict:
        if type(limit) is not int or not 1 <= limit <= MAX_OBJECT_PAGE:
            raise StoreError(400, "invalid_limit")
        if not isinstance(query, str):
            raise StoreError(400, "invalid_query")
        if len(query) > MAX_SEARCH_LENGTH:
            raise StoreError(400, "query_too_long")
        if type_id is not None and (type(type_id) is not int or not 1 <= type_id <= MAX_SQLITE_INT):
            raise StoreError(400, "invalid_type_filter")
        offset = None if cursor == "" else decode_cursor(cursor)
        with self.reader() as db:
            selected = self._select_run(db, run)
            if selected is None:
                return {"items": [], "next_cursor": None}
            conditions = ["object.test_id = ?"]
            params = [selected["test_id"]]
            if type_id is not None:
                conditions.append("object.type_id = ?")
                params.append(type_id)
            if offset:
                conditions.append(f"{OBJECT_POSITION} < (?, ?, ?)")
                params.extend(offset)

            scanned_through = None
            if query:
                # Use the same keyset order to find the last row in this window
                # and tell whether there are older candidates beyond it.
                bounds = db.execute(
                    f"""SELECT object.sequence, object.batch_id, object.ordinal
                        FROM objects AS object
                        WHERE {' AND '.join(conditions)}
                        ORDER BY {OBJECT_ORDER} LIMIT 2 OFFSET ?""",
                    (*params, SEARCH_SCAN_LIMIT - 1),
                ).fetchall()
                if len(bounds) == 2:
                    scanned_through = tuple(bounds[0])
                    conditions.append(f"{OBJECT_POSITION} >= (?, ?, ?)")
                    params.extend(scanned_through)
                conditions.append(
                    "(instr(lower(object.name), lower(?)) > 0 OR instr(object.object_id, ?) > 0)"
                )
                params.extend((query, query))

            sql = f"""SELECT {OBJECT_COLUMNS} FROM objects AS object
                      JOIN types AS type ON type.test_id = object.test_id
                         AND type.type_id = object.type_id
                      WHERE {' AND '.join(conditions)}
                      ORDER BY {OBJECT_ORDER} LIMIT ?"""
            rows = db.execute(sql, (*params, limit + 1)).fetchall()
        result = {"items": [self._object(row) for row in rows[:limit]], "next_cursor": None}
        if len(rows) > limit:
            row = rows[limit - 1]
            result["next_cursor"] = encode_cursor(row["sequence"], row["batch_id"], row["ordinal"])
        elif scanned_through is not None:
            result["next_cursor"] = encode_cursor(*scanned_through)
            result["scan_limited"] = True
        return result

    def detail(self, run: str | None, object_id: str) -> dict:
        with self.reader() as db:
            selected = self._select_run(db, run)
            if selected is None:
                raise StoreError(404, "object_not_found")
            row = db.execute(
                f"""SELECT {OBJECT_COLUMNS}, message.body
                    FROM objects AS object
                    JOIN types AS type ON type.test_id = object.test_id
                       AND type.type_id = object.type_id
                    JOIN messages AS message ON message.test_id = object.test_id
                       AND message.kind = 'objects' AND message.message_key = object.batch_id
                    WHERE object.test_id = ? AND object.object_id = ?""",
                (selected["test_id"], object_id),
            ).fetchone()
        if row is None:
            raise StoreError(404, "object_not_found")
        envelope = json.loads(zlib.decompress(row["body"]))
        return {
            **self._object(row), "data": envelope["objects"][row["ordinal"]],
            "batch_id": row["batch_id"], "tree_revision": envelope["tree_revision"],
        }

    def verification(self, run: str | None) -> dict:
        with self.reader() as db:
            selected = self._select_run(db, run)
            if selected is None:
                raise StoreError(404, "run_not_found")
            run = selected["test_id"]
            keys = {"objects": [], "types": []}
            for kind, key in db.execute(
                """SELECT kind, message_key FROM messages
                   WHERE test_id = ? ORDER BY kind, message_key""", (run,)
            ):
                keys[kind].append(key)
            return {
                "run": run, "batch_ids": keys["objects"], "tree_revisions": keys["types"],
                "objects": selected["objects"], "duplicates": selected["duplicates"],
                "invalid": selected["invalid"],
                "rejection_reasons": dict(db.execute(
                    "SELECT reason, attempts FROM rejected WHERE test_id = ?", (run,)
                )),
            }
