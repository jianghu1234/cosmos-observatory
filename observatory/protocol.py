"""Validate Flightgen payloads and extract fields used by the database."""

from __future__ import annotations

from dataclasses import dataclass
import json
import math


_MAX_SQLITE_INTEGER = (1 << 63) - 1
_MIN_TIMESTAMP_MS = -62_135_596_800_000
_MAX_TIMESTAMP_MS = 253_402_300_799_999


class ProtocolError(ValueError):
    def __init__(self, message: str, test_id: str | None = None) -> None:
        super().__init__(message)
        self.test_id = test_id


@dataclass(frozen=True)
class TypeChange:
    op: str
    type_id: int
    parent_id: int
    name: str


@dataclass(frozen=True)
class ObjectRecord:
    id: str
    sequence: int
    type_id: int
    name: str
    timestamp_ms: int
    ordinal: int


@dataclass(frozen=True)
class Envelope:
    kind: str
    test_id: str
    key: int
    tree_revision: int
    changes: tuple[TypeChange, ...] = ()
    objects: tuple[ObjectRecord, ...] = ()


def _reject_constant(value: str) -> None:
    raise ValueError(f"{value} is not a JSON number")


def _finite_float(token: str) -> float:
    value = float(token)
    if not math.isfinite(value):
        raise ValueError("JSON number is outside the finite float range")
    return value


def _unique_fields(pairs: list[tuple[str, object]]) -> dict:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("a JSON object repeats a field name")
    return result


def _object(value: object, field: str, test_id: str | None = None) -> dict:
    if not isinstance(value, dict):
        raise ProtocolError(f"{field} must be a JSON object", test_id)
    return value


def _array(value: object, field: str, test_id: str) -> list:
    if not isinstance(value, list):
        raise ProtocolError(f"{field} must be an array", test_id)
    return value


def _text(value: object, field: str, test_id: str | None = None) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ProtocolError(f"{field} must be a non-empty string", test_id)
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as error:
        raise ProtocolError(f"{field} must contain valid Unicode", test_id) from error
    return value


def _integer(
    value: object, field: str, test_id: str, minimum: int = 0,
    maximum: int = _MAX_SQLITE_INTEGER,
) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise ProtocolError(f"{field} must be an integer between {minimum} and {maximum}", test_id)
    return value


def _change(value: object, test_id: str) -> TypeChange:
    change = _object(value, "type change", test_id)
    op = change.get("op")
    if op not in ("create", "rename", "move"):
        raise ProtocolError("unsupported type change operation", test_id)
    node = _object(change.get("node"), "type change node", test_id)
    return TypeChange(
        op=op,
        type_id=_integer(node.get("type_id"), "type_id", test_id, minimum=1),
        parent_id=_integer(node.get("parent_id"), "parent_id", test_id),
        name=_text(node.get("name"), "name", test_id),
    )


def _validate_position(value: object, test_id: str) -> None:
    if value is None:
        return
    position = _object(value, "position", test_id)
    for field in ("frame_id", "frame_kind", "unit"):
        _text(position.get(field), f"position.{field}", test_id)
    for field in ("x", "y", "z"):
        coordinate = position.get(field)
        try:
            finite = type(coordinate) in (int, float) and math.isfinite(coordinate)
        except OverflowError:
            finite = False
        if not finite:
            raise ProtocolError(f"position.{field} must be a finite number", test_id)


def _record(value: object, ordinal: int, test_id: str) -> ObjectRecord:
    row = _object(value, f"objects[{ordinal}]", test_id)
    record = ObjectRecord(
        id=_text(row.get("id"), "id", test_id),
        sequence=_integer(row.get("sequence"), "sequence", test_id),
        type_id=_integer(row.get("type_id"), "type_id", test_id, minimum=1),
        name=_text(row.get("name"), "name", test_id),
        timestamp_ms=_integer(
            row.get("timestamp_ms"),
            "timestamp_ms",
            test_id,
            minimum=_MIN_TIMESTAMP_MS,
            maximum=_MAX_TIMESTAMP_MS,
        ),
        ordinal=ordinal,
    )
    _validate_position(row.get("position"), test_id)
    _object(row.get("attributes"), "attributes", test_id)
    return record


def decode_envelope(raw: bytes) -> Envelope:
    """Decode one UTF-8 JSON message, leaving original byte retention to the caller."""
    try:
        data = json.loads(
            raw.decode("utf-8"),
            parse_constant=_reject_constant,
            parse_float=_finite_float,
            object_pairs_hook=_unique_fields,
        )
    except (ValueError, RecursionError) as error:
        raise ProtocolError("request body must contain unambiguous UTF-8 JSON") from error

    message = _object(data, "envelope")
    test_id = _text(message.get("test_id"), "test_id")
    kind = message.get("kind")

    if kind == "types":
        revision = _integer(message.get("revision"), "revision", test_id, minimum=1)
        changes = _array(message.get("changes"), "changes", test_id)
        return Envelope(
            kind, test_id, revision, revision,
            changes=tuple(_change(change, test_id) for change in changes),
        )

    if kind != "objects":
        raise ProtocolError("unsupported envelope kind", test_id)

    batch_id = _integer(message.get("batch_id"), "batch_id", test_id)
    revision = _integer(message.get("tree_revision"), "tree_revision", test_id, minimum=1)
    objects = _array(message.get("objects"), "objects", test_id)
    records = tuple(_record(row, ordinal, test_id) for ordinal, row in enumerate(objects))
    if len({record.id for record in records}) != len(records):
        raise ProtocolError("an object batch repeats an id", test_id)
    if len({record.sequence for record in records}) != len(records):
        raise ProtocolError("an object batch repeats a sequence", test_id)
    return Envelope(kind, test_id, batch_id, revision, objects=records)
