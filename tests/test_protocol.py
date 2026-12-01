import json
import unittest

from observatory.protocol import Envelope, ObjectRecord, ProtocolError, TypeChange, decode_envelope


def make_object(id="run-4", sequence=4):
    return {
        "id": id,
        "sequence": sequence,
        "name": "未知生命",
        "type_id": 12,
        "timestamp_ms": 1_792_627_199_018,
        "position": None,
        "attributes": {"future_field": [{"score": 1.25}, None]},
    }


def make_batch(*objects):
    return {
        "kind": "objects",
        "test_id": "test-run",
        "batch_id": 0,
        "tree_revision": 2,
        "objects": list(objects),
        "future_envelope_field": True,
    }


def wire(message):
    return json.dumps(message, ensure_ascii=False).encode("utf-8")


class ProtocolTests(unittest.TestCase):
    def test_project_type_change(self):
        message = {
            "kind": "types", "test_id": "test-run", "revision": 2,
            "changes": [{"op": "move", "node": {"type_id": 12, "parent_id": 3, "name": "未知生命"}}],
        }
        self.assertEqual(
            decode_envelope(wire(message)),
            Envelope("types", "test-run", 2, 2, changes=(TypeChange("move", 12, 3, "未知生命"),)),
        )

    def test_project_object_with_unknown_fields(self):
        self.assertEqual(
            decode_envelope(wire(make_batch(make_object()))),
            Envelope(
                "objects", "test-run", 0, 2,
                objects=(ObjectRecord("run-4", 4, 12, "未知生命", 1_792_627_199_018, 0),),
            ),
        )

    def test_reject_entire_batch_when_one_record_is_invalid(self):
        invalid = make_object("run-5", 5)
        invalid.pop("type_id")
        with self.assertRaises(ProtocolError) as context:
            decode_envelope(wire(make_batch(make_object(), invalid)))
        self.assertEqual(context.exception.test_id, "test-run")

    def test_reject_duplicate_batch_identity_fields(self):
        for invalid in (make_object("run-4", 5), make_object("run-5", 4)):
            with self.subTest(invalid=invalid), self.assertRaises(ProtocolError):
                decode_envelope(wire(make_batch(make_object(), invalid)))

    def test_reject_ambiguous_or_unrepresentable_json(self):
        duplicate_key = b'{"kind":"types","kind":"objects"}'
        overflow = wire(make_batch(make_object())).replace(b"1.25", b"1e999")
        for raw in (duplicate_key, overflow, b'"\xff"', b'{"unknown":NaN}'):
            with self.subTest(raw=raw), self.assertRaises(ProtocolError):
                decode_envelope(raw)

    def test_reject_out_of_range_timestamp(self):
        obj = make_object()
        obj["timestamp_ms"] = 2**63 - 1
        with self.assertRaises(ProtocolError):
            decode_envelope(wire(make_batch(obj)))


if __name__ == "__main__":
    unittest.main()
