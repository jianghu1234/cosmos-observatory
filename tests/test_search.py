import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from observatory.protocol import decode_envelope
from observatory.storage import ObservatoryStore


RUN = "bounded-search"


def observation(object_id, sequence, name, type_id=1):
    return {
        "id": object_id, "sequence": sequence, "name": name, "type_id": type_id,
        "timestamp_ms": 1_792_627_200_000, "position": None, "attributes": {},
    }


class BoundedSearchTests(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        self.store = ObservatoryStore(directory, 64 * 1024**2)
        self.addCleanup(self.store.close)
        self.enterContext(patch("observatory.storage.SEARCH_SCAN_LIMIT", 3))
        self.ingest(
            kind="types",
            revision=1,
            changes=[
                {"op": "create", "node": {"type_id": 1, "name": "行星", "parent_id": 0}},
                {"op": "create", "node": {"type_id": 2, "name": "恒星", "parent_id": 0}},
            ],
        )

    def ingest(self, **payload):
        raw = json.dumps({"test_id": RUN, **payload}, ensure_ascii=False).encode("utf-8")
        self.assertFalse(self.store.ingest(decode_envelope(raw), raw))

    def batch(self, batch_id, *rows):
        self.ingest(kind="objects", batch_id=batch_id, tree_revision=1, objects=rows)

    def search(self, query, *, cursor="", limit=2, type_id=None):
        return self.store.objects(RUN, type_id, query, limit, cursor)

    def test_empty_intermediate_windows_reach_known_oldest_match(self):
        self.batch(
            0,
            observation("oldest", 0, "Matching Object"),
            *(observation(f"noise-{n}", n, "Unrelated Object") for n in range(1, 8)),
        )
        cursor = ""
        for _ in range(2):
            page = self.search("matching", cursor=cursor)
            self.assertEqual(page["items"], [])
            self.assertTrue(page["scan_limited"])
            self.assertTrue(page["next_cursor"])
            self.assertNotEqual(page["next_cursor"], cursor)
            cursor = page["next_cursor"]

        page = self.search("matching", cursor=cursor)
        self.assertEqual([row["id"] for row in page["items"]], ["oldest"])
        self.assertIsNone(page["next_cursor"])
        self.assertNotIn("scan_limited", page)

    def test_full_page_uses_last_match_cursor_and_retains_compound_order(self):
        self.batch(
            0,
            observation("older-tie", 4, "Match"),
            observation("next", 3, "MaTcH"),
            observation("noise-2", 2, "Noise"),
            observation("noise-1", 1, "Noise"),
            observation("match-by-id", 0, "Unrelated Name"),
        )
        self.batch(1, observation("newer-tie", 4, "Match"))

        first = self.search("match")
        self.assertEqual([row["id"] for row in first["items"]], ["newer-tie", "older-tie"])
        self.assertTrue(first["next_cursor"])
        self.assertNotIn("scan_limited", first)

        second = self.search("match", cursor=first["next_cursor"])
        self.assertEqual([row["id"] for row in second["items"]], ["next"])
        self.assertTrue(second["scan_limited"])
        self.assertTrue(second["next_cursor"])
        last = self.search("match", cursor=second["next_cursor"])
        self.assertEqual([row["id"] for row in last["items"]], ["match-by-id"])
        self.assertIsNone(last["next_cursor"])
        self.assertNotIn("scan_limited", last)

    def test_type_filter_limits_candidates_before_substring_matching(self):
        self.batch(
            0,
            observation("selected", 0, "Match", type_id=2),
            observation("selected-noise-1", 1, "Noise", type_id=2),
            observation("selected-noise-2", 2, "Noise", type_id=2),
            *(observation(f"other-{n}", n, "Match") for n in range(3, 8)),
        )
        result = self.search("match", type_id=2)
        self.assertEqual([row["id"] for row in result["items"]], ["selected"])
        self.assertIsNone(result["next_cursor"])
        self.assertNotIn("scan_limited", result)

        no_result = self.search("absent", type_id=2)
        self.assertEqual(no_result, {"items": [], "next_cursor": None})


if __name__ == "__main__":
    unittest.main()
