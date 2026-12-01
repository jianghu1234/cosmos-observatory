import base64
from copy import deepcopy
import unittest

from scripts.verify import bitmap_indices, verify_receipt


def bitmap(*positions):
    if not positions:
        return ""
    encoded = bytearray(max(positions) // 8 + 1)
    for index in positions:
        encoded[index // 8] |= 1 << (index % 8)
    return base64.b64encode(encoded).decode("ascii")


def example():
    receipt = {
        "format_version": 1,
        "encoder_version": 4,
        "bitmap_encoding": "lsb0",
        "config": {"workload": "objects", "test_id": "verification-test", "max_batches": 20, "batch_size": 2},
        "stats": {
            "acknowledged_batches": 2, "attempted_objects": 6, "acknowledged_objects": 4,
            "elapsed_seconds": 2, "average_latency_ms": 10, "max_latency_ms": 15,
            "retries": 1, "timeouts": 1, "http_429": 0, "http_5xx": 0,
            "injections": {"duplicate": {"http_2xx": 1}, "invalid": {"http_4xx": 1}},
        },
        "tree": {"attempted_revision": 3, "acknowledged_revision": 2},
        "sent_bitmap": bitmap(0, 1, 2),
        "ack_bitmap": bitmap(0, 2),
        "injections": {
            "version": 1,
            "duplicate_sent_bitmap": bitmap(0, 2),
            "duplicate_ack_bitmap": bitmap(0),
            "fault_sent_bitmap": bitmap(2),
            "fault_ack_bitmap": "",
            "fault_rejected_bitmap": bitmap(2),
        },
    }
    ledger = {
        "run": "verification-test",
        "batch_ids": [0, 2],
        "tree_revisions": [1, 2],
        "objects": 4,
        "duplicates": 1,
        "invalid": 1,
    }
    return receipt, ledger


class ReceiptVerificationTests(unittest.TestCase):
    def test_lsb0_bitmap_maps_first_and_last_bits_of_adjacent_bytes(self):
        self.assertEqual(bitmap_indices("gQE="), {0, 7, 8})
        self.assertEqual(bitmap_indices(""), set())

    def test_strict_reconciles_acknowledged_data_and_reports_duplicates_separately(self):
        receipt, ledger = example()
        report = verify_receipt(receipt, ledger)
        self.assertTrue(report["ok"], report["mismatches"])
        self.assertEqual(report["mode"], "strict")
        self.assertEqual(report["batches"]["unacknowledged"], 1)
        self.assertEqual(report["objects"]["stored"], 4)
        self.assertEqual(report["tree_revisions"]["stored"], 2)
        self.assertEqual(report["injections"]["duplicate_unacknowledged"], 1)
        self.assertEqual(report["injections"]["fault_rejected"], 1)
        self.assertEqual(report["injections"]["fault_http_4xx"], 1)
        self.assertEqual(report["performance"]["acknowledged_objects_per_second"], 2)

    def test_empty_normal_acknowledgment_never_passes(self):
        receipt, ledger = example()
        receipt["ack_bitmap"] = ""
        receipt["stats"].update(acknowledged_batches=0, acknowledged_objects=0)
        receipt["injections"]["duplicate_ack_bitmap"] = ""
        ledger.update(batch_ids=[], objects=0)
        for recovery in (False, True):
            with self.subTest(recovery=recovery):
                self.assertFalse(verify_receipt(receipt, ledger, recovery=recovery)["ok"])

    def test_recovery_allows_persisted_sent_batches_and_tree_without_a_response(self):
        receipt, ledger = example()
        ledger.update(batch_ids=[0, 1, 2], tree_revisions=[1, 2, 3], objects=6)
        strict = verify_receipt(receipt, ledger)
        self.assertFalse(strict["ok"])
        self.assertEqual(strict["batches"]["unexpected_examples"], [1])
        recovery = verify_receipt(receipt, ledger, recovery=True)
        self.assertTrue(recovery["ok"], recovery["mismatches"])
        self.assertEqual(recovery["batches"]["stored_without_acknowledgment"], 1)
        self.assertEqual((recovery["objects"]["minimum"], recovery["objects"]["maximum"]), (5, 6))

    def test_recovery_rejects_missing_foreign_and_out_of_bounds_data(self):
        receipt, ledger = example()
        cases = (
            {"batch_ids": [0, 1], "objects": 4},
            {"batch_ids": [0, 2, 3], "objects": 6},
            {"batch_ids": [0, 1, 2], "objects": 4},
            {"batch_ids": [0, 1, 2], "objects": 7},
            {"tree_revisions": [1, 2, 4]},
            {"tree_revisions": [1]},
            {"run": "wrong-run"},
        )
        for changes in cases:
            with self.subTest(changes=changes):
                report = verify_receipt(receipt, {**ledger, **changes}, recovery=True)
                self.assertFalse(report["ok"])

    def test_fault_requires_definitive_rejection_in_strict_mode(self):
        receipt, ledger = example()
        receipt["injections"]["fault_rejected_bitmap"] = ""
        strict = verify_receipt(receipt, ledger)
        self.assertFalse(strict["ok"])
        self.assertEqual(strict["injections"]["fault_without_definitive_response"], 1)
        self.assertTrue(verify_receipt(receipt, ledger, recovery=True)["ok"])

    def test_accepted_or_stored_fault_never_passes(self):
        receipt, ledger = example()
        acknowledged_fault = deepcopy(receipt)
        acknowledged_fault["injections"]["fault_ack_bitmap"] = bitmap(2)
        successful_fault_response = deepcopy(receipt)
        successful_fault_response["stats"]["injections"]["invalid"]["http_2xx"] = 1
        stored_fault = {**ledger, "batch_ids": [0, 2, 22], "objects": 6}
        for recovery in (False, True):
            with self.subTest(recovery=recovery):
                self.assertFalse(verify_receipt(acknowledged_fault, ledger, recovery=recovery)["ok"])
                self.assertFalse(verify_receipt(successful_fault_response, ledger, recovery=recovery)["ok"])
                report = verify_receipt(receipt, stored_fault, recovery=recovery)
                self.assertFalse(report["ok"])
                self.assertEqual(report["injections"]["fault_batch_ids_stored"], [22])

    def test_inconsistent_receipt_and_repeated_application_keys_are_detected(self):
        receipt, ledger = example()
        receipt["stats"]["acknowledged_batches"] = 5
        self.assertFalse(verify_receipt(receipt, ledger)["ok"])
        with self.assertRaisesRegex(ValueError, "repeated IDs"):
            verify_receipt(receipt, {**ledger, "batch_ids": [0, 0, 2]})


if __name__ == "__main__":
    unittest.main()
