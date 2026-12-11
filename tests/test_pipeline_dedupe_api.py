from __future__ import annotations

import json
import unittest

from baijiu_cellar_acid.http_api import CellarRequestRouter
from baijiu_cellar_acid.pipeline import CellarFermentPipeline
from baijiu_cellar_acid.pit_mash_ingest import PitReading


def _reading(seq: int, acidity: float = 3.0) -> dict:
    return PitReading(
        cellar_row_id="ROW-A", pit_code=f"PIT-{seq:02d}", ferment_day=20, sample_seq=seq,
        titratable_acidity=acidity, ester_ratio=0.5, mash_core_temp=30.0, moisture_pct=57.0,
    ).to_dict()


class TestPipelineDedupeRetractionApi(unittest.TestCase):
    def setUp(self) -> None:
        self.pipeline = CellarFermentPipeline(":memory:")
        self.router = CellarRequestRouter(self.pipeline)

    def tearDown(self) -> None:
        self.pipeline.close()

    def test_ledger_scope_retransmit_counted_once_and_reported(self) -> None:
        r1 = self.pipeline.commit_cellar_batch("b1", [_reading(1, 2.0), _reading(2, 3.0)])
        self.assertEqual(r1["active_count"], 2)
        r2 = self.pipeline.commit_cellar_batch("b2", [_reading(1, 2.0), _reading(3, 4.0)])
        self.assertEqual(r2["active_count"], 3)
        self.assertEqual(r2["dedupe_scope"], "ledger")
        self.assertEqual(r2["dedupe_summary"]["suppressed_count"], 1)
        self.assertEqual(r2["dedupe_summary"]["ledger_duplicate_count"], 1)

    def test_batch_scope_keeps_replica_but_intra_batch_still_dedupes(self) -> None:
        self.pipeline.commit_cellar_batch("b1", [_reading(1, 2.0)], dedupe_scope="batch")
        r2 = self.pipeline.commit_cellar_batch(
            "b2", [_reading(1, 2.0), _reading(2, 3.0)], dedupe_scope="batch",
        )
        # Cross-batch replica survives in the fast batch-only mode.
        self.assertEqual(r2["active_count"], 3)
        self.assertEqual(r2["dedupe_summary"]["suppressed_count"], 0)
        # Two identical keys inside ONE batch still collapse to a single insert.
        intra = self.pipeline.commit_cellar_batch(
            "b3", [_reading(2, 3.0), _reading(2, 7.0), _reading(4, 5.0)], dedupe_scope="batch",
        )
        # Only one new row for seq2 (a cross-batch replica) plus one for seq4;
        # the in-batch duplicate seq2 is suppressed (3 -> 5, not 3 -> 6).
        self.assertEqual(intra["active_count"], 5)
        self.assertEqual(intra["dedupe_summary"]["suppressed_count"], 1)

    def test_invalid_dedupe_scope_rejected(self) -> None:
        with self.assertRaises(ValueError):
            self.pipeline.commit_cellar_batch("bad", [_reading(1)], dedupe_scope="galaxy")

    def test_retract_then_retry_is_idempotent_through_pipeline(self) -> None:
        self.pipeline.commit_cellar_batch("b1", [_reading(1, 2.0), _reading(2, 3.0)])
        first = self.pipeline.retract_pit("ROW-A", "PIT-01", 20, 1, "ret-1")
        self.assertFalse(first["already_retracted"])
        self.assertEqual(first["active_count"], 1)
        retry = self.pipeline.retract_pit("ROW-A", "PIT-01", 20, 1, "ret-1")
        self.assertTrue(retry["already_retracted"])
        self.assertEqual(retry["active_count"], 1)

    def test_http_commit_dedupe_and_retract_retry_status_codes(self) -> None:
        body = json.dumps({"batch_key": "api-b1", "readings": [_reading(1), _reading(2)]}).encode()
        st, res = self.router.dispatch("POST", "/api/v1/cellar/commit", body)
        self.assertEqual(st, 200)
        self.assertEqual(res["active_count"], 2)

        dup_body = json.dumps({"batch_key": "api-b2", "readings": [_reading(1), _reading(3)]}).encode()
        st2, res2 = self.router.dispatch("POST", "/api/v1/cellar/commit", dup_body)
        self.assertEqual(st2, 200)
        self.assertEqual(res2["active_count"], 3)
        self.assertEqual(res2["dedupe_summary"]["suppressed_count"], 1)

        retract = json.dumps({
            "cellar_row_id": "ROW-A", "pit_code": "PIT-01", "ferment_day": 20,
            "sample_seq": 1, "retract_batch_key": "api-ret",
        }).encode()
        st3, res3 = self.router.dispatch("POST", "/api/v1/cellar/retract", retract)
        self.assertEqual(st3, 200)
        self.assertEqual(res3["active_count"], 2)
        # Replaying the identical retract request is a 200 idempotent no-op.
        st4, res4 = self.router.dispatch("POST", "/api/v1/cellar/retract", retract)
        self.assertEqual(st4, 200)
        self.assertTrue(res4["already_retracted"])
        self.assertEqual(res4["active_count"], 2)

        # Unknown sample still maps to 404, not a 500.
        missing = json.dumps({
            "cellar_row_id": "NOPE", "pit_code": "NOPE", "ferment_day": 1,
            "sample_seq": 999, "retract_batch_key": "api-missing",
        }).encode()
        st5, _ = self.router.dispatch("POST", "/api/v1/cellar/retract", missing)
        self.assertEqual(st5, 404)

    def test_http_batch_scope_via_payload(self) -> None:
        self.router.dispatch(
            "POST", "/api/v1/cellar/commit",
            json.dumps({"batch_key": "s1", "readings": [_reading(1)]}).encode(),
        )
        st, res = self.router.dispatch(
            "POST", "/api/v1/cellar/commit",
            json.dumps({"batch_key": "s2", "dedupe_scope": "batch", "readings": [_reading(1), _reading(2)]}).encode(),
        )
        self.assertEqual(st, 200)
        self.assertEqual(res["dedupe_scope"], "batch")
        self.assertEqual(res["active_count"], 3)

    def test_rollback_then_recommit_and_retract_keep_account_consistent(self) -> None:
        r1 = self.pipeline.commit_cellar_batch("b1", [_reading(1, 2.0), _reading(2, 3.0)])
        self.pipeline.retract_pit("ROW-A", "PIT-02", 20, 2, "ret-2")
        rb = self.pipeline.rollback_epoch(r1["epoch_id"])
        # After rollback the retracted sample is restored: recomitting it is a
        # correct duplicate suppression, while a brand-new sample is accepted.
        meta = self.pipeline.list_epochs()
        r3 = self.pipeline.commit_cellar_batch(
            "b3", [_reading(2, 3.0), _reading(3, 4.0)],
            expected_epoch_id=meta["current_epoch_id"],
            policy_revision=meta["active_policy_revision"],
        )
        self.assertEqual(r3["active_count"], 3)
        self.assertEqual(r3["dedupe_summary"]["suppressed_count"], 1)
        self.assertEqual(r3["epoch_fence"], rb["new_epoch_fence"])
        # Retracting sample 2 again now removes exactly the restored single copy.
        re_retract = self.pipeline.retract_pit("ROW-A", "PIT-02", 20, 2, "ret-2-new")
        self.assertFalse(re_retract["already_retracted"])
        self.assertEqual(re_retract["active_count"], 2)


if __name__ == "__main__":
    unittest.main()
