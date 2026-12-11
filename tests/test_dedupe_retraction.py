from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from dataclasses import asdict

from baijiu_cellar_acid.cellar_row_reduce import CellarRowReduceService
from baijiu_cellar_acid.distill_ckpt_db import (
    CommitEpochRequest,
    DistillCkptDbService,
)
from baijiu_cellar_acid.koji_param_accum import KojiParamAccumService
from baijiu_cellar_acid.pit_mash_ingest import (
    IngestPolicy,
    PitMashIngestService,
    PitReading,
)
from baijiu_cellar_acid.spoilage_gate import SpoilageGateService, SpoilagePolicy


def _reading(seq: int, acidity: float = 3.0) -> PitReading:
    return PitReading(
        cellar_row_id="ROW-A", pit_code=f"PIT-{seq:02d}", ferment_day=20, sample_seq=seq,
        titratable_acidity=acidity, ester_ratio=0.5, mash_core_temp=30.0, moisture_pct=57.0,
    )


class TestCrossBatchDedupeAndRetraction(unittest.TestCase):
    def setUp(self) -> None:
        self.ingest = PitMashIngestService()
        self.reducer = CellarRowReduceService()
        self.optim = KojiParamAccumService()

    def _commit(self, db: DistillCkptDbService, batch_key: str, readings, expected_epoch: int,
                fence: int = 0, base_acc=None, policy_rev: int = 1):
        batch = self.ingest.ingest(readings, IngestPolicy(cutoff_day=35))
        gate = SpoilageGateService(SpoilagePolicy(policy_revision=policy_rev, epoch_fence=fence))
        spoil = gate.evaluate_batch(batch.records)
        raw_deltas = tuple(
            self.reducer.encode_record_delta(r, spoil.attenuation_map.get(r.canonical_key, 1.0))
            for r in batch.records
        )
        # Apply the same authoritative ledger dedupe the pipeline uses before
        # reduction, so accumulator/weights and persisted rows stay aligned.
        candidate_keys = [
            (d.cellar_row_id, d.pit_code, d.ferment_day, d.sample_seq)
            for d in raw_deltas if d.active_count > 0
        ]
        deltas, _ = db.filter_duplicate_deltas(raw_deltas, db.find_active_keys(candidate_keys))
        acc = base_acc or self.reducer.empty_accumulator("global", epoch_fence=fence)
        for d in deltas:
            acc = self.reducer.apply_delta(acc, d)
        weights = self.optim.initial_weights(revision_id=expected_epoch + 1, epoch_fence=fence)
        req = CommitEpochRequest(batch_key, expected_epoch, fence, policy_rev, acc, weights, deltas, spoil.decisions)
        return db.commit_epoch(req), req

    def test_retransmitted_same_key_counts_once_across_batches(self) -> None:
        db = DistillCkptDbService(":memory:")
        try:
            c1, req1 = self._commit(db, "b1", [_reading(1, 2.0), _reading(2, 3.0)], 0)
            self.assertEqual(c1.accumulator.active_count, 2)
            c2, _ = self._commit(
                db, "b2", [_reading(1, 2.0), _reading(3, 4.0)], c1.epoch_id, base_acc=c1.accumulator,
            )
            # The retransmitted (ROW-A, PIT-01, 20, 1) sample must not be counted again.
            self.assertEqual(c2.accumulator.active_count, 3)
            active = db.list_active_canonical_keys()
            self.assertEqual(len(active), 3)
            # Only one physical active row exists for the retransmitted key.
            rows = db._conn.execute(
                "SELECT COUNT(*) AS n FROM pit_commits WHERE active = 1 "
                "AND cellar_row_id = 'ROW-A' AND pit_code = 'PIT-01' AND ferment_day = 20 AND sample_seq = 1"
            ).fetchone()
            self.assertEqual(int(rows["n"]), 1)
        finally:
            db.close()

    def test_duplicate_keys_inside_one_batch_are_first_write_wins(self) -> None:
        db = DistillCkptDbService(":memory:")
        try:
            # Same canonical key twice with different payloads, plus one distinct sample.
            dup_readings = [
                PitReading("ROW-A", "PIT-07", 20, 7, 2.0, 0.5, 30.0, 57.0),
                PitReading("ROW-A", "PIT-07", 20, 7, 4.4, 0.5, 30.0, 57.0),
                PitReading("ROW-A", "PIT-08", 21, 8, 3.0, 0.5, 30.0, 57.0),
            ]
            ckpt, _ = self._commit(db, "dup-batch", dup_readings, 0)
            self.assertEqual(ckpt.accumulator.active_count, 2)
            # First-write-wins: the surviving acidity contribution is 2.0, not 4.4.
            acid_total = self.reducer.from_micro(ckpt.accumulator.acidity_weighted_micro)
            self.assertAlmostEqual(acid_total, 2.0 + 3.0, places=9)
        finally:
            db.close()

    def test_database_layer_dedupes_direct_writers_defensively(self) -> None:
        """A direct ledger writer that skips pre-filtering is still protected inside the txn."""
        db = DistillCkptDbService(":memory:")
        try:
            c1, _ = self._commit(db, "b1", [_reading(1, 2.0)], 0)
            # Hand-craft a raw request that re-sends the already active key.
            batch = self.ingest.ingest([_reading(1, 2.0), _reading(2, 3.0)], IngestPolicy(cutoff_day=35))
            raw_deltas = tuple(self.reducer.encode_record_delta(r) for r in batch.records)
            acc = c1.accumulator
            for d in raw_deltas:
                acc = self.reducer.apply_delta(acc, d)
            weights = self.optim.initial_weights(revision_id=2, epoch_fence=0)
            req = CommitEpochRequest("raw-b2", 1, 0, 1, acc, weights, raw_deltas, ())
            ckpt = db.commit_epoch(req)
            # The DB suppressed the duplicate and corrected the accumulator.
            self.assertEqual(ckpt.dedupe_report.suppressed_count, 1)
            self.assertEqual(ckpt.accumulator.active_count, 2)
            persisted = db._conn.execute(
                "SELECT COUNT(*) AS n FROM pit_commits WHERE active = 1 AND sample_seq = 1"
            ).fetchone()
            self.assertEqual(int(persisted["n"]), 1)
            # The corrected account equals the clean two-sample reduction.
            clean_batch = self.ingest.ingest([_reading(1, 2.0), _reading(2, 3.0)], IngestPolicy(cutoff_day=35))
            clean_acc = self.reducer.empty_accumulator("global", 0)
            for r in clean_batch.records:
                clean_acc = self.reducer.apply_delta(clean_acc, self.reducer.encode_record_delta(r))
            self.assertEqual(ckpt.accumulator.state_digest, clean_acc.state_digest)
        finally:
            db.close()

    def test_retraction_removes_only_single_active_copy(self) -> None:
        db = DistillCkptDbService(":memory:")
        try:
            c1, _ = self._commit(db, "b1", [_reading(1, 2.0), _reading(2, 3.0)], 0)
            c2, _ = self._commit(db, "b2", [_reading(1, 2.0), _reading(3, 4.0)], c1.epoch_id,
                                 base_acc=c1.accumulator)
            receipt = db.retract_pit_commit("ROW-A", "PIT-01", 20, 1, "ret-1")
            self.assertFalse(receipt.already_retracted)
            # Only the single active copy is removed; no hidden replica lingers.
            self.assertEqual(receipt.updated_accumulator.active_count, 2)
            self.assertNotIn(("ROW-A", "PIT-01", 20, 1), db.list_active_canonical_keys())
        finally:
            db.close()

    def test_retraction_retry_with_same_request_key_is_idempotent(self) -> None:
        db = DistillCkptDbService(":memory:")
        try:
            c1, _ = self._commit(db, "b1", [_reading(1), _reading(2)], 0)
            first = db.retract_pit_commit("ROW-A", "PIT-01", 20, 1, "ret-key")
            # Replaying the exact same HTTP request (same retract_batch_key).
            second = db.retract_pit_commit("ROW-A", "PIT-01", 20, 1, "ret-key")
            self.assertTrue(second.already_retracted)
            self.assertEqual(second.updated_accumulator.state_digest, first.updated_accumulator.state_digest)
            self.assertEqual(second.updated_accumulator.active_count, 1)
        finally:
            db.close()

    def test_retraction_retry_with_new_key_on_same_pit_is_noop(self) -> None:
        db = DistillCkptDbService(":memory:")
        try:
            self._commit(db, "b1", [_reading(1), _reading(2)], 0)
            first = db.retract_pit_commit("ROW-A", "PIT-01", 20, 1, "ret-k1")
            second = db.retract_pit_commit("ROW-A", "PIT-01", 20, 1, "ret-k2")
            self.assertTrue(second.already_retracted)
            self.assertEqual(second.updated_accumulator.active_count, first.updated_accumulator.active_count)
        finally:
            db.close()

    def test_retract_request_key_collision_across_pits_raises_value_error(self) -> None:
        db = DistillCkptDbService(":memory:")
        try:
            self._commit(db, "b1", [_reading(1), _reading(2)], 0)
            db.retract_pit_commit("ROW-A", "PIT-01", 20, 1, "shared-key")
            with self.assertRaises(ValueError):
                db.retract_pit_commit("ROW-A", "PIT-02", 20, 2, "shared-key")
        finally:
            db.close()

    def test_rollback_resets_retraction_and_reapply_works_once(self) -> None:
        db = DistillCkptDbService(":memory:")
        try:
            c1, _ = self._commit(db, "b1", [_reading(1), _reading(2)], 0)
            db.retract_pit_commit("ROW-A", "PIT-01", 20, 1, "ret-1")
            rb = db.rollback_to_epoch(c1.epoch_id)
            # The sample is back in the account and its retracted flags are cleared.
            self.assertIn(("ROW-A", "PIT-01", 20, 1), db.list_active_canonical_keys())
            row = db._conn.execute(
                "SELECT retracted, active, retraction_epoch_id FROM pit_commits "
                "WHERE cellar_row_id = 'ROW-A' AND sample_seq = 1"
            ).fetchone()
            self.assertEqual((int(row["retracted"]), int(row["active"]), row["retraction_epoch_id"]), (0, 1, None))
            # Replaying the original retraction request now takes effect exactly once.
            re1 = db.retract_pit_commit("ROW-A", "PIT-01", 20, 1, "ret-1")
            self.assertFalse(re1.already_retracted)
            self.assertEqual(re1.updated_accumulator.active_count, 1)
            re2 = db.retract_pit_commit("ROW-A", "PIT-01", 20, 1, "ret-1")
            self.assertTrue(re2.already_retracted)
            self.assertEqual(re2.updated_accumulator.active_count, 1)
        finally:
            db.close()

    def test_rollback_reopens_canonical_key_for_fresh_commit(self) -> None:
        db = DistillCkptDbService(":memory:")
        try:
            c1, _ = self._commit(db, "b1", [_reading(1), _reading(2)], 0)
            db.retract_pit_commit("ROW-A", "PIT-02", 20, 2, "ret-2")
            rb = db.rollback_to_epoch(c1.epoch_id)
            c3, _ = self._commit(
                db, "b3", [_reading(2, 3.0)], c1.epoch_id, fence=rb.new_epoch_fence,
                base_acc=rb.restored_accumulator, policy_rev=rb.new_policy_revision,
            )
            self.assertEqual(c3.accumulator.active_count, 2)
            self.assertEqual(c3.dedupe_report.suppressed_count, 0)
        finally:
            db.close()

    def test_legacy_schema_migration_backfills_active_flag(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_file = Path(tmpdir) / "legacy.sqlite3"
            # Build a legacy ledger with the old schema (no active/retraction columns).
            conn = sqlite3.connect(db_file)
            conn.executescript(
                """
                CREATE TABLE ledger_meta (singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
                    current_epoch_id INTEGER NOT NULL, current_epoch_fence INTEGER NOT NULL,
                    active_policy_revision INTEGER NOT NULL);
                CREATE TABLE distill_epochs (epoch_id INTEGER PRIMARY KEY AUTOINCREMENT, epoch_fence INTEGER NOT NULL,
                    batch_key TEXT NOT NULL UNIQUE, status TEXT NOT NULL, policy_revision INTEGER NOT NULL,
                    accumulator_json TEXT NOT NULL, weights_json TEXT NOT NULL, state_digest TEXT NOT NULL,
                    weight_digest TEXT NOT NULL, created_at REAL NOT NULL);
                CREATE TABLE pit_commits (commit_id INTEGER PRIMARY KEY AUTOINCREMENT, epoch_id INTEGER NOT NULL,
                    cellar_row_id TEXT NOT NULL, pit_code TEXT NOT NULL, ferment_day INTEGER NOT NULL,
                    sample_seq INTEGER NOT NULL, delta_json TEXT NOT NULL, retracted INTEGER NOT NULL DEFAULT 0,
                    retracted_at REAL);
                CREATE TABLE spoilage_holds (hold_id INTEGER PRIMARY KEY AUTOINCREMENT, epoch_id INTEGER NOT NULL,
                    cellar_row_id TEXT NOT NULL, pit_code TEXT NOT NULL, ferment_day INTEGER NOT NULL,
                    sample_seq INTEGER NOT NULL, decision_label TEXT NOT NULL, risk_logit REAL NOT NULL,
                    normalized_risk_prob REAL NOT NULL, attenuation_weight REAL NOT NULL, reason TEXT NOT NULL,
                    policy_revision INTEGER NOT NULL);
                """
            )
            reducer = CellarRowReduceService()
            ingest = PitMashIngestService()
            batch = ingest.ingest([_reading(1), _reading(2)], IngestPolicy(cutoff_day=35))
            deltas = tuple(reducer.encode_record_delta(r) for r in batch.records)
            acc = reducer.empty_accumulator("global", 0)
            for d in deltas:
                acc = reducer.apply_delta(acc, d)
            weights = KojiParamAccumService().initial_weights(1, 0)
            conn.execute(
                "INSERT INTO ledger_meta VALUES (1, 1, 0, 1)"
            )
            conn.execute(
                "INSERT INTO distill_epochs VALUES (1, 0, 'legacy-b1', 'committed', 1, ?, ?, ?, ?, 0.0)",
                (json.dumps(asdict(acc)), json.dumps(weights.to_dict()), acc.state_digest, "wd"),
            )
            for d in deltas:
                conn.execute(
                    "INSERT INTO pit_commits (epoch_id, cellar_row_id, pit_code, ferment_day, sample_seq, delta_json, retracted) "
                    "VALUES (1, ?, ?, ?, ?, ?, 0)",
                    (d.cellar_row_id, d.pit_code, d.ferment_day, d.sample_seq, json.dumps(asdict(d))),
                )
            conn.commit(); conn.close()

            db = DistillCkptDbService(db_file)
            try:
                self.assertEqual(len(db.list_active_canonical_keys()), 2)
                cols = {r["name"] for r in db._conn.execute("PRAGMA table_info(pit_commits)").fetchall()}
                self.assertIn("active", cols)
                self.assertIn("retract_request_key", cols)
                # Lookup indexes backing indexed dedupe are present.
                idx = {
                    str(r["name"]) for r in db._conn.execute(
                        "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'pit_commits'"
                    ).fetchall()
                }
                self.assertIn("idx_pit_commits_key", idx)
                self.assertIn("idx_pit_commits_epoch", idx)
            finally:
                db.close()


    def test_large_batch_mirror_lookup_still_dedupes(self) -> None:
        # Large enough to exercise the in-memory active-key mirror over many rows.
        n = 525
        db = DistillCkptDbService(":memory:")
        try:
            first_batch = [
                PitReading("ROW-A", f"PIT-{i:05d}", 20, 50_000 + i, 3.0, 0.5, 30.0, 57.0)
                for i in range(n)
            ]
            c1, _ = self._commit(db, "big-b1", first_batch, 0)
            self.assertEqual(c1.accumulator.active_count, n)
            # Retransmit a spread of the same keys inside another large batch.
            retransmit = [
                PitReading("ROW-A", f"PIT-{i:05d}", 20, 50_000 + i, 3.0, 0.5, 30.0, 57.0)
                for i in range(0, n, 7)
            ]
            fresh = [
                PitReading("ROW-B", f"PIT-{i:05d}", 20, 70_000 + i, 3.0, 0.5, 30.0, 57.0)
                for i in range(50)
            ]
            c2, _ = self._commit(db, "big-b2", retransmit + fresh, c1.epoch_id, base_acc=c1.accumulator)
            self.assertEqual(c2.accumulator.active_count, n + 50)
            self.assertEqual(len(db.list_active_canonical_keys()), n + 50)
            active_rows = db._conn.execute("SELECT COUNT(*) AS n FROM pit_commits WHERE active = 1").fetchone()
            self.assertEqual(int(active_rows["n"]), n + 50)
            # Cache invalidation keeps the mirror honest after retraction.
            target = retransmit[0]
            db.retract_pit_commit(target.cellar_row_id, target.pit_code, target.ferment_day,
                                  target.sample_seq, "big-ret")
            self.assertNotIn(
                (target.cellar_row_id, target.pit_code, target.ferment_day, target.sample_seq),
                db.list_active_canonical_keys(),
            )
        finally:
            db.close()


    def test_repeated_rollback_and_retract_cycles_stay_consistent(self) -> None:
        db = DistillCkptDbService(":memory:")
        try:
            c1, _ = self._commit(db, "b1", [_reading(1), _reading(2)], 0)
            key = ("ROW-A", "PIT-01", 20, 1)
            db.retract_pit_commit(*key, "ret")
            db.rollback_to_epoch(c1.epoch_id)
            # First re-apply revives the rolled-back retraction checkpoint.
            re1 = db.retract_pit_commit(*key, "ret")
            self.assertFalse(re1.already_retracted)
            self.assertEqual(re1.updated_accumulator.active_count, 1)
            # Rolling back again restores the sample, and a third cycle works.
            db.rollback_to_epoch(c1.epoch_id)
            self.assertIn(key, db.list_active_canonical_keys())
            re2 = db.retract_pit_commit(*key, "ret")
            self.assertFalse(re2.already_retracted)
            self.assertEqual(re2.updated_accumulator.active_count, 1)
            re3 = db.retract_pit_commit(*key, "ret")
            self.assertTrue(re3.already_retracted)
            self.assertEqual(re3.updated_accumulator.active_count, 1)
            # The single pit row flags end in the retracted state, no duplicate rows.
            n = db._conn.execute(
                "SELECT COUNT(*) AS n FROM pit_commits WHERE cellar_row_id = 'ROW-A' AND sample_seq = 1"
            ).fetchone()
            self.assertEqual(int(n["n"]), 1)
        finally:
            db.close()


if __name__ == "__main__":
    unittest.main()
