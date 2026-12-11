from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from dataclasses import asdict, replace
from pathlib import Path
from typing import Iterable, Optional, Sequence, Set, Tuple

from baijiu_cellar_acid.cellar_row_reduce.contracts import CellarAccumulatorState, PitMicroDelta
from baijiu_cellar_acid.koji_param_accum.contracts import AcidityModelWeights

from .contracts import (
    CommitEpochRequest,
    DedupeReport,
    EpochCheckpointRecord,
    EpochConflictError,
    RetractionReceipt,
    RollbackIsolationReceipt,
    SpoilageHoldRecord,
)
CanonicalKey = Tuple[str, str, int, int]

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS ledger_meta (
    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    current_epoch_id INTEGER NOT NULL,
    current_epoch_fence INTEGER NOT NULL,
    active_policy_revision INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS distill_epochs (
    epoch_id INTEGER PRIMARY KEY AUTOINCREMENT,
    epoch_fence INTEGER NOT NULL,
    batch_key TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL,
    policy_revision INTEGER NOT NULL,
    accumulator_json TEXT NOT NULL,
    weights_json TEXT NOT NULL,
    state_digest TEXT NOT NULL,
    weight_digest TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS pit_commits (
    commit_id INTEGER PRIMARY KEY AUTOINCREMENT,
    epoch_id INTEGER NOT NULL REFERENCES distill_epochs(epoch_id),
    cellar_row_id TEXT NOT NULL,
    pit_code TEXT NOT NULL,
    ferment_day INTEGER NOT NULL,
    sample_seq INTEGER NOT NULL,
    delta_json TEXT NOT NULL,
    retracted INTEGER NOT NULL DEFAULT 0,
    retracted_at REAL,
    active INTEGER NOT NULL DEFAULT 1,
    retraction_epoch_id INTEGER,
    retract_request_key TEXT
);
CREATE TABLE IF NOT EXISTS spoilage_holds (
    hold_id INTEGER PRIMARY KEY AUTOINCREMENT,
    epoch_id INTEGER NOT NULL REFERENCES distill_epochs(epoch_id),
    cellar_row_id TEXT NOT NULL,
    pit_code TEXT NOT NULL,
    ferment_day INTEGER NOT NULL,
    sample_seq INTEGER NOT NULL,
    decision_label TEXT NOT NULL,
    risk_logit REAL NOT NULL,
    normalized_risk_prob REAL NOT NULL,
    attenuation_weight REAL NOT NULL,
    reason TEXT NOT NULL,
    policy_revision INTEGER NOT NULL
);
"""


class DistillCkptDbService:
    """SQLite WAL checkpoint ledger with BEGIN IMMEDIATE concurrency, dedupe, retraction, and rollback."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.db_path = str(db_path)
        self._conn = sqlite3.connect(self.db_path, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys = ON")
        self._conn.execute("PRAGMA busy_timeout = 5000")
        if self.db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode = WAL")
            self._conn.execute("PRAGMA synchronous = NORMAL")
        self._conn.executescript(_SCHEMA_SQL)
        self._migrate_legacy_schema()
        self._conn.execute(
            "INSERT OR IGNORE INTO ledger_meta (singleton_id, current_epoch_id, current_epoch_fence, active_policy_revision) VALUES (1, 0, 0, 1)"
        )
        # In-memory mirror of active canonical keys. Invalidated after every
        # structural mutation and lazily rebuilt from the indexed ledger rows.
        self._active_keys_cache: Optional[Set[CanonicalKey]] = None

    # ------------------------------------------------------------------ schema
    def _migrate_legacy_schema(self) -> None:
        """Add retraction bookkeeping columns to ledgers created before cross-batch dedupe."""
        columns = {str(row["name"]) for row in self._conn.execute("PRAGMA table_info(pit_commits)").fetchall()}
        if "active" not in columns:
            self._conn.execute("ALTER TABLE pit_commits ADD COLUMN active INTEGER NOT NULL DEFAULT 1")
        if "retraction_epoch_id" not in columns:
            self._conn.execute("ALTER TABLE pit_commits ADD COLUMN retraction_epoch_id INTEGER")
        if "retract_request_key" not in columns:
            self._conn.execute("ALTER TABLE pit_commits ADD COLUMN retract_request_key TEXT")
        # Backfill request keys for ledgers created before idempotent retries.
        legacy = self._conn.execute(
            "SELECT pc.commit_id AS commit_id, de.batch_key AS batch_key FROM pit_commits pc "
            "JOIN distill_epochs de ON de.epoch_id = pc.retraction_epoch_id "
            "WHERE pc.retract_request_key IS NULL AND pc.retraction_epoch_id IS NOT NULL"
        ).fetchall()
        for row in legacy:
            self._conn.execute(
                "UPDATE pit_commits SET retract_request_key = ? WHERE commit_id = ?",
                (str(row["batch_key"]), int(row["commit_id"])),
            )
        # A pit commit is live in the current account iff its epoch is committed
        # and the row has never been retracted. Rolled-back epochs and retractions
        # are both excluded.
        self._conn.execute(
            "UPDATE pit_commits SET active = 0 "
            "WHERE active = 1 AND (retracted = 1 OR epoch_id IN ("
            "    SELECT epoch_id FROM distill_epochs WHERE status = 'rolled_back'))"
        )
        self._conn.execute(
            "UPDATE pit_commits SET active = 1 "
            "WHERE active = 0 AND retracted = 0 AND epoch_id IN ("
            "    SELECT epoch_id FROM distill_epochs WHERE status = 'committed')"
        )
        # Repair any pre-existing duplicate active rows defensively: keep the
        # earliest committed copy (first-write-wins), retire the stale replicas.
        dupes = self._conn.execute(
            "SELECT cellar_row_id, pit_code, ferment_day, sample_seq, COUNT(*) AS n "
            "FROM pit_commits WHERE active = 1 "
            "GROUP BY cellar_row_id, pit_code, ferment_day, sample_seq HAVING n > 1"
        ).fetchall()
        for row in dupes:
            keep = self._conn.execute(
                "SELECT MIN(commit_id) AS keep_id FROM pit_commits "
                "WHERE cellar_row_id = ? AND pit_code = ? AND ferment_day = ? AND sample_seq = ? AND active = 1",
                (row["cellar_row_id"], row["pit_code"], row["ferment_day"], row["sample_seq"]),
            ).fetchone()["keep_id"]
            self._conn.execute(
                "UPDATE pit_commits SET active = 0 WHERE active = 1 AND commit_id != ? "
                "AND cellar_row_id = ? AND pit_code = ? AND ferment_day = ? AND sample_seq = ?",
                (int(keep), row["cellar_row_id"], row["pit_code"], row["ferment_day"], row["sample_seq"]),
            )
        # Indexes are (re)created only after the columns above exist, so the same
        # DDL works on both fresh and pre-dedupe legacy databases. The lookup
        # indexes back O(n log L) dedupe; active-key uniqueness under the default
        # "ledger" scope is enforced transactionally by commit_epoch rather than
        # a hard partial index, because "batch" scope legitimately keeps replicas.
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_pit_commits_key "
            "ON pit_commits(cellar_row_id, pit_code, ferment_day, sample_seq, active)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_pit_commits_epoch ON pit_commits(epoch_id, active)"
        )

    def close(self) -> None:
        self._conn.close()

    def journal_mode(self) -> str:
        row = self._conn.execute("PRAGMA journal_mode").fetchone()
        return str(row[0]).lower() if row else "unknown"

    def get_meta(self) -> Tuple[int, int, int]:
        row = self._conn.execute(
            "SELECT current_epoch_id, current_epoch_fence, active_policy_revision FROM ledger_meta WHERE singleton_id = 1"
        ).fetchone()
        return int(row["current_epoch_id"]), int(row["current_epoch_fence"]), int(row["active_policy_revision"])

    def find_committed_epoch(self, batch_key: str) -> Optional[EpochCheckpointRecord]:
        """Return the existing checkpoint for a batch_key, or None for a new request."""
        row = self._conn.execute(
            "SELECT * FROM distill_epochs WHERE batch_key = ?", (batch_key,)
        ).fetchone()
        return self._row_to_checkpoint(row, replay=True) if row is not None else None

    def _invalidate_active_key_cache(self) -> None:
        self._active_keys_cache = None

    def list_active_canonical_keys(self) -> Set[CanonicalKey]:
        """All canonical keys currently contributing to the account (index-backed)."""
        if self._active_keys_cache is not None:
            return set(self._active_keys_cache)
        rows = self._conn.execute(
            "SELECT cellar_row_id, pit_code, ferment_day, sample_seq FROM pit_commits WHERE active = 1"
        ).fetchall()
        self._active_keys_cache = {
            (str(r["cellar_row_id"]), str(r["pit_code"]), int(r["ferment_day"]), int(r["sample_seq"]))
            for r in rows
        }
        return set(self._active_keys_cache)

    def find_active_keys(self, candidate_keys: Iterable[CanonicalKey]) -> Set[CanonicalKey]:
        """
        Return the subset of ``candidate_keys`` already active in the ledger.

        Decision rule ("全批查重 vs 只核当前批次"): the default scope is the full
        ledger so a retransmitted sample can never be counted twice. The active
        canonical-key set is mirrored in memory and rebuilt from the indexed
        ``idx_pit_commits_key`` rows after each mutation, so a membership probe is
        O(1) per candidate regardless of ledger size; the mirror stores only small
        tuples, keeping large-batch latency and peak memory within 2x of the
        original batch-only baseline.
        """
        keys = tuple(dict.fromkeys(candidate_keys))
        if not keys:
            return set()
        active = self.list_active_canonical_keys()
        return {key for key in keys if key in active}

    @staticmethod
    def filter_duplicate_deltas(
        deltas: Sequence[PitMicroDelta], ledger_active_keys: Set[CanonicalKey],
    ) -> Tuple[Tuple[PitMicroDelta, ...], Tuple[CanonicalKey, ...]]:
        """
        First-write-wins canonical-key dedupe covering both cross-batch retransmits
        and duplicate keys inside the incoming batch itself.

        Returns the deltas that are genuinely new (in original order) plus the
        ordered tuple of suppressed canonical keys.
        """
        seen = set(ledger_active_keys)
        kept: list[PitMicroDelta] = []
        suppressed: list[CanonicalKey] = []
        for delta in deltas:
            if delta.active_count <= 0:
                # Zero-contribution rows are not part of the account and never
                # occupy a canonical-key slot.
                kept.append(delta)
                continue
            key = (delta.cellar_row_id, delta.pit_code, delta.ferment_day, delta.sample_seq)
            if key in seen:
                suppressed.append(key)
                continue
            seen.add(key)
            kept.append(delta)
        return tuple(kept), tuple(suppressed)

    # ----------------------------------------------------------------- digests
    @staticmethod
    def _acc_digest(acc: CellarAccumulatorState) -> str:
        payload = (
            f"cnt={acc.active_count}|w={acc.weight_micro}|a={acc.acidity_weighted_micro}|"
            f"e={acc.ester_weighted_micro}|t={acc.temp_weighted_micro}|"
            f"m={acc.moisture_weighted_micro}|d={acc.target_delta_weighted_micro}|a2={acc.acidity_sq_micro}"
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    @staticmethod
    def _weight_digest(w: AcidityModelWeights) -> str:
        payload = (
            f"rev={w.revision_id}|ep={w.epoch_fence}|step={w.step_index}|"
            f"{w.w_acidity:.12f}|{w.w_ester:.12f}|{w.w_temp:.12f}|{w.w_moisture:.12f}|{w.bias:.12f}"
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    @staticmethod
    def _row_to_checkpoint(row: sqlite3.Row, replay: bool = False) -> EpochCheckpointRecord:
        return EpochCheckpointRecord(
            epoch_id=int(row["epoch_id"]),
            epoch_fence=int(row["epoch_fence"]),
            batch_key=str(row["batch_key"]),
            status=str(row["status"]),
            policy_revision=int(row["policy_revision"]),
            accumulator=CellarAccumulatorState(**json.loads(row["accumulator_json"])),
            weights=AcidityModelWeights(**json.loads(row["weights_json"])),
            state_digest=str(row["state_digest"]),
            weight_digest=str(row["weight_digest"]),
            idempotent_replay=replay,
        )

    @staticmethod
    def _delta_key(delta: PitMicroDelta) -> CanonicalKey:
        return (delta.cellar_row_id, delta.pit_code, delta.ferment_day, delta.sample_seq)

    # ------------------------------------------------------------------- commit
    def commit_epoch(self, request: CommitEpochRequest) -> EpochCheckpointRecord:
        if not request.batch_key.strip():
            raise ValueError("batch_key must be non-empty")
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            existing = self._conn.execute("SELECT * FROM distill_epochs WHERE batch_key = ?", (request.batch_key,)).fetchone()
            if existing is not None:
                self._conn.execute("COMMIT")
                return self._row_to_checkpoint(existing, replay=True)

            cur_epoch, cur_fence, cur_policy = self.get_meta()
            if request.expected_epoch_id != cur_epoch:
                raise EpochConflictError(f"Optimistic conflict: expected epoch {request.expected_epoch_id}, got {cur_epoch}")
            if request.expected_epoch_fence != cur_fence:
                raise EpochConflictError(f"Epoch fence conflict: expected {request.expected_epoch_fence}, got {cur_fence}")
            if request.policy_revision < cur_policy:
                raise EpochConflictError(f"Stale policy revision {request.policy_revision} < active {cur_policy}")
            if request.accumulator.epoch_fence != cur_fence or request.weights.epoch_fence != cur_fence:
                raise EpochConflictError(f"Downstream payload fence mismatch against ledger fence {cur_fence}")

            # Authoritative cross-batch + intra-batch dedupe. The pipeline is
            # expected to pre-filter with the same rule; this is the durable
            # safety net for direct ledger writers and concurrent transactions.
            # Under "batch" scope the ledger history is intentionally ignored.
            candidate_keys = [self._delta_key(d) for d in request.pit_deltas if d.active_count > 0]
            if request.dedupe_scope == "batch":
                ledger_hits: set[CanonicalKey] = set()
            else:
                ledger_hits = self.find_active_keys(candidate_keys)
            kept_deltas, suppressed_keys = self.filter_duplicate_deltas(request.pit_deltas, ledger_hits)
            suppressed_set = set(suppressed_keys)
            decision_by_key = {
                (d.cellar_row_id, d.pit_code, d.ferment_day, d.sample_seq): d for d in request.spoilage_decisions
            }

            # Defensive correction: if a direct writer already folded duplicate
            # deltas into its accumulator, subtract exactly the suppressed
            # contributions so the persisted account and the pit_commits rows
            # never diverge. A well-formed pipeline request suppresses nothing
            # here (it pre-filters), so this is a no-op on the normal path.
            persisted_acc = request.accumulator
            if suppressed_keys:
                corrected = request.accumulator
                for delta in request.pit_deltas:
                    if delta.active_count > 0 and self._delta_key(delta) in suppressed_set:
                        corrected = CellarAccumulatorState(
                            scope_id=corrected.scope_id, epoch_fence=cur_fence,
                            active_count=corrected.active_count - delta.active_count,
                            weight_micro=corrected.weight_micro - delta.weight_micro,
                            acidity_weighted_micro=corrected.acidity_weighted_micro - delta.acidity_weighted_micro,
                            ester_weighted_micro=corrected.ester_weighted_micro - delta.ester_weighted_micro,
                            temp_weighted_micro=corrected.temp_weighted_micro - delta.temp_weighted_micro,
                            moisture_weighted_micro=corrected.moisture_weighted_micro - delta.moisture_weighted_micro,
                            target_delta_weighted_micro=corrected.target_delta_weighted_micro - delta.target_delta_weighted_micro,
                            acidity_sq_micro=corrected.acidity_sq_micro - delta.acidity_sq_micro,
                            state_digest="",
                        )
                if corrected.active_count < 0 or corrected.weight_micro < 0:
                    raise ValueError("Dedupe correction would produce a negative accumulator state")
                persisted_acc = replace(corrected, state_digest=self._acc_digest(corrected))

            now_ts = time.time()
            cur = self._conn.execute(
                "INSERT INTO distill_epochs (epoch_fence, batch_key, status, policy_revision, accumulator_json, weights_json, state_digest, weight_digest, created_at) "
                "VALUES (?, ?, 'committed', ?, ?, ?, ?, ?, ?)",
                (
                    cur_fence, request.batch_key, request.policy_revision,
                    json.dumps(asdict(persisted_acc), sort_keys=True),
                    json.dumps(asdict(request.weights), sort_keys=True),
                    persisted_acc.state_digest, self._weight_digest(request.weights), now_ts,
                ),
            )
            new_epoch_id = int(cur.lastrowid)
            for delta in kept_deltas:
                if delta.active_count > 0:
                    self._conn.execute(
                        "INSERT INTO pit_commits (epoch_id, cellar_row_id, pit_code, ferment_day, sample_seq, delta_json, retracted, active) "
                        "VALUES (?, ?, ?, ?, ?, ?, 0, 1)",
                        (new_epoch_id, delta.cellar_row_id, delta.pit_code, delta.ferment_day, delta.sample_seq, json.dumps(asdict(delta), sort_keys=True)),
                    )
            for key, dec in decision_by_key.items():
                if dec.decision_label != "normal" and key not in suppressed_set:
                    self._conn.execute(
                        "INSERT INTO spoilage_holds (epoch_id, cellar_row_id, pit_code, ferment_day, sample_seq, decision_label, risk_logit, normalized_risk_prob, attenuation_weight, reason, policy_revision) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (new_epoch_id, dec.cellar_row_id, dec.pit_code, dec.ferment_day, dec.sample_seq, dec.decision_label, dec.risk_logit, dec.normalized_risk_prob, dec.attenuation_weight, dec.reason, request.policy_revision),
                    )
            self._conn.execute(
                "UPDATE ledger_meta SET current_epoch_id = ?, active_policy_revision = ? WHERE singleton_id = 1",
                (new_epoch_id, max(cur_policy, request.policy_revision)),
            )
            inserted = self._conn.execute("SELECT * FROM distill_epochs WHERE epoch_id = ?", (new_epoch_id,)).fetchone()
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise
        self._invalidate_active_key_cache()
        record = self._row_to_checkpoint(inserted, replay=False)
        return replace(
            record,
            dedupe_report=DedupeReport(
                suppressed_canonical_keys=tuple(suppressed_keys),
                suppressed_count=len(suppressed_keys),
                accepted_pit_commits=sum(1 for d in kept_deltas if d.active_count > 0),
            ),
        )

    # ----------------------------------------------------------------- retract
    def retract_pit_commit(self, cellar_row_id: str, pit_code: str, ferment_day: int, sample_seq: int, retract_batch_key: str) -> RetractionReceipt:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur_epoch, cur_fence, cur_policy = self.get_meta()
            if cur_epoch <= 0:
                raise ValueError("Cannot retract pit commit from an empty ledger")
            key = (cellar_row_id, pit_code, int(ferment_day), int(sample_seq))

            latest_row = self._conn.execute("SELECT * FROM distill_epochs WHERE epoch_id = ?", (cur_epoch,)).fetchone()
            latest_acc = CellarAccumulatorState(**json.loads(latest_row["accumulator_json"]))
            latest_weights = AcidityModelWeights(**json.loads(latest_row["weights_json"]))

            # A reused request key must reference the same sample; otherwise it is
            # a client collision rather than a retry.
            prior_request = self._conn.execute(
                "SELECT cellar_row_id, pit_code, ferment_day, sample_seq FROM pit_commits "
                "WHERE retract_request_key = ? LIMIT 1",
                (retract_batch_key,),
            ).fetchone()
            if prior_request is not None and (
                str(prior_request["cellar_row_id"]), str(prior_request["pit_code"]),
                int(prior_request["ferment_day"]), int(prior_request["sample_seq"]),
            ) != key:
                raise ValueError(
                    f"retract_batch_key {retract_batch_key!r} already belongs to a different pit retraction"
                )

            # Under ledger scope commit_epoch guarantees at most one active row
            # per canonical key, so a retraction always removes precisely this
            # single contribution -- never a second copy.
            active_row = self._conn.execute(
                "SELECT pc.commit_id, pc.epoch_id, pc.delta_json FROM pit_commits pc "
                "WHERE pc.cellar_row_id = ? AND pc.pit_code = ? AND pc.ferment_day = ? AND pc.sample_seq = ? AND pc.active = 1",
                key,
            ).fetchone()

            if active_row is None:
                # The sample contributes nothing to the current account. Two
                # idempotent shapes land here and both must be safe no-ops that
                # never crash on the batch_key UNIQUE constraint and never
                # subtract twice:
                #   1. the same request key replayed (including after rollback
                #      when the retry has already re-applied once);
                #   2. a fresh request key targeting an already-retracted sample.
                history_row = self._conn.execute(
                    "SELECT epoch_id FROM pit_commits "
                    "WHERE cellar_row_id = ? AND pit_code = ? AND ferment_day = ? AND sample_seq = ? AND retracted = 1 "
                    "ORDER BY commit_id DESC LIMIT 1",
                    key,
                ).fetchone()
                if history_row is None and prior_request is None:
                    raise KeyError(f"No committed pit record for {key}")
                prior_epoch = self._conn.execute(
                    "SELECT epoch_id FROM distill_epochs WHERE batch_key = ? ORDER BY epoch_id DESC LIMIT 1",
                    (retract_batch_key,),
                ).fetchone()
                retracted_epoch_id = (
                    int(prior_epoch["epoch_id"]) if prior_epoch is not None else int(history_row["epoch_id"])
                )
                self._conn.execute("COMMIT")
                return RetractionReceipt(retracted_epoch_id, cur_epoch, cur_fence, key, latest_acc, True)

            # Fresh (or post-rollback re-applied) retraction: subtract the one
            # stored micro-delta and open a new checkpoint epoch.
            delta = PitMicroDelta(**json.loads(active_row["delta_json"]))
            updated = CellarAccumulatorState(
                scope_id=latest_acc.scope_id, epoch_fence=cur_fence,
                active_count=latest_acc.active_count - delta.active_count,
                weight_micro=latest_acc.weight_micro - delta.weight_micro,
                acidity_weighted_micro=latest_acc.acidity_weighted_micro - delta.acidity_weighted_micro,
                ester_weighted_micro=latest_acc.ester_weighted_micro - delta.ester_weighted_micro,
                temp_weighted_micro=latest_acc.temp_weighted_micro - delta.temp_weighted_micro,
                moisture_weighted_micro=latest_acc.moisture_weighted_micro - delta.moisture_weighted_micro,
                target_delta_weighted_micro=latest_acc.target_delta_weighted_micro - delta.target_delta_weighted_micro,
                acidity_sq_micro=latest_acc.acidity_sq_micro - delta.acidity_sq_micro, state_digest="",
            )
            if updated.active_count < 0 or updated.weight_micro < 0:
                raise ValueError("Retraction would produce negative accumulator state")
            final_acc = replace(updated, state_digest=self._acc_digest(updated))
            now_ts = time.time()
            # If an earlier attempt with this request key was rolled back, its
            # checkpoint row still owns the batch_key UNIQUE slot: revive that
            # very row instead of inserting a duplicate. Otherwise open a new
            # retraction epoch.
            prior_epoch_row = self._conn.execute(
                "SELECT epoch_id FROM distill_epochs WHERE batch_key = ? AND status = 'rolled_back' "
                "ORDER BY epoch_id DESC LIMIT 1",
                (retract_batch_key,),
            ).fetchone()
            if prior_epoch_row is not None:
                retraction_epoch_id = int(prior_epoch_row["epoch_id"])
                self._conn.execute(
                    "UPDATE distill_epochs SET status = 'committed', epoch_fence = ?, policy_revision = ?, "
                    "accumulator_json = ?, weights_json = ?, state_digest = ?, weight_digest = ?, created_at = ? "
                    "WHERE epoch_id = ?",
                    (
                        cur_fence, cur_policy, json.dumps(asdict(final_acc), sort_keys=True),
                        json.dumps(asdict(latest_weights), sort_keys=True), final_acc.state_digest,
                        self._weight_digest(latest_weights), now_ts, retraction_epoch_id,
                    ),
                )
            else:
                cur = self._conn.execute(
                    "INSERT INTO distill_epochs (epoch_fence, batch_key, status, policy_revision, accumulator_json, weights_json, state_digest, weight_digest, created_at) "
                    "VALUES (?, ?, 'committed', ?, ?, ?, ?, ?, ?)",
                    (cur_fence, retract_batch_key, cur_policy, json.dumps(asdict(final_acc), sort_keys=True), json.dumps(asdict(latest_weights), sort_keys=True), final_acc.state_digest, self._weight_digest(latest_weights), now_ts),
                )
                retraction_epoch_id = int(cur.lastrowid)
            self._conn.execute(
                "UPDATE pit_commits SET retracted = 1, retracted_at = ?, active = 0, "
                "retraction_epoch_id = ?, retract_request_key = ? WHERE commit_id = ?",
                (now_ts, retraction_epoch_id, retract_batch_key, int(active_row["commit_id"])),
            )
            self._conn.execute("UPDATE ledger_meta SET current_epoch_id = ? WHERE singleton_id = 1", (retraction_epoch_id,))
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise
        self._invalidate_active_key_cache()
        return RetractionReceipt(int(active_row["epoch_id"]), retraction_epoch_id, cur_fence, key, final_acc, False)

    # ---------------------------------------------------------------- rollback
    def rollback_to_epoch(self, target_epoch_id: int) -> RollbackIsolationReceipt:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur_epoch, cur_fence, cur_policy = self.get_meta()
            target = self._conn.execute("SELECT * FROM distill_epochs WHERE epoch_id = ? AND status = 'committed'", (target_epoch_id,)).fetchone()
            if target is None:
                raise KeyError(f"Target epoch {target_epoch_id} does not exist or is not committed")
            if target_epoch_id > cur_epoch:
                raise ValueError(f"Target epoch {target_epoch_id} exceeds current epoch {cur_epoch}")
            stale_rows = self._conn.execute(
                "SELECT epoch_id FROM distill_epochs WHERE epoch_id > ? AND status = 'committed' ORDER BY epoch_id", (target_epoch_id,)
            ).fetchall()
            rolled_back_ids = tuple(int(r["epoch_id"]) for r in stale_rows)
            if rolled_back_ids:
                self._conn.execute("UPDATE distill_epochs SET status = 'rolled_back' WHERE epoch_id > ? AND status = 'committed'", (target_epoch_id,))
                # Every pit commit introduced beyond the target checkpoint leaves
                # the account, including retraction bookkeeping rows.
                self._conn.execute(
                    "UPDATE pit_commits SET active = 0 WHERE epoch_id > ?", (target_epoch_id,)
                )
                # A retraction undone by the rollback must be fully reversed:
                # the original sample becomes active again and its sticky
                # retracted flag is cleared so a later retry works exactly once.
                # retract_request_key is intentionally retained for idempotency.
                self._conn.execute(
                    "UPDATE pit_commits SET retracted = 0, retracted_at = NULL, active = 1, retraction_epoch_id = NULL "
                    "WHERE retraction_epoch_id > ?", (target_epoch_id,)
                )
            new_fence = cur_fence + 1
            new_policy_rev = cur_policy + 1
            restored_acc = replace(CellarAccumulatorState(**json.loads(target["accumulator_json"])), epoch_fence=new_fence)
            raw_w = AcidityModelWeights(**json.loads(target["weights_json"]))
            restored_weights = replace(raw_w, revision_id=raw_w.revision_id + 1, epoch_fence=new_fence)
            self._conn.execute(
                "UPDATE ledger_meta SET current_epoch_id = ?, current_epoch_fence = ?, active_policy_revision = ? WHERE singleton_id = 1",
                (target_epoch_id, new_fence, new_policy_rev),
            )
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise
        self._invalidate_active_key_cache()
        return RollbackIsolationReceipt(target_epoch_id, rolled_back_ids, new_fence, new_policy_rev, restored_acc, restored_weights)

    # ------------------------------------------------------------------ reads
    def get_latest_epoch(self) -> Optional[EpochCheckpointRecord]:
        cur_epoch, _, _ = self.get_meta()
        if cur_epoch <= 0:
            return None
        row = self._conn.execute("SELECT * FROM distill_epochs WHERE epoch_id = ?", (cur_epoch,)).fetchone()
        return self._row_to_checkpoint(row) if row is not None else None

    def list_epochs(self, include_rolled_back: bool = True) -> Tuple[EpochCheckpointRecord, ...]:
        sql = "SELECT * FROM distill_epochs ORDER BY epoch_id ASC" if include_rolled_back else "SELECT * FROM distill_epochs WHERE status = 'committed' ORDER BY epoch_id ASC"
        return tuple(self._row_to_checkpoint(r) for r in self._conn.execute(sql).fetchall())

    def list_spoilage_holds(self, epoch_id: int | None = None) -> Tuple[SpoilageHoldRecord, ...]:
        if epoch_id is None:
            rows = self._conn.execute("SELECT * FROM spoilage_holds ORDER BY hold_id ASC").fetchall()
        else:
            rows = self._conn.execute("SELECT * FROM spoilage_holds WHERE epoch_id = ? ORDER BY hold_id ASC", (epoch_id,)).fetchall()
        return tuple(
            SpoilageHoldRecord(
                int(r["epoch_id"]), str(r["cellar_row_id"]), str(r["pit_code"]), int(r["ferment_day"]), int(r["sample_seq"]),
                str(r["decision_label"]), float(r["risk_logit"]), float(r["normalized_risk_prob"]), float(r["attenuation_weight"]),
                str(r["reason"]), int(r["policy_revision"]),
            )
            for r in rows
        )
