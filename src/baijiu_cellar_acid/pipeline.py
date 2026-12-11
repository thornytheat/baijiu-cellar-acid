from __future__ import annotations

import json
import threading
import time
import tracemalloc
from dataclasses import asdict
from pathlib import Path
from typing import Any, Dict, List, Mapping, Sequence, Union

from .cellar_row_reduce import CellarAccumulatorState, CellarRowReduceService
from .distill_ckpt_db import CommitEpochRequest, DistillCkptDbService, EpochCheckpointRecord
from .ester_acid_align import EsterAcidAlignService
from .ferment_parity import FermentParityService
from .koji_param_accum import AcidityModelWeights, KojiParamAccumService
from .pit_mash_ingest import IngestPolicy, PitMashIngestService, PitReading
from .spoilage_gate import SpoilageGateService, SpoilagePolicy


class CellarFermentPipeline:
    """Coordinated end-to-end mud-pit acidity aggregation, alignment, and WAL checkpoint pipeline."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._lock = threading.RLock()
        self.ingest_svc = PitMashIngestService()
        self.align_svc = EsterAcidAlignService()
        self.reduce_svc = CellarRowReduceService()
        self.optim_svc = KojiParamAccumService()
        self.spoilage_svc = SpoilageGateService(SpoilagePolicy(policy_revision=1, epoch_fence=0))
        self.db_svc = DistillCkptDbService(db_path=db_path)
        self.parity_svc = FermentParityService()

        latest = self.db_svc.get_latest_epoch()
        cur_epoch, cur_fence, cur_policy = self.db_svc.get_meta()
        self._accumulator: CellarAccumulatorState = (
            latest.accumulator if latest is not None else self.reduce_svc.empty_accumulator("global", cur_fence)
        )
        self._weights: AcidityModelWeights = (
            latest.weights if latest is not None else self.optim_svc.initial_weights(1, cur_fence)
        )
        self.spoilage_svc.upgrade_policy(SpoilagePolicy(policy_revision=cur_policy, epoch_fence=cur_fence))
        self._current_epoch_id = cur_epoch

    def close(self) -> None:
        self.db_svc.close()

    def commit_cellar_batch(
        self, batch_key: str, raw_readings: Sequence[Union[PitReading, Mapping[str, Any]]],
        cutoff_day: int = 35, micro_batch_size: int = 8,
        expected_epoch_id: int | None = None, policy_revision: int | None = None,
        dedupe_scope: str = "ledger",
    ) -> Dict[str, Any]:
        with self._lock:
            cur_epoch, cur_fence, active_policy_rev = self.db_svc.get_meta()
            exp_epoch = cur_epoch if expected_epoch_id is None else int(expected_epoch_id)
            req_policy = active_policy_rev if policy_revision is None else int(policy_revision)
            if dedupe_scope not in ("ledger", "batch"):
                raise ValueError("dedupe_scope must be 'ledger' (full-history) or 'batch' (current batch only)")

            # Idempotent replay short-circuit: an identical batch_key returns the
            # stored checkpoint without re-running ingest, dedupe, reduction or the
            # gradient step, and never mutates the account or weights.
            existing = self.db_svc.find_committed_epoch(batch_key)
            if existing is not None:
                snap = self.reduce_svc.build_snapshot(existing.accumulator, {})
                return {
                    "epoch_id": existing.epoch_id, "epoch_fence": existing.epoch_fence,
                    "batch_key": existing.batch_key, "status": existing.status,
                    "idempotent_replay": True, "policy_revision": existing.policy_revision,
                    "active_count": existing.accumulator.active_count,
                    "dedupe_scope": dedupe_scope,
                    "dedupe_summary": {
                        "suppressed_count": 0, "suppressed_canonical_keys": [], "ledger_duplicate_count": 0,
                    },
                    "ingest_summary": asdict(self.ingest_svc.ingest(
                        raw_readings, IngestPolicy(cutoff_day=cutoff_day), slice_id=batch_key).summary),
                    "spoilage_summary": {
                        "attenuated_count": 0, "quarantined_count": 0,
                        "median_acidity": 0.0, "mad_acidity": 0.0,
                    },
                    "metrics": {
                        "mean_acidity": snap.mean_acidity, "mean_ester_ratio": snap.mean_ester_ratio,
                        "mean_mash_temp": snap.mean_mash_temp, "mean_moisture_pct": snap.mean_moisture_pct,
                        "mean_loss": 0.0, "was_clipped": False, "effective_lr": 0.0,
                    },
                    "weights": existing.weights.to_dict(),
                    "state_digest": existing.state_digest, "weight_digest": existing.weight_digest,
                }

            sliced = self.ingest_svc.ingest(raw_readings, IngestPolicy(cutoff_day=cutoff_day), slice_id=batch_key)

            # Canonical-key dedupe happens before alignment, reduction and gradient
            # accumulation so the account ledger and the model weights always see
            # exactly the same surviving samples.
            #   * "ledger": a retransmitted (cellar_row, pit, day, seq) sample is
            #     counted once across the whole ledger (correctness default);
            #   * "batch":  only the incoming batch is de-duplicated, which is the
            #     faster legacy mode but may leave stale replicas in the account.
            active_records = tuple(rec for rec in sliced.records if rec.is_effective)
            # "ledger" consults the indexed account so cross-batch retransmits are
            # caught; "batch" deliberately skips that lookup (faster) and only
            # de-duplicates inside the incoming batch.
            if dedupe_scope == "ledger":
                candidate_keys = tuple(rec.canonical_key for rec in active_records)
                ledger_hits = self.db_svc.find_active_keys(candidate_keys)
            else:
                ledger_hits = set()
            accepted_records: list = []
            suppressed_keys: list = []
            seen_keys: set = set(ledger_hits)
            for rec in active_records:
                key = rec.canonical_key
                if key in seen_keys:
                    suppressed_keys.append(key)
                    continue
                seen_keys.add(key)
                accepted_records.append(rec)
            accepted_set = {rec.canonical_key for rec in accepted_records}
            effective_records = tuple(
                rec for rec in sliced.records if (not rec.is_effective or rec.canonical_key in accepted_set)
            )

            aligned = self.align_svc.align_records(effective_records)
            spoilage = self.spoilage_svc.evaluate_batch(
                effective_records, aligned.features, policy=SpoilagePolicy(policy_revision=req_policy, epoch_fence=cur_fence)
            )
            deltas = tuple(
                self.reduce_svc.encode_record_delta(rec, spoilage.attenuation_map.get(rec.canonical_key, 1.0))
                for rec in accepted_records
            )
            next_acc = self._accumulator
            for delta in deltas:
                next_acc = self.reduce_svc.apply_delta(next_acc, delta)

            effective_features = tuple(f for f in aligned.features if f.is_effective and f.canonical_key in accepted_set)
            buf = self.optim_svc.empty_buffer(self._weights)
            step = max(1, int(micro_batch_size))
            for idx in range(0, len(effective_features), step):
                buf = self.optim_svc.accumulate_micro_batch(buf, self._weights, effective_features[idx : idx + step], spoilage.attenuation_map)
            step_receipt = self.optim_svc.finalize_step(self._weights, buf)

            ckpt = self.db_svc.commit_epoch(
                CommitEpochRequest(
                    batch_key, exp_epoch, cur_fence, req_policy, next_acc, step_receipt.weights,
                    deltas, spoilage.decisions, dedupe_scope,
                )
            )
            if not ckpt.idempotent_replay:
                self._accumulator = ckpt.accumulator
                self._weights = ckpt.weights
                self._current_epoch_id = ckpt.epoch_id

            snap = self.reduce_svc.build_snapshot(ckpt.accumulator, {})
            return {
                "epoch_id": ckpt.epoch_id, "epoch_fence": ckpt.epoch_fence, "batch_key": ckpt.batch_key,
                "status": ckpt.status, "idempotent_replay": ckpt.idempotent_replay,
                "policy_revision": ckpt.policy_revision, "active_count": ckpt.accumulator.active_count,
                "dedupe_scope": dedupe_scope,
                "dedupe_summary": {
                    "suppressed_count": len(suppressed_keys) if not ckpt.idempotent_replay else 0,
                    "suppressed_canonical_keys": [list(k) for k in suppressed_keys] if not ckpt.idempotent_replay else [],
                    "ledger_duplicate_count": len(ledger_hits & {rec.canonical_key for rec in active_records}),
                },
                "ingest_summary": asdict(sliced.summary),
                "spoilage_summary": {
                    "attenuated_count": spoilage.attenuated_count, "quarantined_count": spoilage.quarantined_count,
                    "median_acidity": spoilage.median_acidity, "mad_acidity": spoilage.mad_acidity,
                },
                "metrics": {
                    "mean_acidity": snap.mean_acidity, "mean_ester_ratio": snap.mean_ester_ratio,
                    "mean_mash_temp": snap.mean_mash_temp, "mean_moisture_pct": snap.mean_moisture_pct,
                    "mean_loss": step_receipt.mean_loss, "was_clipped": step_receipt.was_clipped,
                    "effective_lr": step_receipt.effective_lr,
                },
                "weights": ckpt.weights.to_dict(), "state_digest": ckpt.state_digest, "weight_digest": ckpt.weight_digest,
            }

    def list_epochs(self, include_rolled_back: bool = True) -> Dict[str, Any]:
        with self._lock:
            cur_epoch, cur_fence, cur_policy = self.db_svc.get_meta()
            epochs: Sequence[EpochCheckpointRecord] = self.db_svc.list_epochs(include_rolled_back)
            return {
                "current_epoch_id": cur_epoch, "current_epoch_fence": cur_fence,
                "active_policy_revision": cur_policy, "journal_mode": self.db_svc.journal_mode(),
                "epochs": [
                    {
                        "epoch_id": e.epoch_id, "epoch_fence": e.epoch_fence, "batch_key": e.batch_key,
                        "status": e.status, "policy_revision": e.policy_revision,
                        "active_count": e.accumulator.active_count, "state_digest": e.state_digest,
                        "weight_digest": e.weight_digest, "weights": e.weights.to_dict(),
                    }
                    for e in epochs
                ],
                "spoilage_holds_count": len(self.db_svc.list_spoilage_holds()),
            }

    def retract_pit(self, cellar_row_id: str, pit_code: str, ferment_day: int, sample_seq: int, retract_batch_key: str) -> Dict[str, Any]:
        with self._lock:
            receipt = self.db_svc.retract_pit_commit(cellar_row_id, pit_code, int(ferment_day), int(sample_seq), retract_batch_key)
            self.db_svc._invalidate_active_key_cache()
            self._accumulator = receipt.updated_accumulator
            self._current_epoch_id = receipt.new_epoch_id
            snap = self.reduce_svc.build_snapshot(receipt.updated_accumulator, {})
            return {
                "retracted_epoch_id": receipt.retracted_epoch_id, "new_epoch_id": receipt.new_epoch_id,
                "epoch_fence": receipt.epoch_fence, "pit_key": list(receipt.pit_key),
                "already_retracted": receipt.already_retracted,
                "active_count": receipt.updated_accumulator.active_count,
                "mean_acidity": snap.mean_acidity, "state_digest": receipt.updated_accumulator.state_digest,
            }

    def rollback_epoch(self, target_epoch_id: int) -> Dict[str, Any]:
        with self._lock:
            receipt = self.db_svc.rollback_to_epoch(int(target_epoch_id))
            self.db_svc._invalidate_active_key_cache()
            self._accumulator = receipt.restored_accumulator
            self._weights = receipt.restored_weights
            self._current_epoch_id = receipt.target_epoch_id
            self.spoilage_svc.upgrade_policy(
                SpoilagePolicy(policy_revision=receipt.new_policy_revision, epoch_fence=receipt.new_epoch_fence)
            )
            return {
                "target_epoch_id": receipt.target_epoch_id,
                "rolled_back_epoch_ids": list(receipt.rolled_back_epoch_ids),
                "new_epoch_fence": receipt.new_epoch_fence, "new_policy_revision": receipt.new_policy_revision,
                "restored_state_digest": receipt.restored_accumulator.state_digest,
                "restored_weights": receipt.restored_weights.to_dict(),
            }

    def load_sample_readings(self, sample_dir: Path | None = None) -> List[Dict[str, Any]]:
        base = sample_dir or (Path(__file__).resolve().parents[2] / "sample_data")
        loaded: List[Dict[str, Any]] = []
        if base.is_dir():
            for path in sorted(base.glob("*.json")):
                payload = json.loads(path.read_text(encoding="utf-8"))
                loaded.extend(payload if isinstance(payload, list) else payload.get("readings", []))
        return loaded or [r.to_dict() for r in self.parity_svc.generate_synthetic_readings(24)]

    def run_demo(self) -> Dict[str, Any]:
        sample_readings = self.load_sample_readings()
        commit_res = self.commit_cellar_batch("demo-cellar-epoch-1", sample_readings, cutoff_day=35, micro_batch_size=6)
        parsed = [self.ingest_svc.parse_reading(item) for item in sample_readings]
        parity = self.parity_svc.verify_parity_suite(parsed, cutoff_day=35, micro_batch_size=6)
        return {
            "service": "baijiu_cellar_acid",
            "demo_commit": commit_res,
            "parity_summary": parity.to_dict(),
            "ledger_state": self.list_epochs(),
        }

    def run_benchmark(self, items: int = 320, batches: int = 4) -> Dict[str, Any]:
        num_batches = max(1, int(batches))
        per_batch = max(4, max(16, int(items)) // num_batches)
        latencies_ms: List[float] = []
        was_tracing = tracemalloc.is_tracing()
        if not was_tracing:
            tracemalloc.start()
        tracemalloc.reset_peak()
        base_mem, _ = tracemalloc.get_traced_memory()
        bench_pipe = CellarFermentPipeline(":memory:")
        t0 = time.perf_counter()
        try:
            for b_idx in range(num_batches):
                readings = self.parity_svc.generate_synthetic_readings(per_batch, cutoff_day=40, seed=9816 + b_idx)
                bt0 = time.perf_counter()
                bench_pipe.commit_cellar_batch(f"bench-epoch-{b_idx}", readings, cutoff_day=40, micro_batch_size=16)
                latencies_ms.append((time.perf_counter() - bt0) * 1000.0)
        finally:
            bench_pipe.close()
        elapsed_s = max(1e-9, time.perf_counter() - t0)
        _, peak_mem = tracemalloc.get_traced_memory()
        if not was_tracing:
            tracemalloc.stop()
        sorted_lat = sorted(latencies_ms)
        processed = per_batch * num_batches
        mem_probe = self.parity_svc.probe_memory_scaling(small_n=80, large_n=320, cutoff_day=40)
        return {
            "items_processed": processed, "batches": num_batches,
            "elapsed_ms": round(elapsed_s * 1000.0, 3),
            "throughput_items_per_sec": round(processed / elapsed_s, 2),
            "p95_ms": round(sorted_lat[min(len(sorted_lat) - 1, int(0.95 * len(sorted_lat)))], 3),
            "peak_memory_kb": round(max(0, peak_mem - base_mem) / 1024.0, 2),
            "memory_scaling": mem_probe.to_dict(),
        }
