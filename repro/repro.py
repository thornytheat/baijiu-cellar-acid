"""Reproduce the four reported defects against the current code."""
import json
import sqlite3
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path("/workspace/src")))

from baijiu_cellar_acid.pipeline import CellarFermentPipeline
from baijiu_cellar_acid.pit_mash_ingest import PitReading

def reading(seq, acid=3.0):
    return PitReading(
        cellar_row_id="ROW-A", pit_code="PIT-01", ferment_day=10, sample_seq=seq,
        titratable_acidity=acid, ester_ratio=0.5, mash_core_temp=30.0, moisture_pct=55.0,
    )

# --- Defect 1: same canonical key retransmitted in a second batch is double counted ---
pipe = CellarFermentPipeline(":memory:")
r1 = pipe.commit_cellar_batch("b1", [reading(1, 2.0), reading(2, 3.0)])
r2 = pipe.commit_cellar_batch("b2", [reading(1, 2.0), reading(3, 4.0)])  # seq1 retransmitted
print("D1 active_count after retransmit (expect 3):", r2["active_count"])

# --- Defect 2: retract removes only latest copy; residual increment remains ---
ret = pipe.retract_pit("ROW-A", "PIT-01", 10, 1, "ret-1")
print("D2 active_count after retract (expect 2):", ret["active_count"])

# --- Defect 3: repeated retraction with same retract_batch_key raises IntegrityError ---
try:
    ret_retry = pipe.retract_pit("ROW-A", "PIT-01", 10, 1, "ret-1")
    print("D3 retry ok, already_retracted =", ret_retry["already_retracted"])
except sqlite3.IntegrityError as exc:
    print("D3 retry FAILED with sqlite3.IntegrityError:", exc)

# --- Defect 4: rollback after retraction leaves retracted flag stuck ---
ret2 = pipe.retract_pit("ROW-A", "PIT-01", 10, 2, "ret-2")
print("after retract-2 active_count (expect 1):", ret2["active_count"])
rb = pipe.rollback_epoch(2)  # roll back to epoch 2 (the retract-1 checkpoint), undo retract-2
print("D4 rolled back ids:", rb["rolled_back_epoch_ids"])
# recomit seq 2 in a fresh batch
r3 = pipe.commit_cellar_batch("b3", [reading(2, 3.0)], expected_epoch_id=2, policy_revision=rb["new_policy_revision"])
print("D4 active_count after recomit of seq2 (expect 3):", r3["active_count"])
pipe.close()
