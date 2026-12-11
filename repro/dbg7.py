import sys
sys.path.insert(0, "/workspace/src")
from baijiu_cellar_acid.pipeline import CellarFermentPipeline
from baijiu_cellar_acid.pit_mash_ingest import PitReading
def r(seq, acid=3.0):
    return PitReading("ROW-A", f"PIT-{seq:02d}", 20, seq, acid, 0.5, 30.0, 57.0).to_dict()
p = CellarFermentPipeline(":memory:")
a = p.commit_cellar_batch("k1", [r(1), r(2)])
b = p.commit_cellar_batch("k1", [r(1), r(2)])  # idempotent replay
print("replay idempotent:", b["idempotent_replay"], "epoch same:", a["epoch_id"] == b["epoch_id"])
print("replay dedupe_summary:", b["dedupe_summary"])
assert b["idempotent_replay"] and b["state_digest"] == a["state_digest"]
# weights unchanged on replay
assert b["weight_digest"] == a["weight_digest"]
p.close()
print("OK")
