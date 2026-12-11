import sys
sys.path.insert(0, "/workspace/src")
from baijiu_cellar_acid.pipeline import CellarFermentPipeline
from baijiu_cellar_acid.pit_mash_ingest import PitReading
def r(seq): return PitReading("ROW-A", f"PIT-{seq:02d}", 20, seq, 3.0, 0.5, 30.0, 57.0).to_dict()
p = CellarFermentPipeline(":memory:")
e1 = p.commit_cellar_batch("b1", [r(1), r(2)])
p.retract_pit("ROW-A","PIT-01",20,1,"ret")          # epoch 2
rb1 = p.rollback_epoch(e1["epoch_id"])              # undo retract -> sample back
re1 = p.retract_pit("ROW-A","PIT-01",20,1,"ret")    # revive epoch 2
print("re-apply active (expect 1):", re1["active_count"], "already:", re1["already_retracted"])
rb2 = p.rollback_epoch(e1["epoch_id"])              # rollback again
keys = p.db_svc.list_active_canonical_keys()
print("after 2nd rollback active (expect 2):", len(keys))
assert len(keys) == 2
# third retract cycle still works exactly once
re2 = p.retract_pit("ROW-A","PIT-01",20,1,"ret")
print("3rd cycle active (expect 1):", re2["active_count"], "already:", re2["already_retracted"])
assert re2["active_count"] == 1 and not re2["already_retracted"]
re3 = p.retract_pit("ROW-A","PIT-01",20,1,"ret")
assert re3["already_retracted"] and re3["active_count"] == 1
print("multi-cycle rollback/retract OK")
p.close()
