import sys
sys.path.insert(0, "/workspace/src")
from baijiu_cellar_acid.pipeline import CellarFermentPipeline
from baijiu_cellar_acid.pit_mash_ingest import PitReading

def reading(seq, acid=3.0):
    return PitReading("ROW-A", f"PIT-{seq:02d}", 20, seq, acid, 0.5, 30.0, 57.0).to_dict()

p = CellarFermentPipeline(":memory:")
r1 = p.commit_cellar_batch("b1", [reading(1, 2.0), reading(2, 3.0)])
print("after b1 active keys:", sorted(p.db_svc.list_active_canonical_keys()))
p.retract_pit("ROW-A", "PIT-02", 20, 2, "ret-2")
print("after retract active keys:", sorted(p.db_svc.list_active_canonical_keys()))
rb = p.rollback_epoch(r1["epoch_id"])
print("after rollback active keys:", sorted(p.db_svc.list_active_canonical_keys()))
for row in p.db_svc._conn.execute("SELECT commit_id,epoch_id,retracted,active,retraction_epoch_id,retract_request_key FROM pit_commits"):
    print(tuple(row))
meta = p.list_epochs()
r3 = p.commit_cellar_batch("b3", [reading(2, 3.0)], expected_epoch_id=meta["current_epoch_id"],
                           policy_revision=meta["active_policy_revision"])
print("r3 suppressed:", r3["dedupe_summary"], "active:", r3["active_count"])
p.close()
