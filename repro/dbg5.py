import sys
sys.path.insert(0, "/workspace/src")
from baijiu_cellar_acid.pipeline import CellarFermentPipeline
from baijiu_cellar_acid.pit_mash_ingest import PitReading
def reading(seq, acid=3.0):
    return PitReading("ROW-A", f"PIT-{seq:02d}", 20, seq, acid, 0.5, 30.0, 57.0).to_dict()
p = CellarFermentPipeline(":memory:")
r1 = p.commit_cellar_batch("b1", [reading(1)], dedupe_scope="batch")
print("b1 active:", r1["active_count"])
r2 = p.commit_cellar_batch("b2", [reading(1), reading(2)], dedupe_scope="batch")
print("b2 active:", r2["active_count"], "suppressed:", r2["dedupe_summary"])
r3 = p.commit_cellar_batch("b3", [reading(2), reading(2)], dedupe_scope="batch")
print("b3 active:", r3["active_count"], "suppressed:", r3["dedupe_summary"])
for row in p.db_svc._conn.execute("SELECT commit_id,pit_code,sample_seq,active FROM pit_commits"):
    print(tuple(row))
p.close()
