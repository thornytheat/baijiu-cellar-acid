import sys
sys.path.insert(0, "/workspace/src")
from baijiu_cellar_acid.distill_ckpt_db import DistillCkptDbService
db = DistillCkptDbService(":memory:")
from baijiu_cellar_acid.cellar_row_reduce import PitMicroDelta
d1 = PitMicroDelta("R","P",1,1,1,1000,2000,0,0,0,0,0,1000)
d2 = PitMicroDelta("R","P",1,1,1,1000,7000,0,0,0,0,0,1000)
kept, sup = db.filter_duplicate_deltas((d1, d2), set())
print("kept:", len(kept), "suppressed:", sup)
