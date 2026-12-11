import sys, sqlite3
sys.path.insert(0, "/workspace/src")
from baijiu_cellar_acid.pipeline import CellarFermentPipeline
from baijiu_cellar_acid.pit_mash_ingest import PitReading

def reading(seq, acid=3.0):
    return PitReading("ROW-A", "PIT-01", 10, seq, acid, 0.5, 30.0, 55.0)

# Scenario A: same retract_batch_key reused for a DIFFERENT pit -> clean ValueError (mapped to HTTP 400), no IntegrityError
pipe = CellarFermentPipeline(":memory:")
pipe.commit_cellar_batch("b1", [reading(1, 2.0), reading(2, 3.0)])
pipe.retract_pit("ROW-A", "PIT-01", 10, 1, "ret-key")
try:
    pipe.retract_pit("ROW-A", "PIT-01", 10, 2, "ret-key")
    print("A: no error (unexpected)")
except ValueError as e:
    print("A: clean ValueError ->", e)
except sqlite3.IntegrityError as e:
    print("A: FAIL raw IntegrityError ->", e)
pipe.close()

# Scenario B: retract, rollback before it, retry SAME request -> applies exactly once
pipe = CellarFermentPipeline(":memory:")
c1 = pipe.commit_cellar_batch("b1", [reading(1, 2.0), reading(2, 3.0)])
ret = pipe.retract_pit("ROW-A", "PIT-01", 10, 1, "ret-1")
print("B active after retract (expect 1):", ret["active_count"])
rb = pipe.rollback_epoch(c1["epoch_id"])
retry = pipe.retract_pit("ROW-A", "PIT-01", 10, 1, "ret-1")
print("B retry: already_retracted =", retry["already_retracted"], "active_count (expect 1):", retry["active_count"])
# retry again, still exactly once
retry2 = pipe.retract_pit("ROW-A", "PIT-01", 10, 1, "ret-1")
print("B retry2: already_retracted =", retry2["already_retracted"], "active_count (expect 1):", retry2["active_count"])
pipe.close()
