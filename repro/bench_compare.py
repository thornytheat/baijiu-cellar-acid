"""Comparable large-batch timing/peak-memory probe used before and after the fix."""
import random
import sys
import time
import tracemalloc

sys.path.insert(0, "/workspace/src")
from baijiu_cellar_acid.pipeline import CellarFermentPipeline
from baijiu_cellar_acid.pit_mash_ingest import PitReading

def unique_readings(n, seed):
    rng = random.Random(seed); rows = ("ROW-E-1", "ROW-E-2", "ROW-W-1", "ROW-W-2")
    return [PitReading(
        cellar_row_id=rows[i % 4], pit_code=f"PIT-{i:06d}", ferment_day=1 + (i % 40),
        sample_seq=100_000 + seed * 100_000 + i,
        titratable_acidity=round(2.2 + rng.uniform(-0.2, 0.9), 6), ester_ratio=0.5,
        mash_core_temp=30.0, moisture_pct=56.0, target_acid_delta=0.1,
    ) for i in range(n)]

# Use the legacy API signature when running against the original code.
import inspect
N, BATCHES, PER = 4000, 8, 500
pipe = CellarFermentPipeline(":memory:")
sig = inspect.signature(pipe.commit_cellar_batch)
has_scope = "dedupe_scope" in sig.parameters
tracemalloc.start(); tracemalloc.reset_peak(); b0, _ = tracemalloc.get_traced_memory()
t0 = time.perf_counter()
for b in range(BATCHES):
    kw = dict(cutoff_day=40, micro_batch_size=32)
    if has_scope:
        kw["dedupe_scope"] = sys.argv[1] if len(sys.argv) > 1 else "ledger"
    pipe.commit_cellar_batch(f"bc-{b}", unique_readings(PER, 900 + b), **kw)
el = time.perf_counter() - t0
_, peak = tracemalloc.get_traced_memory(); tracemalloc.stop()
pipe.close()
print(f"scope={(sys.argv[1] if len(sys.argv)>1 else 'ledger') if has_scope else 'original'} items={N} time_ms={el*1000:.1f} peak_kib={(peak-b0)/1024:.1f}")
