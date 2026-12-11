"""Verify dedupe/retract correctness, topology invariance, rollback alignment, perf."""
import copy
import random
import sys
import time
import tracemalloc

sys.path.insert(0, "/workspace/src")
from baijiu_cellar_acid.pipeline import CellarFermentPipeline
from baijiu_cellar_acid.pit_mash_ingest import PitReading, IngestPolicy
from baijiu_cellar_acid.ferment_parity import FermentParityService
from baijiu_cellar_acid.cellar_row_reduce import CellarRowReduceService

svc = FermentParityService()

def unique_readings(n, seed):
    rng = random.Random(seed); rows = ("ROW-E-1", "ROW-E-2", "ROW-W-1", "ROW-W-2")
    return [PitReading(
        cellar_row_id=rows[i % 4], pit_code=f"PIT-{i:05d}", ferment_day=1 + (i % 40),
        sample_seq=10_000 + i, titratable_acidity=round(2.2 + rng.uniform(-0.2, 0.9), 6),
        ester_ratio=0.5, mash_core_temp=30.0, moisture_pct=56.0, target_acid_delta=0.1,
    ) for i in range(n)]

base = unique_readings(48, 4242)
chunks = [base[i:i+6] for i in range(0, len(base), 6)]

def run_fixed_partition(per_chunk_micro_size):
    """Same batches, same keys; only the in-batch micro-batch topology differs."""
    p = CellarFermentPipeline(":memory:")
    for i, c in enumerate(chunks):
        p.commit_cellar_batch(f"m{per_chunk_micro_size}-{i}", c, cutoff_day=40,
                              micro_batch_size=per_chunk_micro_size, dedupe_scope="ledger")
    meta = p.list_epochs()
    ck = next(e for e in meta["epochs"] if e["epoch_id"] == meta["current_epoch_id"])
    p.close(); return ck["state_digest"], ck["weight_digest"], ck["active_count"]

# 1. Within identical batch partitions, single-item / micro / full in-batch topologies
#    must produce bit-identical account and weight digests.
full = run_fixed_partition(6)      # whole batch in one gradient step
single = run_fixed_partition(1)    # one sample at a time
micro = run_fixed_partition(2)     # small micro-batches
print("full   :", full); print("single :", single); print("micro  :", micro)
assert full == single == micro
print("PASS 1: in-batch single/micro/full topology -> identical state+weight digests")

# 2. Same partition, shuffled arrival order within each batch: reducer is commutative.
def run_shuffled_within_batches():
    rng = random.Random(11)
    p = CellarFermentPipeline(":memory:")
    for i, c in enumerate(chunks):
        cc = list(c); rng.shuffle(cc)
        p.commit_cellar_batch(f"s-{i}", cc, cutoff_day=40, micro_batch_size=6)
    meta = p.list_epochs()
    ck = next(e for e in meta["epochs"] if e["epoch_id"] == meta["current_epoch_id"])
    p.close(); return ck["state_digest"], ck["weight_digest"], ck["active_count"]
shuf = run_shuffled_within_batches()
assert shuf == full
print("PASS 2: shuffled arrival within batches -> identical digests")

# 3. Retransmits (same canonical key in a later batch) counted once; identical result
#    regardless of where the duplicate copy lands.
def retransmit_at(dup_idx):
    out = [list(c) for c in chunks]
    out[dup_idx].append(copy.deepcopy(base[3]))  # key of base[3] retransmitted
    p = CellarFermentPipeline(":memory:")
    for i, c in enumerate(out):
        p.commit_cellar_batch(f"d{dup_idx}-{i}", c, cutoff_day=40, micro_batch_size=6)
    meta = p.list_epochs()
    ck = next(e for e in meta["epochs"] if e["epoch_id"] == meta["current_epoch_id"])
    p.close(); return ck["state_digest"], ck["weight_digest"], ck["active_count"]
d_early, d_mid, d_late = retransmit_at(1), retransmit_at(4), retransmit_at(7)
assert d_early == d_mid == d_late
assert d_early[2] == full[2]
print("PASS 3: retransmit suppressed wherever it arrives; active stays", full[2])

# 4. batch-only scope leaves the stale replica (documented speed/correctness trade-off).
dirty_out = [list(c) for c in chunks]; dirty_out[-1].append(copy.deepcopy(base[3]))
p = CellarFermentPipeline(":memory:")
for i, c in enumerate(dirty_out):
    p.commit_cellar_batch(f"b-{i}", c, cutoff_day=40, micro_batch_size=6, dedupe_scope="batch")
meta = p.list_epochs()
dirty = next(e for e in meta["epochs"] if e["epoch_id"] == meta["current_epoch_id"])
assert dirty["active_count"] == full[2] + 1
p.close()
print("PASS 4: batch-scope keeps replica (active", dirty["active_count"], "vs ledger", full[2], ")")

# 5. Retract once; same-key and new-key retries are no-ops; unknown key 404s.
p = CellarFermentPipeline(":memory:")
for i, c in enumerate(chunks):
    p.commit_cellar_batch(f"r-{i}", c, cutoff_day=40, micro_batch_size=6)
before_id = p.list_epochs()["current_epoch_id"]
t = base[10]
r1 = p.retract_pit(t.cellar_row_id, t.pit_code, t.ferment_day, t.sample_seq, "ret-1")
r2 = p.retract_pit(t.cellar_row_id, t.pit_code, t.ferment_day, t.sample_seq, "ret-1")
r3 = p.retract_pit(t.cellar_row_id, t.pit_code, t.ferment_day, t.sample_seq, "ret-other")
assert r1["active_count"] == full[2] - 1
assert r2["already_retracted"] and r2["active_count"] == full[2] - 1
assert r3["already_retracted"] and r3["active_count"] == full[2] - 1
try:
    p.retract_pit("NOPE", "NOPE", 1, 999999, "ret-miss"); raise AssertionError
except KeyError: pass
# rollback to pre-retraction, then re-apply exactly once
rb = p.rollback_epoch(before_id)
re1 = p.retract_pit(t.cellar_row_id, t.pit_code, t.ferment_day, t.sample_seq, "ret-1")
re2 = p.retract_pit(t.cellar_row_id, t.pit_code, t.ferment_day, t.sample_seq, "ret-1")
assert not re1["already_retracted"] and re1["active_count"] == full[2] - 1
assert re2["already_retracted"] and re2["active_count"] == full[2] - 1
print("PASS 5: retract-once + idempotent retries + rollback re-apply once; fence", rb["new_epoch_fence"])
p.close()

# 6. Rollback then recommit identical batches -> account equals a clean run.
p = CellarFermentPipeline(":memory:")
for i, c in enumerate(chunks):
    p.commit_cellar_batch(f"q-{i}", c, cutoff_day=40, micro_batch_size=6)
mid = len(chunks) // 2
p.rollback_epoch(mid); meta = p.list_epochs()
for i, c in enumerate(chunks[mid:]):
    p.commit_cellar_batch(f"qn-{i}", c, cutoff_day=40, micro_batch_size=6,
                          expected_epoch_id=meta["current_epoch_id"], policy_revision=meta["active_policy_revision"])
    meta = p.list_epochs()
ck = next(e for e in p.list_epochs()["epochs"] if e["epoch_id"] == meta["current_epoch_id"])
p2 = CellarFermentPipeline(":memory:"); m2 = p2.list_epochs()
for i, c in enumerate(chunks):
    p2.commit_cellar_batch(f"c-{i}", c, cutoff_day=40, micro_batch_size=6,
                           expected_epoch_id=m2["current_epoch_id"], policy_revision=m2["active_policy_revision"])
    m2 = p2.list_epochs()
c2 = next(e for e in p2.list_epochs()["epochs"] if e["epoch_id"] == m2["current_epoch_id"])
assert ck["state_digest"] == c2["state_digest"] and ck["active_count"] == c2["active_count"]
print("PASS 6: post-rollback recommit state digest matches clean run")
p.close(); p2.close()

# 7. Performance: ledger dedupe within 2x time and memory of batch-only.
N, BATCHES = 2000, 5
def bench(scope):
    pipe = CellarFermentPipeline(":memory:"); per = N // BATCHES
    tracemalloc.start(); tracemalloc.reset_peak(); b0, _ = tracemalloc.get_traced_memory()
    t0 = time.perf_counter()
    for b in range(BATCHES):
        pipe.commit_cellar_batch(f"p-{scope}-{b}", unique_readings(per, 500+b),
                                 cutoff_day=40, micro_batch_size=32, dedupe_scope=scope)
    el = time.perf_counter() - t0
    _, peak = tracemalloc.get_traced_memory(); tracemalloc.stop(); pipe.close()
    return el, max(0, peak - b0)
t_b, m_b = bench("batch"); t_l, m_l = bench("ledger")
print(f"batch-only : {t_b*1000:8.1f} ms  peak {m_b/1024:9.1f} KiB")
print(f"ledger-dedup: {t_l*1000:8.1f} ms  peak {m_l/1024:9.1f} KiB")
print(f"ratios: time {t_l/t_b:.2f}x  mem {m_l/m_b:.2f}x")
assert t_l <= 2.0 * t_b and m_l <= 2.0 * m_b
print("PASS 7: ledger-scope within 2x time/memory baseline")
