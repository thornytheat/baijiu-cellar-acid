import sys
sys.path.insert(0, "/workspace/src")
from baijiu_cellar_acid.distill_ckpt_db import DistillCkptDbService, CommitEpochRequest
from baijiu_cellar_acid.cellar_row_reduce import CellarRowReduceService
from baijiu_cellar_acid.koji_param_accum import KojiParamAccumService
red=CellarRowReduceService(); opt=KojiParamAccumService()
db=DistillCkptDbService(":memory:")
d1=red.encode_record_delta.__self__ and None
from baijiu_cellar_acid.pit_mash_ingest import PitMashIngestService, IngestPolicy, PitReading
ing=PitMashIngestService()
def mk(seq): return PitReading("ROW-A",f"PIT-{seq:02d}",20,seq,3.0,0.5,30.0,57.0)
b=ing.ingest([mk(1)],IngestPolicy(cutoff_day=35))
deltas=tuple(red.encode_record_delta(r) for r in b.records)
acc=red.empty_accumulator("global",0)
for d in deltas: acc=red.apply_delta(acc,d)
w=opt.initial_weights(1,0)
db.commit_epoch(CommitEpochRequest("b1",0,0,1,acc,w,deltas,(),"batch"))
# now a single delta for same key in batch scope
b2=ing.ingest([mk(1)],IngestPolicy(cutoff_day=35))
d2=tuple(red.encode_record_delta(r) for r in b2.records)
acc2=acc
for d in d2: acc2=red.apply_delta(acc2,d)
ck=db.commit_epoch(CommitEpochRequest("b2",1,0,1,acc2,w,d2,(),"batch"))
print("scope b2 dedupe:", ck.dedupe_report)
for row in db._conn.execute("SELECT commit_id,pit_code,active FROM pit_commits"): print(tuple(row))
db.close()
