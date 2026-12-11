import sys
sys.path.insert(0, "/workspace/src")
from baijiu_cellar_acid.pit_mash_ingest import PitMashIngestService, IngestPolicy, PitReading
from baijiu_cellar_acid.distill_ckpt_db import DistillCkptDbService
from baijiu_cellar_acid.cellar_row_reduce import CellarRowReduceService

ing=PitMashIngestService(); red=CellarRowReduceService()
rs=[PitReading("ROW-A","PIT-07",20,7,2.0,0.5,30.0,57.0),
    PitReading("ROW-A","PIT-07",20,7,9.9,0.5,30.0,57.0),
    PitReading("ROW-A","PIT-08",21,8,3.0,0.5,30.0,57.0)]
b=ing.ingest(rs, IngestPolicy(cutoff_day=35))
for r in b.records: print(r.canonical_key, r.is_effective)
db=DistillCkptDbService(":memory:")
raw=tuple(red.encode_record_delta(r) for r in b.records)
hits=db.find_active_keys([(d.cellar_row_id,d.pit_code,d.ferment_day,d.sample_seq) for d in raw if d.active_count>0])
print("hits:",hits)
kept,sup=db.filter_duplicate_deltas(raw,hits)
print("kept:",[(d.pit_code,d.sample_seq,d.active_count) for d in kept],"suppressed:",sup)
