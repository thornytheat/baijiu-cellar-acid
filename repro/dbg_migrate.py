import sqlite3
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, "/workspace/src")
from baijiu_cellar_acid.distill_ckpt_db import DistillCkptDbService

tmp = tempfile.mkdtemp()
f = Path(tmp) / "legacy2.db"
c = sqlite3.connect(f)
c.executescript("""
CREATE TABLE ledger_meta (singleton_id INTEGER PRIMARY KEY CHECK (singleton_id=1),
 current_epoch_id INTEGER NOT NULL, current_epoch_fence INTEGER NOT NULL, active_policy_revision INTEGER NOT NULL);
CREATE TABLE distill_epochs (epoch_id INTEGER PRIMARY KEY AUTOINCREMENT, epoch_fence INTEGER NOT NULL,
 batch_key TEXT NOT NULL UNIQUE, status TEXT NOT NULL, policy_revision INTEGER NOT NULL,
 accumulator_json TEXT NOT NULL, weights_json TEXT NOT NULL, state_digest TEXT NOT NULL,
 weight_digest TEXT NOT NULL, created_at REAL NOT NULL);
CREATE TABLE pit_commits (commit_id INTEGER PRIMARY KEY AUTOINCREMENT, epoch_id INTEGER NOT NULL,
 cellar_row_id TEXT NOT NULL, pit_code TEXT NOT NULL, ferment_day INTEGER NOT NULL, sample_seq INTEGER NOT NULL,
 delta_json TEXT NOT NULL, retracted INTEGER NOT NULL DEFAULT 0, retracted_at REAL);
CREATE TABLE spoilage_holds (hold_id INTEGER PRIMARY KEY AUTOINCREMENT, epoch_id INTEGER NOT NULL,
 cellar_row_id TEXT, pit_code TEXT, ferment_day INTEGER, sample_seq INTEGER, decision_label TEXT,
 risk_logit REAL, normalized_risk_prob REAL, attenuation_weight REAL, reason TEXT, policy_revision INTEGER);
""")
c.execute("INSERT INTO ledger_meta VALUES (1,2,0,1)")
acc = '{"scope_id":"global","epoch_fence":0,"active_count":2,"weight_micro":2000000000,"acidity_weighted_micro":5000000000,"ester_weighted_micro":1000000000,"temp_weighted_micro":6000000000,"moisture_weighted_micro":11200000000,"target_delta_weighted_micro":0,"acidity_sq_micro":0,"state_digest":"x"}'
w = '{"revision_id":1,"epoch_fence":0,"step_index":0,"w_acidity":0.18,"w_ester":-0.12,"w_temp":0.07,"w_moisture":0.04,"bias":0.01}'
epoch_cols = ("epoch_id,epoch_fence,batch_key,status,policy_revision,accumulator_json,weights_json,"
              "state_digest,weight_digest,created_at")
c.execute(
    f"INSERT INTO distill_epochs ({epoch_cols}) VALUES (1,0,'e1','committed',1,?,?,?,?,0.0)",
    (acc, w, "d1", "wd1"),
)
c.execute(
    f"INSERT INTO distill_epochs ({epoch_cols}) VALUES (2,0,'e2','rolled_back',1,?,?,?,?,0.0)",
    (acc, w, "d2", "wd2"),
)
delta = ('{"cellar_row_id":"R","pit_code":"P","ferment_day":1,"sample_seq":1,"active_count":1,'
         '"weight_micro":1000000000,"acidity_weighted_micro":2000000000,"ester_weighted_micro":500000000,'
         '"temp_weighted_micro":3000000000,"moisture_weighted_micro":5600000000,'
         '"target_delta_weighted_micro":0,"acidity_sq_micro":0,"attenuation_micro":1000000000}')
c.execute(
    "INSERT INTO pit_commits (epoch_id,cellar_row_id,pit_code,ferment_day,sample_seq,delta_json,retracted) "
    "VALUES (1,'R','P',1,1,?,0)", (delta,),
)
c.execute(
    "INSERT INTO pit_commits (epoch_id,cellar_row_id,pit_code,ferment_day,sample_seq,delta_json,retracted,retracted_at) "
    "VALUES (1,'R','Q',1,2,?,1,123.0)", (delta,),
)
c.execute(
    "INSERT INTO pit_commits (epoch_id,cellar_row_id,pit_code,ferment_day,sample_seq,delta_json,retracted) "
    "VALUES (2,'R','S',1,3,?,0)", (delta,),
)
c.commit()
c.close()

db = DistillCkptDbService(f)
active = db.list_active_canonical_keys()
print("active keys after migration:", sorted(active))
assert ("R", "P", 1, 1) in active          # committed, not retracted
assert ("R", "Q", 1, 2) not in active      # retracted
assert ("R", "S", 1, 3) not in active      # belongs to rolled-back epoch
cols = {r["name"] for r in db._conn.execute("PRAGMA table_info(pit_commits)").fetchall()}
assert {"active", "retraction_epoch_id", "retract_request_key"} <= cols

# Re-opening runs the migration again harmlessly (idempotent DDL and backfill).
db2 = DistillCkptDbService(f)
assert len(db2.list_active_canonical_keys()) == 1
db.close()
db2.close()
print("legacy migration OK")
