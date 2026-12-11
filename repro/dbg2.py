import sys
sys.path.insert(0, "/workspace/src")
from baijiu_cellar_acid.spoilage_gate.contracts import SpoilagePolicy
print("quarantine cap:", SpoilagePolicy().quarantine_acidity_cap)
