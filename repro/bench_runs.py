import subprocess, statistics, sys
def run(worktree, script, scope=None):
    cmd = ["python3", "-I", script] + ([scope] if scope else [])
    import os
    env = dict(os.environ, PYTHONPATH=f"{worktree}/src")
    out = subprocess.run(cmd, capture_output=True, text=True, env=env, cwd=worktree)
    line = [l for l in out.stdout.splitlines() if l.startswith("scope=")][0]
    parts = dict(p.split("=") for p in line.split())
    return float(parts["time_ms"]), float(parts["peak_kib"])
for label, worktree, script, scopes in [
    ("ORIGINAL", "/tmp/baseline", "/tmp/baseline_bench.py", [None]),
    ("NEW", "/workspace", "/workspace/repro/bench_compare.py", ["ledger", "batch"]),
]:
    for sc in scopes:
        ts, ms = [], []
        for _ in range(3):
            t, m = run(worktree, script, sc); ts.append(t); ms.append(m)
        print(f"{label:9s} scope={sc or 'n/a':7s} time_ms={statistics.median(ts):8.1f} peak_kib={statistics.median(ms):8.1f}")
