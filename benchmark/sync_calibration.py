"""Durability calibration with real fsyncs (small workload).

The byte-level benchmark runs with sync=False. This one keeps sync=True so
each commit takes a real fsync, and measures the wall-clock blocking time of
one migration step. Whole-bucket migration blocks for the full copy; the
segmented policy blocks only for one small segment per step.
"""

import os
import shutil
import sys
import tempfile
import time

sys.path.insert(0, "/workspace")

from dhash import DiskHash
from dhash.workload import ReferenceMap, SkewedWorkload

SEG = 8


def run(path, strategy):
    wl = SkewedWorkload(200, s=1.1, seed=5)
    db = DiskHash(path, sync=True, auto_migrate=False)
    ref = ReferenceMap()
    all_step_times = []
    step_times = []
    split_block_times = []
    # Worst pause a foreground operation can observe: in whole mode the whole
    # split is one blocking interval; in segmented mode it is one step.
    foreground_gaps = []
    active_seg = None
    last_split_start = None

    def do_step():
        t0 = time.perf_counter()
        db.migrate_segment(active_seg)
        dt = time.perf_counter() - t0
        all_step_times.append(dt)
        step_times.append(dt)
        foreground_gaps.append(dt)

    for op in wl.ops(350, put=0.85, delete=0.05):
        ref.apply(db, op)
        if db.pending_migration():
            do_step()
            if not any(p["pending"] > 0 for p in db.pending_migration()):
                db.finalize_split()
                split_block_times.append(sum(step_times))
                step_times.clear()
        elif op[0] == "put" and db.maybe_split():
            se = next(e for e in db.directory.entries if e["state"] == "SPLITTING")
            n = len(db._bucket_of(se).records)
            active_seg = n if strategy == "whole" else SEG

    while db.pending_migration():
        do_step()
        if not any(p["pending"] > 0 for p in db.pending_migration()):
            db.finalize_split()
    assert not ref.check_full_scan(db, wl.keys)
    stats = db.stats()
    db.close()
    step_ms = [round(x * 1000, 3) for x in all_step_times]
    return {
        "strategy": strategy,
        "fsync_count": stats["fsync_count"] + stats["dir_fsync_count"],
        "migration_steps": len(step_ms),
        "step_times_ms": step_ms,
        "max_step_ms": max(step_ms, default=0),
        "median_step_ms": round(
            sorted(step_ms)[len(step_ms) // 2], 3) if step_ms else 0,
        "p95_foreground_gap_ms": round(
            sorted(foreground_gaps)[int(len(foreground_gaps) * 0.95)] * 1000, 3
        ) if foreground_gaps else 0,
        "split_block_times_ms": [round(x * 1000, 2) for x in split_block_times],
    }


def main():
    base = tempfile.mkdtemp(prefix="dhash-sync-")
    try:
        for strategy in ("whole", "segmented"):
            r = run(os.path.join(base, strategy), strategy)
            print(f"{strategy:<10} steps={r['migration_steps']:>3} fsyncs={r['fsync_count']:>4}")
            print(f"  step block ms: max={r['max_step_ms']:7.3f}  median={r['median_step_ms']:7.3f}")
            print(f"  p95 foreground gap ms: {r['p95_foreground_gap_ms']:7.3f}")
            print(f"  per-step samples: {r['step_times_ms'][:12]}")
            print(f"  total blocked per split ms: {r['split_block_times_ms']}")
    finally:
        shutil.rmtree(base, ignore_errors=True)


if __name__ == "__main__":
    main()
