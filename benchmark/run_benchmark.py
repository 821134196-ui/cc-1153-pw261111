"""Benchmark: whole-bucket copy vs segmented migration.

The same skewed workload is replayed against two migration policies:

  whole     -- a split drains in a single step whose segment equals the whole
               old bucket: one large blocking write (the classic "copy the
               whole bucket on resize" design).
  segmented -- a split drains in steps of SEG records; the table stays fully
               serviceable and foreground traffic is interleaved between
               steps.

Per split we record physical data bytes, directory bytes, the largest single
flush (pause proxy), step count, and the pending-records backlog curve.
sync=False isolates byte/step behaviour; a sync=True calibration reports the
fsync-driven wall time separately.
"""

import json
import os
import shutil
import sys
import tempfile
import time

sys.path.insert(0, "/workspace")

from dhash import DiskHash
from dhash.workload import ReferenceMap, SkewedWorkload

SEG = 8
N_KEYS = 600
FILL_OPS = 1200


def run_strategy(path, strategy, skew, seed):
    wl = SkewedWorkload(N_KEYS, s=skew, seed=seed)
    db = DiskHash(path, sync=False, auto_migrate=False)
    ref = ReferenceMap()
    splits = []
    active_split = None
    bg = iter(wl.ops(300, put=0.7, delete=0.1))

    def start_measured_split(slot):
        s0 = db.stats()
        db.split(slot)
        se = next(e for e in db.directory.entries if e["state"] == "SPLITTING")
        n_records = len(db._bucket_of(se).records)
        return {
            "old_logical": se["logical"],
            "records": n_records,
            "seg_size": n_records if strategy == "whole" else SEG,
            "start_stats": s0,
            "steps": 0,
            "max_step_bytes": 0,
            "max_step_dirty_pages": 0,
            "max_step_ms": 0.0,
            "step_ms": [],
            "migration_bytes": 0,
            "migration_ms": 0.0,
            "pending_curve": [],
        }

    for op in wl.ops(FILL_OPS, put=0.85, delete=0.05):
        ref.apply(db, op)

        if db.pending_migration():
            pm = db.pending_migration()[0]
            # Foreground traffic interleaves only between small steps.
            if strategy == "segmented" and active_split is not None:
                for _ in range(4):
                    try:
                        ref.apply(db, next(bg))
                    except StopIteration:
                        break
            before = db.pf.write_bytes
            t_step = time.perf_counter()
            db.migrate_segment(active_split["seg_size"])
            step_ms = (time.perf_counter() - t_step) * 1000
            active_split["steps"] += 1
            active_split["step_ms"].append(round(step_ms, 4))
            active_split["migration_bytes"] += db.pf.write_bytes - before
            active_split["migration_ms"] += step_ms
            active_split["max_step_ms"] = max(active_split["max_step_ms"], step_ms)
            active_split["max_step_dirty_pages"] = max(
                active_split["max_step_dirty_pages"], db.pf.last_flush_pages
            )
            active_split["max_step_bytes"] = max(
                active_split["max_step_bytes"], db.pf.write_bytes - before
            )
            pm = db.pending_migration()
            active_split["pending_curve"].append(pm[0]["pending"] if pm else 0)
            if not any(p["pending"] > 0 for p in db.pending_migration()):
                t0 = time.perf_counter()
                db.finalize_split()
                s1 = db.stats()
                active_split["finalize_ms"] = (time.perf_counter() - t0) * 1000
                active_split["data_bytes"] = (
                    s1["write_bytes"] - active_split["start_stats"]["write_bytes"]
                )
                active_split["dir_bytes"] = (
                    s1["dir_write_bytes"] - active_split["start_stats"]["dir_write_bytes"]
                )
                del active_split["start_stats"]
                splits.append(active_split)
                active_split = None
        elif op[0] == "put" and not db.pending_migration():
            from dhash.bucket import BUCKET_CAPACITY
            stable = [i for i, e in enumerate(db.directory.entries)
                      if e["state"] == "STABLE"]
            if stable:
                slot = max(stable,
                           key=lambda i: db._bucket_of(db.directory.entries[i]).used())
                if db._bucket_of(db.directory.entries[slot]).used() > 0.6 * BUCKET_CAPACITY:
                    active_split = start_measured_split(slot)

    # Drain any split still in flight when the workload ends.
    while db.pending_migration():
        before = db.pf.write_bytes
        db.migrate_segment(active_split["seg_size"] if active_split else SEG)
        if active_split is not None:
            active_split["steps"] += 1
            active_split["max_step_bytes"] = max(
                active_split["max_step_bytes"], db.pf.write_bytes - before
            )
            pm = db.pending_migration()
            active_split["pending_curve"].append(pm[0]["pending"] if pm else 0)
        if not any(p["pending"] > 0 for p in db.pending_migration()):
            t0 = time.perf_counter()
            db.finalize_split()
            if active_split is not None:
                s1 = db.stats()
                active_split["finalize_ms"] = (time.perf_counter() - t0) * 1000
                active_split["data_bytes"] = (
                    s1["write_bytes"] - active_split["start_stats"]["write_bytes"]
                )
                active_split["dir_bytes"] = (
                    s1["dir_write_bytes"] - active_split["start_stats"]["dir_write_bytes"]
                )
                del active_split["start_stats"]
                splits.append(active_split)
                active_split = None

    assert not db.pending_migration(), "workload ended mid-split"
    mm = ref.check_full_scan(db, wl.keys)
    assert not mm, f"{strategy} s={skew}: mismatch {mm[:3]}"
    total = db.stats()
    result = {
        "strategy": strategy,
        "skew": skew,
        "seed": seed,
        "live_keys": len(ref.data),
        "confirmed_puts": ref.confirmed_puts,
        "confirmed_deletes": ref.confirmed_deletes,
        "splits": splits,
        "total_data_write_bytes": total["write_bytes"],
        "total_dir_write_bytes": total["dir_write_bytes"],
        "flush_count": total["flush_count"],
        "dir_commits": total["commits"],
        "file_pages": total["file_pages"],
        "global_depth": total["global_depth"],
    }
    db.close()
    return result


def summarize(results):
    lines = []
    header = (f"{'strategy':<10}{'skew':>6}{'splits':>8}{'data KB':>10}{'dir KB':>9}"
              f"{'max flush pgs':>14}{'max step ms':>13}{'steps':>7}{'commits':>9}")
    lines.append(header)
    for r in results:
        max_pages = max((s["max_step_dirty_pages"] for s in r["splits"]), default=0)
        max_ms = max((s["max_step_ms"] for s in r["splits"]), default=0.0)
        steps = sum(s["steps"] for s in r["splits"])
        lines.append(
            f"{r['strategy']:<10}{r['skew']:>6.2f}{len(r['splits']):>8}"
            f"{r['total_data_write_bytes'] / 1024:>10.1f}"
            f"{r['total_dir_write_bytes'] / 1024:>9.1f}"
            f"{max_pages:>14d}{max_ms:>13.3f}{steps:>7}{r['dir_commits']:>9}"
        )
    return "\n".join(lines)


def main():
    base = tempfile.mkdtemp(prefix="dhash-bench-")
    out = []
    try:
        for skew in (0.0, 0.6, 1.1):
            for strategy in ("whole", "segmented"):
                path = os.path.join(base, f"{strategy}-{skew}")
                out.append(run_strategy(path, strategy, skew, seed=23))
        print(summarize(out))

        print("\nwrite amplification (physical data bytes / logical live payload):")
        for r in out:
            logical = r["live_keys"] * 24
            wa = r["total_data_write_bytes"] / max(1, logical)
            print(f"  {r['strategy']:<10} s={r['skew']:.2f}  WA = {wa:6.2f}x")

        print("\npending-records curve, first split (skew=1.1):")
        for r in out:
            if r["skew"] == 1.1 and r["splits"]:
                curve = r["splits"][0]["pending_curve"]
                shown = curve if len(curve) <= 14 else curve[:7] + ["..."] + curve[-3:]
                print(f"  {r['strategy']:<10} {shown}")

        print("\nper-split max single-step flush (pages) / step time (ms), skew=1.1:")
        for r in out:
            if r["skew"] == 1.1:
                pages = [s["max_step_dirty_pages"] for s in r["splits"]]
                ms = [round(s["max_step_ms"], 3) for s in r["splits"]]
                print(f"  {r['strategy']:<10} pages={pages}")
                print(f"  {'':<10} ms   ={ms}")

        print("\nmigration-only cost (excludes foreground page rewrites):")
        print(f"  {'strategy':<10}{'skew':>6}{'mig KB':>10}{'mig ms':>10}{'records moved':>15}")
        for r in out:
            mig_bytes = sum(s["migration_bytes"] for s in r["splits"])
            mig_ms = sum(s["migration_ms"] for s in r["splits"])
            moved = sum(sum(1 for x in s["pending_curve"]) for s in r["splits"])
            print(f"  {r['strategy']:<10}{r['skew']:>6.2f}{mig_bytes / 1024:>10.1f}"
                  f"{mig_ms:>10.2f}{moved:>15}")

        os.makedirs("/workspace/reports", exist_ok=True)
        with open("/workspace/reports/benchmark.json", "w") as f:
            json.dump(out, f, indent=2)
        print("\nwrote /workspace/reports/benchmark.json")
    finally:
        shutil.rmtree(base, ignore_errors=True)


if __name__ == "__main__":
    main()
