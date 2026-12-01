"""Smoke test: basic KV, split, segmented migration and reference cross-check."""

import shutil
import sys
import tempfile

sys.path.insert(0, "/workspace")

from dhash import DiskHash
from dhash.workload import ReferenceMap, SkewedWorkload


def main():
    tmp = tempfile.mkdtemp(prefix="dhash-smoke-")
    try:
        db = DiskHash(tmp)
        ref = ReferenceMap()
        wl = SkewedWorkload(300, s=1.1, seed=1)

        ops = wl.ops(400, put=0.75, delete=0.1)
        split_count = 0
        for op in ops:
            ref.apply(db, op)
            # Trigger a split whenever some stable bucket crosses the threshold.
            if op[0] == "put":
                rows = db.bucket_report()
                full = next((r for r in rows if r["state"] == "STABLE"
                             and r["used_bytes"] > 0.6 * (4096 - 24)), None)
                if full is not None and not db.pending_migration():
                    db.split(full["slot"])
                    split_count += 1
                    # Migrate in small segments so reads/writes interleave.
                    while any(p["pending"] > 0 for p in db.pending_migration()):
                        db.migrate_segment(8)
                    db.finalize_split()

        mm = ref.check_full_scan(db, wl.keys)
        assert not mm, f"mismatches: {mm[:5]}"
        print(f"[ok] {len(ref.data)} live keys, {split_count} splits, all match reference")
        print(db.render_directory())
        print("stats:", db.stats())
        db.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
