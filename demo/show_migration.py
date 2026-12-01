"""End-to-end demo: print the bucket directory and migration progress while a
split proceeds in segments, with foreground traffic interleaved.

Run: python3 -I demo/show_migration.py
"""

import shutil
import sys
import tempfile

sys.path.insert(0, "/workspace")

from dhash import DiskHash
from dhash.format import hash64
from dhash.workload import ReferenceMap, SkewedWorkload


def banner(title):
    print("\n" + "=" * 72)
    print(title)
    print("=" * 72)


def main():
    tmp = tempfile.mkdtemp(prefix="dhash-demo-")
    try:
        wl = SkewedWorkload(400, s=1.1, seed=3)
        db = DiskHash(tmp, sync=False, auto_migrate=False)
        ref = ReferenceMap()
        for op in wl.ops(260, put=0.85, delete=0.05):
            ref.apply(db, op)

        banner("BUCKET DIRECTORY BEFORE ANY SPLIT")
        print(db.render_directory())

        slot = max(
            (i for i, e in enumerate(db.directory.entries) if e["state"] == "STABLE"),
            key=lambda i: db._bucket_of(db.directory.entries[i]).used(),
        )
        db.split(slot)
        se = next(e for e in db.directory.entries if e["state"] == "SPLITTING")
        moving_key = next(
            k for k in ref.data if ((hash64(k) >> se["split_depth"]) & 1) == 1
        )

        banner("SPLIT STARTED: directory now carries SPLITTING + TARGET entries")
        print(db.render_directory())
        print(f"\nmigration progress: {db.pending_migration()}")

        round_no = 0
        while any(p["pending"] > 0 for p in db.pending_migration()):
            round_no += 1
            db.migrate_segment(6)
            # A second transaction updates a moving key every round.
            db.put(moving_key, f"concurrent-{round_no}".encode())
            ref.data[moving_key] = f"concurrent-{round_no}".encode()
            pm = db.pending_migration()[0]
            loc = db.locate_key(moving_key)
            print(f"\n-- segment {round_no}: cursor {pm['cursor']}/{pm['total']}, "
                  f"pending target records={pm['pending']}, "
                  f"scan {pm['scan_progress'] * 100:4.1f}%")
            print(f"   hot key authority -> bucket L{loc['authoritative']['bucket']} "
                  f"page {loc['authoritative']['page']}, "
                  f"stale copies={len(loc['stale_copies'])}")

        db.finalize_split()
        banner("SPLIT FINALIZED: all entries STABLE again, depths incremented")
        print(db.render_directory())

        mm = ref.check_full_scan(db, wl.keys)
        assert not mm, mm[:3]
        banner(f"REFERENCE CHECK: {len(ref.data)} live keys, 0 mismatches")
        stats = db.stats()
        print(f"data pages={stats['file_pages']}, data bytes written={stats['write_bytes']}, "
              f"directory commits={stats['commits']}")
        db.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
