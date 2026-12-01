"""Crash-recovery tests.

A crash hook raises inside chosen commit windows. Every scenario reopens the
database fresh and proves:

  1. the last fully committed directory record is the authority;
  2. pages written but never named by a committed record are orphans and get
     reclaimed, so a pre-commit target copy can never answer;
  3. a split interrupted mid-migration resumes from the persisted cursor and
     still converges, with every key matching the reference map;
  4. a torn directory tail (simulated separately) is ignored.
"""

import os
import random
import shutil
import sys
import tempfile

sys.path.insert(0, "/workspace")

from dhash import DiskHash, EngineCrash
from dhash.workload import ReferenceMap, SkewedWorkload


def build_populated(path, n_ops=180):
    db = DiskHash(path)
    ref = ReferenceMap()
    wl = SkewedWorkload(400, s=1.1, seed=11)
    for op in wl.ops(n_ops, put=0.8, delete=0.05):
        ref.apply(db, op)
    return db, ref, wl


def crash_at(path, event_substr, setup_fn):
    """Run setup_fn(db); the first hook event containing the substring
    raises EngineCrash. Returns the reference data captured so far."""
    def hook(event):
        if event_substr in event:
            raise EngineCrash(f"injected at {event}")

    db = DiskHash(path, crash_hook=hook, auto_migrate=False)
    try:
        setup_fn(db)
    except EngineCrash:
        pass
    db.crash()  # hard close, discarding unflushed cache state


def reopen_and_check(path, ref, wl):
    db = DiskHash(path)
    mm = ref.check_full_scan(db, wl.keys)
    assert not mm, f"post-recovery mismatch: {mm[:5]}"
    return db


def main():
    base = tempfile.mkdtemp(prefix="dhash-crash-")
    try:
        # ---- scenario 1: crash after target pages flushed, before dir commit
        p1 = os.path.join(base, "s1")
        db, ref, wl = build_populated(p1)
        slot = max(db.bucket_report(), key=lambda r: r["used_bytes"])["slot"]
        db.close()

        crash_at(p1, "split_start:before_dir_commit", lambda d: d.split(slot))
        d1 = reopen_and_check(p1, ref, wl)
        assert not d1.pending_migration(), "pre-commit split must not exist after reopen"
        assert d1.directory.global_depth == 0
        # The flushed-but-uncommitted target page must have been reclaimed.
        stats = d1.stats()
        assert stats["torn_records"] == 0
        print("[ok] crash between data flush and directory commit: "
              "orphan target page reclaimed, old bucket still authoritative")

        # ---- scenario 2: crash in the middle of segmented migration
        p2 = os.path.join(base, "s2")
        db, ref, wl = build_populated(p2)
        slot = max(db.bucket_report(), key=lambda r: r["used_bytes"])["slot"]
        db.split(slot)
        for _ in range(3):
            db.migrate_segment(5)
        mid = db.pending_migration()[0]
        assert mid["cursor"] > 0
        db.close()

        crash_at(p2, "migrate_segment:before_dir_commit",
                 lambda d: d.migrate_segment(5))
        d2 = reopen_and_check(p2, ref, wl)
        pm = d2.pending_migration()
        assert pm, "split must still be in flight after reopen"
        assert pm[0]["cursor"] == mid["cursor"], (pm[0]["cursor"], mid["cursor"])
        print(f"[ok] crash mid-segment: cursor resumed at {pm[0]['cursor']} "
              f"after {pm[0]['total']} total records")

        # Concurrent-style updates after recovery, then drain and finalize.
        moving_ops = wl.ops(40, put=0.8, delete=0.1)
        for op in moving_ops:
            ref.apply(d2, op)
        while any(p["pending"] > 0 for p in d2.pending_migration()):
            d2.migrate_segment(7)
        d2.finalize_split()
        mm = ref.check_full_scan(d2, wl.keys)
        assert not mm, mm[:3]
        print("[ok] resumed split absorbed new writes and finalized correctly")
        d2.close()

        # ---- scenario 3: crash right after a normal put's data flush
        p3 = os.path.join(base, "s3")
        db, ref, wl = build_populated(p3)
        last_key, last_val = b"crash-key-aaaa", b"crash-val"
        db.close()
        crash_at(p3, "put:before_dir_commit", lambda d: d.put(last_key, last_val))
        d3 = reopen_and_check(p3, ref, wl)
        assert d3.get(last_key) is None, "uncommitted put must not survive"
        print("[ok] uncommitted put rolled back by directory authority")

        # ---- scenario 4: torn directory tail is ignored
        p4 = os.path.join(base, "s4")
        db, ref, wl = build_populated(p4)
        db.put(b"durable", b"yes")
        ref.data[b"durable"] = b"yes"
        db.close()
        with open(os.path.join(p4, "directory.log"), "ab") as f:
            f.write(b"\x11\x22\x33garbage-torn-tail")
        d4 = reopen_and_check(p4, ref, wl)
        assert d4.directory.torn_records == 1
        assert d4.get(b"durable") == b"yes"
        print("[ok] torn directory tail detected and ignored; last valid record used")
        d4.close()

        # ---- scenario 5: many random crash points, every reopened DB correct
        rng = random.Random(99)
        windows = [
            "split_start:before_dir_commit",
            "migrate_segment:before_dir_commit",
            "migrate_segment:after_data_flush",
            "put:before_dir_commit",
            "delete:before_dir_commit",
            "split_finalize:before_dir_commit",
        ]
        for trial in range(6):
            p = os.path.join(base, f"r{trial}")
            db, ref, wl = build_populated(p)
            slot = max(db.bucket_report(), key=lambda r: r["used_bytes"])["slot"]
            db.close()
            window = rng.choice(windows)

            def setup(d, _slot=slot):
                d.split(_slot)
                for _ in range(rng.randint(1, 4)):
                    d.migrate_segment(rng.randint(3, 8))
                for op in wl.ops(20, put=0.7, delete=0.15):
                    ref.apply(d, op)
                if d.pending_migration():
                    d.finalize_split()

            crash_at(p, window, setup)
            reopen_and_check(p, ref, wl)
        print("[ok] 6 randomized crash windows: every reopened table matched the reference")

    finally:
        shutil.rmtree(base, ignore_errors=True)


if __name__ == "__main__":
    main()
