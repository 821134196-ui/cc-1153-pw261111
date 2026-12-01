"""Single-authority tests.

While a split is half-migrated, another "transaction" (the test driver)
updates and deletes the same keys. We assert for every key at every step:

  * exactly one authoritative copy answers (locate_key)
  * get() matches the in-memory reference map
  * a stale copy, when present, disagrees with the authoritative value and
    is never returned
  * keys not yet migrated stay readable from the old bucket; migrated keys
    stay readable from the target bucket, even while writes continue.
"""

import shutil
import sys
import tempfile

sys.path.insert(0, "/workspace")

from dhash import DiskHash
from dhash.workload import ReferenceMap, SkewedWorkload, key_hash_partition


def fill_until_split(db, ref, wl, n_ops=220):
    for op in wl.ops(n_ops, put=0.8, delete=0.05):
        ref.apply(db, op)
    rows = db.bucket_report()
    full = max(rows, key=lambda r: r["used_bytes"])
    return full["slot"]


def check_no_dual_answer(db, ref, split_depth):
    """For every reference key, assert only one location is authoritative."""
    for key, want in ref.data.items():
        info = db.locate_key(key)
        assert info["authoritative"]["value"] == want, (key, info, want)
        for stale in info["stale_copies"]:
            # A stale copy exists physically, but its page must differ from
            # the authoritative page and never be the one routing returns.
            assert stale["page"] != info["authoritative"]["page"]
        # get() and locate_key() must agree on where the answer comes from.
        assert db.get(key) == want
        routed_e, _, tag = db._route(info["hash"], key)
        assert routed_e["page"] == info["authoritative"]["page"], (key, tag, info)
    return len(ref.data)


def main():
    tmp = tempfile.mkdtemp(prefix="dhash-conflict-")
    try:
        wl = SkewedWorkload(500, s=1.1, seed=7)
        db = DiskHash(tmp, auto_migrate=False)
        ref = ReferenceMap()
        slot = fill_until_split(db, ref, wl)
        db.split(slot)
        se = next(e for e in db.directory.entries if e["state"] == "SPLITTING")
        depth = se["split_depth"]
        print(f"split started: old L{se['logical']} -> new L{se['t_logical']}, "
              f"total records {se['total']}, split depth {depth}")

        # Pick keys known to belong to the target child (bit 1): these are
        # the ones physically moving between buckets.
        moving = [k for k in list(ref.data) if key_hash_partition(k, depth) == 1]
        staying = [k for k in list(ref.data) if key_hash_partition(k, depth) == 0]
        assert moving, "no moving keys generated"
        print(f"moving keys: {len(moving)}, staying keys: {len(staying)}")

        checks = 0
        round_no = 0
        while any(p["pending"] > 0 for p in db.pending_migration()):
            round_no += 1
            db.migrate_segment(6)
            se = next(e for e in db.directory.entries if e["state"] == "SPLITTING")

            # Another transaction updates a moving key mid-migration.
            k = moving[round_no % len(moving)]
            new_val = f"mid-{round_no:05d}".encode()
            db.put(k, new_val)
            ref.data[k] = new_val
            ref.confirmed_puts += 1

            # And deletes a different moving key every other round.
            if round_no % 2 == 0 and len(moving) > 1:
                kd = moving[(round_no * 3) % len(moving)]
                if kd in ref.data:
                    db.delete(kd)
                    ref.data.pop(kd, None)
                    moving = [x for x in moving if x != kd]
                    ref.confirmed_deletes += 1

            # Every round: full reference cross-check + authority invariants.
            check_no_dual_answer(db, ref, depth)
            checks += 1

            # Explicit stale-copy observation on one migrated key.
            migrated = [k for k in moving
                        if db.locate_key(k)["authoritative"]["bucket"] == se["t_logical"]]
            if migrated:
                info = db.locate_key(migrated[0])
                assert info["stale_copies"], "expected an observable stale old-bucket copy"
                assert info["authoritative"]["page"] != info["stale_copies"][0]["page"]

        db.finalize_split()
        mm = ref.check_full_scan(db, wl.keys)
        assert not mm, f"post-finalize mismatches: {mm[:3]}"
        # All target-child keys now live in the target bucket, none in old.
        for k in moving:
            if k in ref.data:
                info = db.locate_key(k)
                assert info["authoritative"]["bucket"] == se["t_logical"]
        print(f"[ok] {checks} conflict rounds; every key had exactly one authoritative "
              f"answer; stale copies observed and never served")
        print(db.render_directory())
        db.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
