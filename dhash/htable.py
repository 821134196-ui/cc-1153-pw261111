"""DiskHash engine.

Correctness rules implemented here:

1. The directory is the only authority. A bucket page not reachable from the
   last valid directory record is an orphan and is reclaimed into the free
   list at open() time (this is how a crash between "new bucket written" and
   "directory committed" resolves: the pre-commit copy can never answer).

2. During a split, every key has exactly one authoritative location. Records
   before the migration cursor have been moved and live only in the target
   bucket; records at/after the cursor still live only in the old bucket.
   locate_key() exposes this classification, including stale copies, so the
   "two buckets cannot both answer" rule is directly observable.

3. Every state change is: write/flush data pages (fsync) -> append directory
   record (fsync). A crash before the directory append leaves only orphan
   pages; a crash after it leaves a fully resumable split because the cursor
   is part of every commit.

4. Migration is idempotent: each moved record is taken from a physical cursor
   position and appended once; re-running after a crash re-scans only
   positions the last commit did not reach.
"""

import os

from .bucket import Bucket, BucketFull
from .directory import Directory
from .format import hash64, hash_bit
from .pagefile import PageFile


class EngineCrash(Exception):
    """Raised by the crash hook to simulate a process/power failure."""


class DiskHash:
    def __init__(self, dirpath, sync=True, crash_hook=None, auto_migrate=True):
        os.makedirs(dirpath, exist_ok=True)
        self.dirpath = dirpath
        self.data_path = os.path.join(dirpath, "data.pages")
        self.meta_path = os.path.join(dirpath, "directory.log")
        self.sync = sync
        self.crash_hook = crash_hook
        self.auto_migrate = auto_migrate
        self.pf = PageFile(self.data_path, sync=sync)
        self.directory = Directory(self.meta_path, sync=sync)
        self.bucket_cache = {}
        if self.directory.entries:
            self._reclaim_orphans()
        else:
            self._bootstrap()

    # -- crash hook -------------------------------------------------------

    def _hook(self, event):
        if self.crash_hook is not None:
            self.crash_hook(event)

    # -- bucket IO --------------------------------------------------------

    def _bucket_of(self, e):
        """Return the bucket addressed by an entry's own pointer."""
        return self._load_bucket(e["page"], e["logical"], e["version"])

    def _target_entry(self, e):
        for sl in e["new_slots"]:
            t = self.directory.entries[sl]
            if t["state"] == "TARGET":
                return t
        return None

    def _load_bucket(self, page, logical, version):
        if page in self.bucket_cache:
            return self.bucket_cache[page]
        raw = self.pf.read_page(page)
        b = Bucket.decode(raw, expect_logical=logical)
        if b.version != version:
            raise ValueError(
                f"version mismatch on page {page}: directory says v{version}, page says v{b.version}"
            )
        self.bucket_cache[page] = b
        return b

    def _alloc_page(self):
        if self.directory.free_pages:
            return self.directory.free_pages.pop()
        return self.pf.alloc_page()

    def _write_bucket(self, bucket):
        page = self._alloc_page()
        self.pf.write_page(page, bucket.encode())
        return page

    def _commit(self, entries, free_pages, event):
        """Data flush + fsync, crash window, then directory commit."""
        self._hook(event + ":before_data_flush")
        self.pf.flush()
        self._hook(event + ":after_data_flush")
        self._hook(event + ":before_dir_commit")
        self.directory.commit(self.directory.global_depth, entries, free_pages)
        self._hook(event + ":after_dir_commit")
        # All page->bucket identity changes happen through directory commits.
        self.bucket_cache.clear()
        self.pf.trim_cache()

    def _bootstrap(self):
        b = Bucket(logical_id=0, version=1)
        page = self.pf.alloc_page()
        self.pf.write_page(page, b.encode())
        entry = {"state": "STABLE", "logical": 0, "page": page, "version": 1, "depth": 0}
        self._commit([entry], [], "bootstrap")

    def _reclaim_orphans(self):
        used = set()
        for e in self.directory.entries:
            used.add(e["page"])
            if e["state"] == "SPLITTING":
                used.add(e["tpage"])
        orphans = [p for p in range(1, self.pf.file_pages) if p not in used]
        if orphans:
            self.directory.free_pages.extend(orphans)
            self.directory.commit(
                self.directory.global_depth, self.directory.entries, self.directory.free_pages
            )

    # -- directory helpers ------------------------------------------------

    def _slots_for_logical(self, logical):
        out = []
        for i, e in enumerate(self.directory.entries):
            if e["state"] == "SPLITTING":
                if e["logical"] == logical or e["t_logical"] == logical:
                    out.append(i)
            elif e["logical"] == logical:
                out.append(i)
        return out

    def _referenced_pages(self, entries=None):
        """All data pages reachable from a candidate directory state."""
        entries = self.directory.entries if entries is None else entries
        used = set()
        for e in entries:
            used.add(e["page"])
            if e["state"] == "SPLITTING":
                used.add(e["tpage"])
        return used

    def _release(self, pages):
        """Free only pages that no directory entry references anymore."""
        used = self._referenced_pages()
        for p in pages:
            if p not in used and p not in self.directory.free_pages:
                self.directory.free_pages.append(p)

    def _update_pointer(self, logical, page, version):
        for i in self._slots_for_logical(logical):
            e = self.directory.entries[i]
            if e["state"] == "SPLITTING" and e["t_logical"] == logical:
                e["tpage"], e["tversion"] = page, version
            elif e["logical"] == logical:
                e["page"], e["version"] = page, version

    def _commit_rewrite(self, bucket, old_page, event):
        new_page = self._write_bucket(bucket)
        self._update_pointer(bucket.logical_id, new_page, bucket.version)
        self._release([old_page])
        self._commit(self.directory.entries, self.directory.free_pages, event)
        return new_page

    def _compact(self, bucket, event):
        latest = {}
        for r in bucket.records:
            if r.value is None:
                latest.pop(r.key, None)
            else:
                latest[r.key] = r
        fresh = Bucket(bucket.logical_id, bucket.version + 1, list(latest.values()))
        # current page for this logical:
        slots = self._slots_for_logical(bucket.logical_id)
        any_e = self.directory.entries[slots[0]]
        cur_page = (
            any_e["tpage"]
            if any_e["state"] == "SPLITTING" and any_e["t_logical"] == bucket.logical_id
            else any_e["page"]
        )
        return self._commit_rewrite(fresh, cur_page, event)

    # -- routing ----------------------------------------------------------

    def _slot(self, h):
        return h % len(self.directory.entries)

    def _owning_split(self, e):
        """For a TARGET slot, find the SPLITTING entry that names it."""
        for x in self.directory.entries:
            if x["state"] == "SPLITTING" and e["logical"] == x["t_logical"]:
                return x
        return None

    def _route(self, h, key):
        """Return (entry, bucket, location_tag) for a read.

        Authority rule during a split, keyed by the split bit of the *current*
        hash (hash bits never change for a key; bit-0 versions in the old
        bucket are stale copies left by a pre-split update):

          bit 0 -> the old bucket always owns the key.
          bit 1 -> the target bucket is consulted first; if it has no record
                   yet, the key is still in the old bucket (a newer version
                   appended after the cursor, or a record the scan has not
                   reached). This makes exactly one bucket answer per key.
        """
        e = self.directory.entries[self._slot(h)]
        if e["state"] == "STABLE":
            return e, self._bucket_of(e), ("STABLE", e["logical"])
        se = e if e["state"] == "SPLITTING" else self._owning_split(e)
        if hash_bit(h, se["split_depth"]) == 0:
            return se, self._bucket_of(se), ("OLD", se["logical"])
        t = self._target_entry(se)
        target = self._load_bucket(t["page"], t["logical"], t["version"])
        if target.lookup(h, key)[1] is not None:
            return t, target, ("TARGET", t["logical"])
        return se, self._bucket_of(se), ("OLD", se["logical"])

    # -- public KV API ----------------------------------------------------

    def get(self, key):
        if isinstance(key, str):
            key = key.encode()
        h = hash64(key)
        _, bucket, _ = self._route(h, key)
        value, rec = bucket.lookup(h, key)
        if rec is None or value is None:
            return None
        return value

    def put(self, key, value):
        if isinstance(key, str):
            key = key.encode()
        if isinstance(value, str):
            value = value.encode()
        h = hash64(key)
        e, _, tag = self._route(h, key)

        if tag[0] == "TARGET":
            tb = self._load_bucket(e["page"], e["logical"], e["version"])
            try:
                tb2 = tb.put(h, key, value)
            except BucketFull:
                self._compact(tb, "compact_target")
                e2, _, _ = self._route(h, key)
                tb = self._load_bucket(e2["page"], e2["logical"], e2["version"])
                tb2 = tb.put(h, key, value)
                e = e2
            self._commit_rewrite(tb2, e["page"], "put_target")
            return

        bucket = self._bucket_of(e)
        try:
            nb = bucket.put(h, key, value)
        except BucketFull:
            self._compact(bucket, "compact_old")
            bucket = self._bucket_of(e)
            nb = bucket.put(h, key, value)
        new_page = self._write_bucket(nb)
        self._update_pointer(nb.logical_id, new_page, nb.version)
        self._release([e["page"]])
        # A record appended to a splitting old bucket must remain visible to
        # the migration scan, so total tracks the bucket's current size.
        if e["state"] == "SPLITTING":
            for idx in e["old_slots"]:
                self.directory.entries[idx]["total"] = len(nb.records)
        self._commit(self.directory.entries, self.directory.free_pages, "put")

        if self.auto_migrate:
            cur = self.directory.entries[self._slot(h)]
            if cur["state"] == "SPLITTING" and cur["total"] and cur["cursor"] < cur["total"]:
                try:
                    self.migrate_segment(4)
                except BucketFull:
                    pass

    def delete(self, key):
        if isinstance(key, str):
            key = key.encode()
        h = hash64(key)
        e, _, tag = self._route(h, key)
        if tag[0] == "TARGET":
            tb = self._load_bucket(e["page"], e["logical"], e["version"])
            tb2 = tb.delete(h, key)
            self._commit_rewrite(tb2, e["page"], "delete_target")
            return
        bucket = self._bucket_of(e)
        try:
            nb = bucket.delete(h, key)
        except BucketFull:
            self._compact(bucket, "compact_old")
            bucket = self._bucket_of(e)
            nb = bucket.delete(h, key)
        new_page = self._write_bucket(nb)
        self._update_pointer(nb.logical_id, new_page, nb.version)
        self._release([e["page"]])
        if e["state"] == "SPLITTING":
            for idx in e["old_slots"]:
                self.directory.entries[idx]["total"] = len(nb.records)
        self._commit(self.directory.entries, self.directory.free_pages, "delete")

    def locate_key(self, key):
        """Inspect where a key currently lives and which copies are stale."""
        if isinstance(key, str):
            key = key.encode()
        h = hash64(key)
        slot = self._slot(h)
        raw_e = self.directory.entries[slot]
        info = {"hash": h, "slot": slot, "entry_state": raw_e["state"]}
        if raw_e["state"] == "STABLE":
            b = self._bucket_of(raw_e)
            v, rec = b.lookup(h, key)
            info["authoritative"] = {
                "bucket": raw_e["logical"], "page": raw_e["page"],
                "value": None if rec is None else v,
                "tombstone": rec is not None and v is None,
                "absent": rec is None,
            }
            info["stale_copies"] = []
            return info

        # Both SPLITTING and TARGET slots are resolved against the owning
        # split entry. The split bit decides authority, not record index:
        # a key's hash never changes, so bit-1 keys belong to the target as
        # soon as a record exists there, otherwise they remain in the old
        # bucket until the scan reaches their latest version.
        se = raw_e if raw_e["state"] == "SPLITTING" else self._owning_split(raw_e)
        t = self._target_entry(se)
        old = self._bucket_of(se)
        target = self._load_bucket(t["page"], t["logical"], t["version"])
        ov, orec = old.lookup(h, key)
        tv, trec = target.lookup(h, key)
        if hash_bit(h, se["split_depth"]) == 1 and trec is not None:
            auth = {"bucket": t["logical"], "page": t["page"], "value": tv,
                    "tombstone": tv is None, "absent": False}
        elif orec is not None:
            auth = {"bucket": se["logical"], "page": se["page"], "value": ov,
                    "tombstone": ov is None, "absent": False}
        else:
            auth = {"bucket": se["logical"], "page": se["page"], "value": None,
                    "tombstone": False, "absent": True}
        info["authoritative"] = auth
        stale = []
        if trec is not None and orec is not None and auth["bucket"] == t["logical"]:
            stale.append({"bucket": se["logical"], "page": se["page"], "value": ov,
                          "reason": "superseded: target bucket holds the current version"})
        info["stale_copies"] = stale
        info["cursor"] = se["cursor"]
        info["total"] = len(old.records)
        return info

    # -- split & migration ------------------------------------------------

    def split(self, slot=None):
        if any(e["state"] == "SPLITTING" for e in self.directory.entries):
            raise RuntimeError("a split is already in flight")
        if slot is None:
            # pick the fullest stable bucket
            candidates = [i for i, e in enumerate(self.directory.entries) if e["state"] == "STABLE"]
            slot = max(candidates, key=lambda i: self._bucket_of(self.directory.entries[i]).used())
        e = self.directory.entries[slot]
        if e["state"] != "STABLE":
            raise RuntimeError(f"slot {slot} is not STABLE")
        old = self._bucket_of(e)
        d = e["depth"]
        g = self.directory.global_depth
        entries = [dict(x) for x in self.directory.entries]

        if d == g:
            old_n = len(entries)
            entries = entries + [dict(x) for x in entries]
            g += 1
        # A depth-d bucket owns slots sharing its low d bits: stride 2^d,
        # 2^(g-d) aliases. The split assigns bit d = 0 slots to the old
        # bucket and their partners (s + 2^d) to the new target bucket.
        aliases = [i for i, x in enumerate(entries) if x["logical"] == e["logical"]]
        old_slots = [i for i in aliases if ((i >> d) & 1) == 0]
        new_slots = [i + (1 << d) for i in old_slots]
        assert sorted(old_slots + new_slots) == sorted(aliases)

        t_logical = 1 + max(x["logical"] for x in entries)
        target = Bucket(t_logical, 1)
        tpage = self._write_bucket(target)

        split_entry = {
            "state": "SPLITTING",
            "logical": e["logical"], "page": e["page"], "version": e["version"], "depth": d,
            "t_logical": t_logical, "tpage": tpage, "tversion": 1,
            "cursor": 0, "total": len(old.records), "split_depth": d,
            "old_slots": old_slots, "new_slots": new_slots,
        }
        for i in old_slots:
            entries[i] = dict(split_entry)
        for i in new_slots:
            entries[i] = {
                "state": "TARGET", "logical": t_logical,
                "page": tpage, "version": 1, "depth": d + 1,
            }
        self.directory.global_depth = g
        self._commit(entries, self.directory.free_pages, "split_start")

    def migrate_segment(self, max_records):
        """Move up to `max_records` old-bucket records to the target.

        Returns the number of records scanned (0 means nothing pending).
        Both buckets are reloaded from the directory at segment entry, so a
        segment never overwrites a target page another transaction committed.
        """
        se = next((e for e in self.directory.entries if e["state"] == "SPLITTING"), None)
        if se is None:
            return 0
        old = self._bucket_of(se)
        # Latest physical index of each key present in the old bucket.
        latest_idx = {}
        for idx, r in enumerate(old.records):
            latest_idx[r.key] = idx
        start = se["cursor"]
        scanned = 0
        moved = 0
        i = start
        pending_records = []
        while i < len(old.records) and scanned < max_records:
            r = old.records[i]
            bit1 = hash_bit(r.h, se["split_depth"]) == 1
            if bit1 and latest_idx.get(r.key) == i:
                # Latest physical version of a target-child key: propagate
                # both values and tombstones, otherwise a delete could not
                # reach a copy that already moved to the target.
                pending_records.append(r)
                moved += 1
            scanned += 1
            i += 1
        new_cursor = i
        if moved:
            # Reload the authoritative target right before applying, picking
            # up any page replacement caused by concurrent puts/compaction.
            t = self._target_entry(se)
            target = self._load_bucket(t["page"], t["logical"], t["version"])
            for r in pending_records:
                try:
                    target.append_record(r)
                except BucketFull:
                    self._compact(target, "compact_target_mid_migration")
                    t = self._target_entry(se)
                    target = self._load_bucket(t["page"], t["logical"], t["version"])
                    target.append_record(r)
            target.version += 1
            tpage = self._write_bucket(target)
            # Keep every reference to the target bucket (TARGET slots and the
            # cached pointer inside SPLITTING entries) in one commit.
            for idx in se["new_slots"]:
                te = self.directory.entries[idx]
                te["page"], te["version"] = tpage, target.version
            for idx in se["old_slots"]:
                oe = self.directory.entries[idx]
                oe["tpage"], oe["tversion"] = tpage, target.version
            self._release([t["page"]])
        for idx in se["old_slots"]:
            self.directory.entries[idx]["cursor"] = new_cursor
            self.directory.entries[idx]["total"] = len(old.records)
        self._commit(self.directory.entries, self.directory.free_pages, "migrate_segment")
        return scanned

    def finalize_split(self):
        se = next((e for e in self.directory.entries if e["state"] == "SPLITTING"), None)
        if se is None:
            return
        # One last segment drains everything remaining.
        if se["cursor"] < len(self._bucket_of(se).records):
            self.migrate_segment(len(self._bucket_of(se).records))
            se = next(e for e in self.directory.entries if e["state"] == "SPLITTING")

        old = self._bucket_of(se)
        t = self._target_entry(se)
        target = self._load_bucket(t["page"], t["logical"], t["version"])
        target_keys = {r.key for r in target.records}

        # Rewrite the old bucket. Bit-0 keys stay here. A bit-1 key is only
        # dropped when the target bucket already holds a record for it; a
        # bit-1 record that never reached the scan (e.g. appended late) is
        # forwarded to the target here instead of being silently lost.
        keep = {}
        late_records = []
        for r in old.records:
            if hash_bit(r.h, se["split_depth"]) == 0:
                if r.value is None:
                    keep.pop(r.key, None)
                else:
                    keep[r.key] = r
            elif r.key not in target_keys:
                late_records.append(r)
        if late_records:
            for r in late_records:
                try:
                    target.append_record(r)
                except BucketFull:
                    self._compact(target, "compact_target_finalize")
                    t = self._target_entry(se)
                    target = self._load_bucket(t["page"], t["logical"], t["version"])
                    target.append_record(r)
            target.version += 1
            tpage = self._write_bucket(target)
            for idx in se["new_slots"]:
                self.directory.entries[idx]["page"] = tpage
                self.directory.entries[idx]["version"] = target.version
            for idx in se["old_slots"]:
                self.directory.entries[idx]["tpage"] = tpage
                self.directory.entries[idx]["tversion"] = target.version
            self._release([t["page"]])

        compacted_old = Bucket(se["logical"], se["version"] + 1, list(keep.values()))
        new_old_page = self._write_bucket(compacted_old)

        entries = self.directory.entries
        for i in se["old_slots"]:
            entries[i] = {
                "state": "STABLE", "logical": se["logical"],
                "page": new_old_page, "version": compacted_old.version,
                "depth": se["split_depth"] + 1,
            }
        for i in se["new_slots"]:
            x = entries[i]
            entries[i] = {
                "state": "STABLE", "logical": se["t_logical"],
                "page": x["page"], "version": x["version"],
                "depth": se["split_depth"] + 1,
            }
        self._release([se["page"]])
        self._commit(entries, self.directory.free_pages, "split_finalize")

    def maybe_split(self, threshold_frac=0.6):
        """Start a split on the fullest over-threshold stable bucket, if any."""
        if any(e["state"] == "SPLITTING" for e in self.directory.entries):
            return False
        rows = self.bucket_report()
        candidates = [r for r in rows if r["state"] == "STABLE"]
        if not candidates:
            return False
        fullest = max(candidates, key=lambda r: r["used_bytes"])
        from .bucket import BUCKET_CAPACITY
        if fullest["used_bytes"] <= threshold_frac * BUCKET_CAPACITY:
            return False
        self.split(fullest["slot"])
        return True

    def migrate_all(self, segment_size):
        steps = 0
        while any(e["state"] == "SPLITTING" for e in self.directory.entries):
            n = self.migrate_segment(segment_size)
            steps += 1
            if n == 0:
                break
        self.finalize_split()
        return steps

    # -- introspection ----------------------------------------------------

    def _split_progress(self, e):
        """Physical scan progress and the records still due in the target."""
        old = self._bucket_of(e)
        latest_idx = {}
        for idx, r in enumerate(old.records):
            latest_idx[r.key] = idx
        pending = 0
        for i in range(e["cursor"], len(old.records)):
            r = old.records[i]
            if hash_bit(r.h, e["split_depth"]) == 1 and latest_idx.get(r.key) == i:
                pending += 1
        scanned_frac = (e["cursor"] / len(old.records)) if old.records else 1.0
        return pending, scanned_frac

    def pending_migration(self):
        out = []
        for e in self.directory.entries:
            if e["state"] == "SPLITTING":
                pending, frac = self._split_progress(e)
                out.append({
                    "logical": e["logical"],
                    "target": e["t_logical"],
                    "cursor": e["cursor"],
                    "total": len(self._bucket_of(e).records),
                    "pending": pending,
                    "scan_progress": frac,
                    "old_slots": list(e["old_slots"]),
                    "new_slots": list(e["new_slots"]),
                })
        return out

    def bucket_report(self):
        seen = set()
        rows = []
        for slot, e in enumerate(self.directory.entries):
            key = (e["logical"], e["page"])
            if key in seen:
                continue
            seen.add(key)
            b = self._bucket_of(e)
            live = b.live_items()
            row = {
                "slot": slot,
                "logical": e["logical"],
                "state": e["state"],
                "depth": e["depth"],
                "page": e["page"],
                "version": e["version"],
                "records": len(b.records),
                "live_keys": len(live),
                "used_bytes": b.used(),
            }
            if e["state"] == "SPLITTING":
                row.update(
                    target_logical=e["t_logical"], target_page=e["tpage"],
                    cursor=e["cursor"], total=e["total"],
                    split_depth=e["split_depth"],
                    old_slots=list(e["old_slots"]), new_slots=list(e["new_slots"]),
                )
            rows.append(row)
        return rows

    def render_directory(self):
        lines = []
        g = self.directory.global_depth
        lines.append(f"global depth = {g}, directory slots = {len(self.directory.entries)}")
        for slot, e in enumerate(self.directory.entries):
            if e["state"] == "SPLITTING":
                lines.append(
                    f"  slot {slot:3d} -> SPLITTING bucket L{e['logical']} page {e['page']} v{e['version']} "
                    f"(depth {e['depth']}), target L{e['t_logical']} page {e['tpage']}, "
                    f"cursor {e['cursor']}/{e['total']} "
                    f"({e['cursor'] * 100 // max(1, e['total'])}%), "
                    f"old slots {e['old_slots']} new slots {e['new_slots']}"
                )
            else:
                alias = [i for i, x in enumerate(self.directory.entries)
                         if x["logical"] == e["logical"] and i != slot]
                tag = "TARGET" if e["state"] == "TARGET" else "STABLE"
                lines.append(
                    f"  slot {slot:3d} -> {tag:8s} bucket L{e['logical']} page {e['page']} "
                    f"v{e['version']} depth {e['depth']}" + (f"  aliases={alias}" if alias else "")
                )
        return "\n".join(lines)

    # -- lifecycle --------------------------------------------------------

    def crash(self):
        self.pf.crash()
        self.directory.crash()

    def close(self):
        self.pf.close()
        self.directory.close()

    def stats(self):
        s = self.pf.stats()
        s.update(self.directory.stats())
        s["global_depth"] = self.directory.global_depth
        s["directory_slots"] = len(self.directory.entries)
        return s
