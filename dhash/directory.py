"""Append-only bucket directory (extensible hashing metadata).

The directory is the single source of truth for which pages belong to which
logical bucket, the local depth of every entry, and how far an in-flight
split has progressed. Each state change appends one framed, CRC-protected
record and fsyncs it. Recovery scans the file and keeps the last record that
fully validates; a torn tail (power loss mid-append) is ignored, restoring
the last committed state.

Frame:
  MAGIC u32 | seq u64 | payload_len u32 | crc32(payload) u32 | payload

Payload:
  global_depth u8 | entry_count u32 | free_count u32 | free_count*u32
  then one entry each, state byte first:
    STABLE (0) / TARGET (2): logical u32, page u32, version u32, depth u8
    SPLITTING (1): old pointer (4 words+depth), target pointer (3 words),
                   cursor u32, total u32, split_depth u8,
                   slot_count u16, old slots u32*, new slots u32*

TARGET entries are directory slots that already point at the new bucket
while the split is still migrating; SPLITTING entries still point at the old
bucket. Both kinds are upgraded to STABLE when the split finalizes.
"""

import os
import zlib

from .format import pack_u16, pack_u32, pack_u64, unpack_u16, unpack_u32, unpack_u64

DIR_MAGIC = 0xD12E_C011
STABLE = 0
SPLITTING = 1
TARGET = 2
_STATE_NAME = {STABLE: "STABLE", SPLITTING: "SPLITTING", TARGET: "TARGET"}
_STATE_CODE = {"STABLE": STABLE, "SPLITTING": SPLITTING, "TARGET": TARGET}


def _pack_ptr(e):
    return pack_u32(e["logical"]) + pack_u32(e["page"]) + pack_u32(e["version"]) + bytes([e["depth"]])


def _unpack_ptr(payload, off):
    logical = unpack_u32(payload, off)
    page = unpack_u32(payload, off + 4)
    version = unpack_u32(payload, off + 8)
    depth = payload[off + 12]
    return {"logical": logical, "page": page, "version": version, "depth": depth}, off + 13


class Directory:
    def __init__(self, path, sync=True):
        self.path = path
        self.sync = sync
        new = not os.path.exists(path)
        self.f = open(path, "ab+" if not new else "w+b")
        self.f.seek(0, os.SEEK_END)
        self.seq = 0
        self.global_depth = 0
        self.entries = []          # list of dicts
        self.free_pages = []       # reusable data pages
        self.write_bytes = 0
        self.fsync_count = 0
        self.valid_records = 0
        self.torn_records = 0
        if not new:
            self._load()

    # -- payload codec ----------------------------------------------------

    def _encode_payload(self, global_depth, entries, free_pages):
        out = bytearray(bytes([global_depth]))
        out += pack_u32(len(entries))
        out += pack_u32(len(free_pages))
        for p in free_pages:
            out += pack_u32(p)
        for e in entries:
            code = _STATE_CODE[e["state"]]
            out.append(code)
            if code in (STABLE, TARGET):
                out += _pack_ptr(e)
            else:
                out += _pack_ptr(e)
                out += pack_u32(e["t_logical"]) + pack_u32(e["tpage"]) + pack_u32(e["tversion"])
                out += pack_u32(e["cursor"]) + pack_u32(e["total"])
                out.append(e["split_depth"])
                k = len(e["old_slots"])
                out += pack_u16(k)
                for sl in e["old_slots"]:
                    out += pack_u32(sl)
                for sl in e["new_slots"]:
                    out += pack_u32(sl)
        return bytes(out)

    @staticmethod
    def _decode_payload(payload):
        off = 0
        global_depth = payload[off]
        off += 1
        n = unpack_u32(payload, off)
        free_n = unpack_u32(payload, off + 4)
        off += 8
        free_pages = [unpack_u32(payload, off + 4 * i) for i in range(free_n)]
        off += 4 * free_n
        entries = []
        for _ in range(n):
            code = payload[off]
            off += 1
            if code in (STABLE, TARGET):
                ptr, off = _unpack_ptr(payload, off)
                ptr["state"] = _STATE_NAME[code]
                entries.append(ptr)
            elif code == SPLITTING:
                ptr, off = _unpack_ptr(payload, off)
                t_logical = unpack_u32(payload, off)
                tpage = unpack_u32(payload, off + 4)
                tversion = unpack_u32(payload, off + 8)
                cursor = unpack_u32(payload, off + 12)
                total = unpack_u32(payload, off + 16)
                split_depth = payload[off + 20]
                k = unpack_u16(payload, off + 21)
                off += 23
                old_slots = [unpack_u32(payload, off + 4 * i) for i in range(k)]
                off += 4 * k
                new_slots = [unpack_u32(payload, off + 4 * i) for i in range(k)]
                off += 4 * k
                ptr.update(
                    state="SPLITTING",
                    t_logical=t_logical,
                    tpage=tpage,
                    tversion=tversion,
                    cursor=cursor,
                    total=total,
                    split_depth=split_depth,
                    old_slots=old_slots,
                    new_slots=new_slots,
                )
                entries.append(ptr)
            else:
                raise ValueError(f"unknown entry state {code}")
        return global_depth, entries, free_pages

    # -- append / scan ----------------------------------------------------

    def commit(self, global_depth, entries, free_pages):
        payload = self._encode_payload(global_depth, entries, free_pages)
        frame = (
            pack_u32(DIR_MAGIC)
            + pack_u64(self.seq + 1)
            + pack_u32(len(payload))
            + pack_u32(zlib.crc32(payload) & 0xFFFFFFFF)
            + payload
        )
        self.f.write(frame)
        self.f.flush()
        if self.sync:
            os.fsync(self.f.fileno())
            self.fsync_count += 1
        self.write_bytes += len(frame)
        self.seq += 1
        self.global_depth = global_depth
        self.entries = [dict(e) for e in entries]
        self.free_pages = list(free_pages)

    def _load(self):
        self.f.seek(0)
        blob = self.f.read()
        off = 0
        header = 4 + 8 + 4 + 4
        while off + header <= len(blob):
            magic = unpack_u32(blob, off)
            if magic != DIR_MAGIC:
                self.torn_records += 1
                break
            seq = unpack_u64(blob, off + 4)
            plen = unpack_u32(blob, off + 12)
            crc = unpack_u32(blob, off + 16)
            end = off + header + plen
            if end > len(blob):
                self.torn_records += 1
                break
            payload = blob[off + header:end]
            if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
                self.torn_records += 1
                break
            g, entries, free_pages = self._decode_payload(payload)
            self.global_depth = g
            self.entries = entries
            self.free_pages = free_pages
            self.seq = seq
            self.valid_records += 1
            off = end

    # -- lifecycle --------------------------------------------------------

    def crash(self):
        self.f.close()
        self.f = None

    def reopen(self):
        assert self.f is None
        self.f = open(self.path, "ab+")
        self.entries = []
        self.free_pages = []
        self.seq = 0
        self.global_depth = 0
        self.valid_records = 0
        self.torn_records = 0
        self._load()

    def close(self):
        self.f.close()
        self.f = None

    def stats(self):
        return {
            "dir_write_bytes": self.write_bytes,
            "dir_fsync_count": self.fsync_count,
            "commits": self.seq,
            "valid_records_on_disk": self.valid_records,
            "torn_records": self.torn_records,
        }
