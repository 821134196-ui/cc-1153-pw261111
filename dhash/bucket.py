"""Bucket page codec.

A bucket is one 4 KiB page:

  +--------------------+ offset 0
  | magic      u32     |
  | logical_id u32     |
  | version    u32     |
  | used       u32     |   bytes used by the records region
  | crc        u32     |   CRC-32 of the 20 header bytes + records region
  +--------------------+ offset 24
  | records (packed)   |
  |  klen u16          |
  |  vlen u16 (FFFF = tombstone)
  |  hash u64          |
  |  key  klen bytes   |
  |  value vlen bytes  |
  |  ...               |
  +--------------------+

Records are append-only: an update or delete appends a new record whose key
matches; lookups scan from the end and take the first match. Old versions are
reclaimed when the bucket is rewritten, which happens naturally during
migration (and via full-rewrite compaction if a bucket fills with dead
records).
"""

import zlib
from dataclasses import dataclass

from .format import PAGE_SIZE, TOMBSTONE, pack_u16, pack_u32, pack_u64, unpack_u16, unpack_u32, unpack_u64

BUCKET_MAGIC = 0xB4C3_0001
BUCKET_HEADER = 20
BUCKET_CAPACITY = PAGE_SIZE - BUCKET_HEADER
# A stable bucket splits once its records region crosses this fraction.
SPLIT_THRESHOLD = 0.60


class BucketFull(Exception):
    pass


def record_size(key: bytes, value) -> int:
    # klen, vlen, hash prefix + key + value (tombs carry no value)
    return 12 + len(key) + (0 if value is None else len(value))


@dataclass
class Record:
    h: int
    key: bytes
    value: bytes  # None means tombstone


class Bucket:
    def __init__(self, logical_id, version, records=None):
        self.logical_id = logical_id
        self.version = version
        self.records = records or []

    # -- layout -----------------------------------------------------------

    def used(self):
        return sum(record_size(r.key, r.value) for r in self.records)

    def live_items(self):
        return [r for r in self.records if r.value is not None and self._latest(r.key) is r]

    def all_records(self):
        return list(self.records)

    def _latest(self, key):
        for r in reversed(self.records):
            if r.key == key:
                return r
        return None

    def lookup(self, h, key):
        """Return (value_bytes, versioned_record) or (None, record) for a
        tombstone; (None, None) means the key is absent from this bucket."""
        for r in reversed(self.records):
            if r.h == h and r.key == key:
                return r.value, r
        return None, None

    def put(self, h, key, value):
        if value is None:
            raise ValueError("use delete() for tombstones")
        need = record_size(key, value)
        if self.used() + need > BUCKET_CAPACITY:
            raise BucketFull(key)
        return Bucket(self.logical_id, self.version + 1, self.records + [Record(h, key, value)])

    def delete(self, h, key):
        need = record_size(key, None)
        if self.used() + need > BUCKET_CAPACITY:
            raise BucketFull(key)
        return Bucket(self.logical_id, self.version + 1, self.records + [Record(h, key, None)])

    def append_record(self, r: Record):
        need = record_size(r.key, r.value)
        if self.used() + need > BUCKET_CAPACITY:
            raise BucketFull(r.key)
        self.records.append(r)

    def needs_split(self):
        return self.used() > SPLIT_THRESHOLD * BUCKET_CAPACITY

    # -- codec ------------------------------------------------------------

    def encode(self):
        body = bytearray()
        for r in self.records:
            body += pack_u16(len(r.key))
            body += pack_u16(TOMBSTONE if r.value is None else len(r.value))
            body += pack_u64(r.h)
            body += r.key
            if r.value is not None:
                body += r.value
        used = len(body)
        head16 = pack_u32(BUCKET_MAGIC) + pack_u32(self.logical_id) + pack_u32(self.version) + pack_u32(used)
        crc = zlib.crc32(head16 + bytes(body)) & 0xFFFFFFFF
        header = head16 + pack_u32(crc)
        assert len(header) == BUCKET_HEADER
        page = bytearray(PAGE_SIZE)
        page[:BUCKET_HEADER] = header
        page[BUCKET_HEADER:BUCKET_HEADER + used] = body
        return bytes(page)
    @classmethod
    def decode(cls, page, expect_logical=None):
        if len(page) < BUCKET_HEADER:
            raise ValueError("short bucket page")
        magic = unpack_u32(page, 0)
        if magic != BUCKET_MAGIC:
            raise ValueError(f"bad bucket magic {magic:#x}")
        logical = unpack_u32(page, 4)
        if expect_logical is not None and logical != expect_logical:
            raise ValueError(f"bucket logical id {logical} != directory entry {expect_logical}")
        version = unpack_u32(page, 8)
        used = unpack_u32(page, 12)
        crc = unpack_u32(page, 16)
        head = page[:16]
        if (zlib.crc32(head + page[BUCKET_HEADER:BUCKET_HEADER + used]) & 0xFFFFFFFF) != crc:
            raise ValueError(f"bucket {logical} CRC mismatch")
        records = []
        off = BUCKET_HEADER
        end = BUCKET_HEADER + used
        while off < end:
            klen = unpack_u16(page, off)
            vlen = unpack_u16(page, off + 2)
            h = unpack_u64(page, off + 4)
            off += 12
            key = bytes(page[off:off + klen])
            off += klen
            if vlen == TOMBSTONE:
                records.append(Record(h, key, None))
            else:
                records.append(Record(h, key, bytes(page[off:off + vlen])))
                off += vlen
        return cls(logical, version, records)
