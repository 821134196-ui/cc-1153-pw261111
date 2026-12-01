"""Paged data file.

A small write-back page cache sits in front of the file. Every DiskHash
"commit" flushes dirty data pages and fsyncs before the directory commit is
appended, so a directory entry always names pages whose bytes are durable.

write_bytes() accounts every byte physically written, including bytes that
overwrite a page that had never been flushed. read_bytes() counts bytes that
miss the cache; cached reads cost nothing, which is the point of the cache.

crash() throws away dirty pages and closes the file, modelling a power loss:
everything not previously flushed+fsynced is gone. reopen() then re-reads
from disk.
"""

import os

from .format import PAGE_SIZE


class PageFile:
    def __init__(self, path, page_size=PAGE_SIZE, sync=True):
        self.path = path
        self.page_size = page_size
        self.sync = sync
        new = not os.path.exists(path)
        self.f = open(path, "r+b" if not new else "w+b")
        if new:
            # Pre-allocate page 0 as a file header; data pages start at 1.
            self.f.write(b"\x00" * page_size)
            if sync:
                self.f.flush()
                os.fsync(self.f.fileno())
        self.f.seek(0, os.SEEK_END)
        self.file_pages = max(1, self.f.tell() // page_size)
        # page_no -> bytearray; only holds recently touched pages
        self.cache = {}
        self.dirty = set()
        self.write_bytes = 0
        self.flush_count = 0
        self.fsync_count = 0
        self.read_bytes = 0
        self.cache_hits = 0
        self.last_flush_pages = 0

    # -- cache / IO -------------------------------------------------------

    def _load(self, page_no):
        if page_no in self.cache:
            self.cache_hits += 1
            return self.cache[page_no]
        if page_no >= self.file_pages:
            raise ValueError(f"read past end: page {page_no}")
        with open(self.path, "rb") as rf:
            rf.seek(page_no * self.page_size)
            raw = rf.read(self.page_size)
        self.read_bytes += len(raw)
        buf = bytearray(raw)
        self.cache[page_no] = buf
        return buf

    def read_page(self, page_no):
        return bytes(self._load(page_no))

    def write_page(self, page_no, data):
        assert len(data) == self.page_size
        buf = bytearray(data)
        self.cache[page_no] = buf
        self.dirty.add(page_no)

    def alloc_page(self):
        page_no = self.file_pages
        self.file_pages += 1
        # A fresh zeroed page in the cache; real bytes land at flush time.
        self.cache[page_no] = bytearray(self.page_size)
        self.dirty.add(page_no)
        return page_no

    def flush(self):
        """Write all dirty pages (in page order) and optionally fsync."""
        if not self.dirty:
            self.last_flush_pages = 0
            return 0
        written = 0
        for page_no in sorted(self.dirty):
            buf = self.cache[page_no]
            self.f.seek(page_no * self.page_size)
            self.f.write(bytes(buf))
            written += self.page_size
        self.last_flush_pages = len(self.dirty)
        self.dirty.clear()
        self.f.flush()
        if self.sync:
            os.fsync(self.f.fileno())
            self.fsync_count += 1
        self.write_bytes += written
        self.flush_count += 1
        return written

    def trim_cache(self, keep=64):
        """Drop clean pages beyond `keep` (LRU-ish; FIFO eviction)."""
        if len(self.cache) <= keep:
            return
        clean = [p for p in self.cache if p not in self.dirty]
        for p in clean[: len(clean) - keep]:
            del self.cache[p]

    # -- crash / close ----------------------------------------------------

    def crash(self):
        """Simulate power loss: discard unflushed writes, hard close."""
        self.dirty.clear()
        self.cache.clear()
        self.f.close()
        self.f = None

    def reopen(self):
        assert self.f is None, "call crash() or close() first"
        self.f = open(self.path, "r+b")
        self.f.seek(0, os.SEEK_END)
        self.file_pages = self.f.tell() // self.page_size
        self.cache = {}
        self.dirty = set()

    def close(self):
        self.flush()
        self.f.close()
        self.f = None

    def stats(self):
        return {
            "write_bytes": self.write_bytes,
            "read_bytes": self.read_bytes,
            "flush_count": self.flush_count,
            "fsync_count": self.fsync_count,
            "cache_hits": self.cache_hits,
            "file_pages": self.file_pages,
        }
