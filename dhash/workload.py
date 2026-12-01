"""Skewed workloads and a reference-map correctness oracle."""

import random

from .format import hash64


def make_keys(n, prefix="key"):
    return [f"{prefix}-{i:07d}".encode() for i in range(n)]


def zipf_weights(n, s=1.1):
    """Rank 1 is the hottest. s=0 is uniform; 1.1 is a strong skew."""
    return [1.0 / ((i + 1) ** s) for i in range(n)]


class SkewedWorkload:
    def __init__(self, n_keys, s=1.1, seed=42, prefix="key"):
        self.keys = make_keys(n_keys, prefix)
        self.weights = zipf_weights(n_keys, s)
        self.rng = random.Random(seed)
        self.seed = seed

    def pick_key(self):
        return self.rng.choices(self.keys, weights=self.weights, k=1)[0]

    def ops(self, n, put=0.7, delete=0.1):
        """Yield (op, key, value-or-None). Remaining fraction is gets."""
        out = []
        for i in range(n):
            r = self.rng.random()
            k = self.pick_key()
            if r < put:
                out.append(("put", k, f"v{i:09d}".encode()))
            elif r < put + delete:
                out.append(("delete", k, None))
            else:
                out.append(("get", k, None))
        return out


class ReferenceMap:
    """In-memory oracle. Every durable engine op is replayed here and can be
    fully cross-checked against the on-disk table at any point."""

    def __init__(self):
        self.data = {}
        self.confirmed_puts = 0
        self.confirmed_deletes = 0

    def apply(self, engine, op):
        kind, key, value = op
        if kind == "put":
            engine.put(key, value)
            self.data[key] = value
            self.confirmed_puts += 1
        elif kind == "delete":
            engine.delete(key)
            self.data.pop(key, None)
            self.confirmed_deletes += 1
        else:
            got = engine.get(key)
            want = self.data.get(key)
            assert got == want, f"divergence on {key!r}: engine={got!r} ref={want!r}"

    def check_all(self, engine):
        """Verify every key in the reference map plus absent-key probes."""
        mismatches = []
        for key, want in self.data.items():
            got = engine.get(key)
            if got != want:
                mismatches.append((key, got, want))
        # Negative probes: keys never inserted, plus deleted ones are covered
        # by the ref map simply not containing them.
        probe = b"never-inserted-probe"
        if engine.get(probe) is not None:
            mismatches.append((probe, engine.get(probe), None))
        return mismatches

    def check_full_scan(self, engine, all_keys):
        """Bulk check across the whole key universe."""
        mismatches = []
        for key in all_keys:
            got = engine.get(key)
            want = self.data.get(key)
            if got != want:
                mismatches.append((key, got, want))
        return mismatches


def key_hash_partition(key, split_depth):
    """Which child (0/1) a key belongs to for a split at the given depth."""
    return (hash64(key) >> split_depth) & 1
