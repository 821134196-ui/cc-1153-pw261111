"""Binary formats and the 64-bit key hash."""

import struct

PAGE_SIZE = 4096
TOMBSTONE = 0xFFFF
_MASK64 = (1 << 64) - 1


def hash64(data: bytes, seed: int = 0) -> int:
    """64-bit mix (multiplicative hash + fmix64 finalizer)."""
    h = seed & _MASK64
    for b in data:
        h ^= b
        h = (h * 0x517CC1B727220A95) & _MASK64
    h ^= h >> 33
    h = (h * 0xFF51AFD7ED558CCD) & _MASK64
    h ^= h >> 33
    h = (h * 0xC4CEB9FE1A85EC53) & _MASK64
    h ^= h >> 33
    return h


def hash_bit(h: int, level: int) -> int:
    """Bit that selects child 0/1 when splitting at directory size 2**level."""
    return (h >> level) & 1


def pack_u16(x: int) -> bytes:
    return struct.pack(">H", x)


def pack_u32(x: int) -> bytes:
    return struct.pack(">I", x)


def pack_u64(x: int) -> bytes:
    return struct.pack(">Q", x)


def unpack_u16(b: bytes, off: int = 0) -> int:
    return struct.unpack_from(">H", b, off)[0]


def unpack_u32(b: bytes, off: int = 0) -> int:
    return struct.unpack_from(">I", b, off)[0]


def unpack_u64(b: bytes, off: int = 0) -> int:
    return struct.unpack_from(">Q", b, off)[0]
