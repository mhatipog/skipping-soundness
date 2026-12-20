"""Independent Parquet footer / page index / Bloom filter decoder for O9 (no library interpretation).

Thrift compact protocol into {field_id: value} dicts, following parquet.thrift field ids.
Also xxHash64 and the split-block Bloom filter membership test from the Parquet spec.
"""
import struct

# ------------------------------------------------------------------ thrift compact
STOP, TRUE, FALSE, BYTE, I16, I32, I64, DOUBLE, BINARY, LIST, SET, MAP, STRUCT = range(13)


class R:
    def __init__(self, buf, pos=0):
        self.b, self.p = buf, pos

    def byte(self):
        v = self.b[self.p]; self.p += 1; return v

    def varint(self):
        shift = res = 0
        while True:
            x = self.byte(); res |= (x & 0x7F) << shift; shift += 7
            if not x & 0x80:
                return res

    def zz(self):
        n = self.varint(); return (n >> 1) ^ -(n & 1)

    def value(self, t):
        if t == TRUE: return True
        if t == FALSE: return False
        if t == BYTE: v = self.byte(); return v - 256 if v > 127 else v
        if t in (I16, I32, I64): return self.zz()
        if t == DOUBLE: v = struct.unpack_from("<d", self.b, self.p)[0]; self.p += 8; return v
        if t == BINARY:
            n = self.varint(); v = bytes(self.b[self.p:self.p + n]); self.p += n; return v
        if t in (LIST, SET):
            h = self.byte(); n = h >> 4; et = h & 0x0F
            if n == 15: n = self.varint()
            if et in (TRUE, FALSE):
                return [self.byte() == 1 for _ in range(n)]
            return [self.value(et) for _ in range(n)]
        if t == MAP:
            n = self.varint()
            if n == 0: return {}
            h = self.byte(); kt, vt = h >> 4, h & 0x0F
            return {self.value(kt): self.value(vt) for _ in range(n)}
        if t == STRUCT: return self.struct()
        raise ValueError(f"thrift type {t} at {self.p}")

    def struct(self):
        out, last = {}, 0
        while True:
            h = self.byte()
            if h == STOP:
                return out
            t = h & 0x0F; d = h >> 4
            fid = last + d if d else self.zz()
            last = fid
            out[fid] = self.value(t)


def footer(data):
    assert data[-4:] == b"PAR1", "not parquet"
    n = struct.unpack_from("<I", data, len(data) - 8)[0]
    return R(data, len(data) - 8 - n).struct()


def struct_at(data, off):
    r = R(data, off); s = r.struct(); return s, r.p


# ------------------------------------------------------------------ schema helpers
PHYS = {0: "BOOLEAN", 1: "INT32", 2: "INT64", 3: "INT96", 4: "FLOAT", 5: "DOUBLE", 6: "BYTE_ARRAY", 7: "FIXED_LEN_BYTE_ARRAY"}
UINT_CONVERTED = {11, 12, 13, 14}


def leaves(fmd):
    """Flat schema only: list of dicts per top-level leaf column, in column-chunk order."""
    sch = fmd[2]
    out = []
    for el in sch[1:]:
        if el.get(5):  # num_children: nested, not supported here
            raise ValueError("nested schema not supported")
        lt = el.get(10) or {}
        unsigned = el.get(6) in UINT_CONVERTED or (10 in lt and lt[10].get(2) is False)
        dec = None
        if 5 in lt: dec = (lt[5].get(1, 0), lt[5].get(2))
        elif el.get(6) == 5: dec = (el.get(7, 0), el.get(8))
        out.append(dict(name=el[4].decode(), phys=PHYS[el[1]], tlen=el.get(2), unsigned=unsigned, decimal=dec,
                        float16=15 in lt, logical=lt, converted=el.get(6)))
    return out


def decode_stat(col, raw):
    """Stats bytes -> Python value comparable in the column's sort order."""
    p = col["phys"]
    if raw is None:
        return None
    if col["decimal"] is not None and p in ("BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY"):
        return int.from_bytes(raw, "big", signed=True)
    if p == "INT32": return struct.unpack("<I" if col["unsigned"] else "<i", raw)[0]
    if p == "INT64": return struct.unpack("<Q" if col["unsigned"] else "<q", raw)[0]
    if p == "FLOAT": return struct.unpack("<f", raw)[0]
    if p == "DOUBLE": return struct.unpack("<d", raw)[0]
    if p == "BOOLEAN": return bool(raw[0])
    if p == "FIXED_LEN_BYTE_ARRAY" and col["float16"]: return struct.unpack("<e", raw)[0]
    return bytes(raw)


def plain_bytes(col, v):
    """Plain encoding of one value, as hashed for the Bloom filter."""
    p = col["phys"]
    if p == "INT32": return struct.pack("<I", v) if col["unsigned"] else struct.pack("<i", v)
    if p == "INT64": return struct.pack("<Q", v) if col["unsigned"] else struct.pack("<q", v)
    if p == "FLOAT": return struct.pack("<f", v)
    if p == "DOUBLE": return struct.pack("<d", v)
    if p == "FIXED_LEN_BYTE_ARRAY":
        if col["decimal"] is not None: return v.to_bytes(col["tlen"], "big", signed=True)
        if col["float16"]: return struct.pack("<e", v)
        return v
    if p == "BYTE_ARRAY":
        if col["decimal"] is not None:
            n = max(1, (v.bit_length() + 8) // 8); return v.to_bytes(n, "big", signed=True)
        return v
    raise ValueError(p)


# ------------------------------------------------------------------ xxHash64 + split-block Bloom filter
M64 = (1 << 64) - 1
P1, P2, P3, P4, P5 = 11400714785074694791, 14029467366897019727, 1609587929392839161, 9650029242287828579, 2870177450012600261


def _rotl(x, r): return ((x << r) | (x >> (64 - r))) & M64
def _round(acc, inp): return (_rotl((acc + inp * P2) & M64, 31) * P1) & M64
def _merge(acc, v): return ((acc ^ _round(0, v)) * P1 + P4) & M64


def xxh64(data, seed=0):
    n, i = len(data), 0
    if n >= 32:
        v1, v2, v3, v4 = (seed + P1 + P2) & M64, (seed + P2) & M64, seed, (seed - P1) & M64
        while i <= n - 32:
            v1 = _round(v1, struct.unpack_from("<Q", data, i)[0]); v2 = _round(v2, struct.unpack_from("<Q", data, i + 8)[0])
            v3 = _round(v3, struct.unpack_from("<Q", data, i + 16)[0]); v4 = _round(v4, struct.unpack_from("<Q", data, i + 24)[0])
            i += 32
        h = (_rotl(v1, 1) + _rotl(v2, 7) + _rotl(v3, 12) + _rotl(v4, 18)) & M64
        for v in (v1, v2, v3, v4): h = _merge(h, v)
    else:
        h = (seed + P5) & M64
    h = (h + n) & M64
    while i + 8 <= n:
        h ^= _round(0, struct.unpack_from("<Q", data, i)[0]); h = (_rotl(h, 27) * P1 + P4) & M64; i += 8
    if i + 4 <= n:
        h ^= (struct.unpack_from("<I", data, i)[0] * P1) & M64; h = (_rotl(h, 23) * P2 + P3) & M64; i += 4
    while i < n:
        h ^= (data[i] * P5) & M64; h = (_rotl(h, 11) * P1) & M64; i += 1
    h ^= h >> 33; h = (h * P2) & M64; h ^= h >> 29; h = (h * P3) & M64; h ^= h >> 32
    return h


assert xxh64(b"") == 0xEF46DB3751D8E999, "xxh64 self-test"
SALT = [0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31]


def bloom_at(data, off):
    hdr, pos = struct_at(data, off)
    nbytes = hdr[1]
    return hdr, data[pos:pos + nbytes]


def bloom_contains(bitset, h):
    nblocks = len(bitset) // 32
    bi = ((h >> 32) * nblocks) >> 32
    key = h & 0xFFFFFFFF
    for i in range(8):
        bit = ((key * SALT[i]) & 0xFFFFFFFF) >> 27
        word = struct.unpack_from("<I", bitset, bi * 32 + i * 4)[0]
        if not (word >> bit) & 1:
            return False
    return True
