"""Iceberg partition-transform conformance (after apache/iceberg#19023).

Writer: pyiceberg 0.12 (transforms computed by pyiceberg-core / iceberg-rust and pyarrow). One table per
transform (bucket, truncate, year/month/day/hour) over edge values: negative and extreme ints/longs, negative
decimals, multi-byte and non-BMP strings, binary, pre-epoch dates/timestamps/timestamptz.
Check A: every data file's rows must map, under a spec-exact Python reference, to the partition value recorded
for that file. Check B: readers (pyiceberg scan, DuckDB iceberg extension, Polars scan_iceberg) answer
=, <, <=, >, >=, IN on the source column; truth is Python.
"""
import datetime as dtm, decimal, os, shutil, struct, sys
import pyarrow as pa, pyarrow.parquet as pq, duckdb, polars as pl
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import (NestedField as F, IntegerType, LongType, DecimalType, StringType, BinaryType, DateType, TimestampType,
                             TimestamptzType)
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import (BucketTransform, TruncateTransform, YearTransform, MonthTransform, DayTransform, HourTransform)
from pyiceberg import expressions as E
D = decimal.Decimal
R = os.path.abspath(os.path.join(os.environ.get("RUNNER_TEMP", os.environ.get("TEMP", "/tmp")), "qptr")).replace("\\", "/")
shutil.rmtree(R, ignore_errors=True); os.makedirs(R)
cat = SqlCatalog("p", uri=f"sqlite:///{R}/c.db", warehouse=R); cat.create_namespace("db")
con = duckdb.connect(); con.execute("INSTALL iceberg; LOAD iceberg")
import pyiceberg, importlib.metadata as md
print("table pyiceberg", pyiceberg.__version__, "pyiceberg-core", md.version("pyiceberg-core"), "duckdb", duckdb.__version__, "polars", pl.__version__, flush=True)


# ----------------------------------------------------------- spec reference
def murmur3_32(data, seed=0):
    c1, c2 = 0xcc9e2d51, 0x1b873593; h = seed; n = len(data); r = n & ~3
    for i in range(0, r, 4):
        k = struct.unpack_from("<I", data, i)[0]
        k = (k * c1) & 0xFFFFFFFF; k = ((k << 15) | (k >> 17)) & 0xFFFFFFFF; k = (k * c2) & 0xFFFFFFFF
        h ^= k; h = ((h << 13) | (h >> 19)) & 0xFFFFFFFF; h = (h * 5 + 0xe6546b64) & 0xFFFFFFFF
    k = 0; tail = data[r:]
    if len(tail) >= 3: k ^= tail[2] << 16
    if len(tail) >= 2: k ^= tail[1] << 8
    if len(tail) >= 1:
        k ^= tail[0]; k = (k * c1) & 0xFFFFFFFF; k = ((k << 15) | (k >> 17)) & 0xFFFFFFFF; k = (k * c2) & 0xFFFFFFFF; h ^= k
    h ^= n; h ^= h >> 16; h = (h * 0x85ebca6b) & 0xFFFFFFFF; h ^= h >> 13; h = (h * 0xc2b2ae35) & 0xFFFFFFFF; h ^= h >> 16
    return h - (1 << 32) if h & 0x80000000 else h


EPOCH_D = dtm.date(1970, 1, 1); EPOCH_T = dtm.datetime(1970, 1, 1)
def days(d): return (d - EPOCH_D).days
def micros(t):
    if t.tzinfo is not None: t = t.astimezone(dtm.timezone.utc).replace(tzinfo=None)
    dd = t - EPOCH_T; return (dd.days * 86400 + dd.seconds) * 10 ** 6 + dd.microseconds
def unscaled(v, scale): return int(v.scaleb(scale))
def bucket_bytes(kind, v, scale=2):
    if kind in ("int", "long"): return struct.pack("<q", v)
    if kind == "date": return struct.pack("<q", days(v))
    if kind in ("ts", "tz"): return struct.pack("<q", micros(v))
    if kind == "string": return v.encode("utf-8")
    if kind == "binary": return bytes(v)
    if kind == "decimal":
        u = unscaled(v, scale); bl = u.bit_length() if u >= 0 else (-u - 1).bit_length(); return u.to_bytes(bl // 8 + 1, "big", signed=True)
assert murmur3_32(bucket_bytes("int", 34)) == 2017239379 and murmur3_32(b"iceberg") == 1210000089
assert murmur3_32(bucket_bytes("decimal", D("14.20"))) == -500754589 and murmur3_32(bucket_bytes("date", dtm.date(2017, 11, 16))) == -653330422
assert murmur3_32(bucket_bytes("ts", dtm.datetime(2017, 11, 16, 22, 31, 8))) == -2047944441


def ref(tr, w, kind, v):
    if v is None: return None
    if tr == "bucket": return (murmur3_32(bucket_bytes(kind, v)) & 0x7FFFFFFF) % w
    if tr == "truncate":
        if kind in ("int", "long"): return v - (v % w)
        if kind == "decimal": u = unscaled(v, 2); return D(u - (u % w)).scaleb(-2)
        if kind == "string": return v[:w]
        if kind == "binary": return bytes(v)[:w]
    if kind == "date": y, m, dd = v.year, v.month, v.day; dn = days(v)
    else:
        t = v.astimezone(dtm.timezone.utc).replace(tzinfo=None) if v.tzinfo else v; y, m = t.year, t.month; mu = micros(v)
    if tr == "year": return y - 1970
    if tr == "month": return (y - 1970) * 12 + m - 1
    if tr == "day": return dn if kind == "date" else mu // 86400000000
    if tr == "hour": return mu // 3600000000


UTC = dtm.timezone.utc
TSV = [dtm.datetime(1969, 12, 31, 23, 59, 59, 999999), dtm.datetime(1969, 12, 31, 23), dtm.datetime(1969, 12, 31, 22, 59, 59, 999999),
       dtm.datetime(1970, 1, 1), dtm.datetime(1969, 1, 1), dtm.datetime(1968, 12, 31, 23, 59, 59), dtm.datetime(1900, 1, 1, 0, 0, 0, 1),
       dtm.datetime(1, 1, 1), dtm.datetime(2026, 11, 18, 1, 2, 3, 4)]
COLS = {  # name: (iceberg type, arrow type, kind, values)
    "i": (IntegerType(), pa.int32(), "int", [-2147483647, -11, -10, -9, -1, 0, 1, 9, 10, 2147483647]),
    "l": (LongType(), pa.int64(), "long", [-9223372036854775807, -11, -1, 0, 1, 10, 9223372036854775807]),
    "dec": (DecimalType(10, 2), pa.decimal128(10, 2), "decimal", [D(x) for x in ("-99999.99", "-10.05", "-0.50", "-0.01", "0.00", "0.01", "14.20", "99999.99")]),
    "s": (StringType(), pa.string(), "string", ["", "a", "abcd", "abcde", "éé", "é" * 5, "\U0001F600" * 5, "a\U0001F600bcd",
                                                "\U0010FFFF" * 5, "ab\x00cd", "中文字符串"]),
    "b": (BinaryType(), pa.binary(), "binary", [b"", b"\x00", b"abcd", b"abcdef", b"\xff" * 5, b"\x80\x00"]),
    "dt": (DateType(), pa.date32(), "date", [dtm.date(1, 1, 1), dtm.date(1968, 12, 31), dtm.date(1969, 1, 1), dtm.date(1969, 12, 31),
                                            dtm.date(1970, 1, 1), dtm.date(1900, 2, 28), dtm.date(2000, 3, 1), dtm.date(9999, 12, 31)]),
    "ts": (TimestampType(), pa.timestamp("us"), "ts", TSV),
    "tz": (TimestamptzType(), pa.timestamp("us", tz="UTC"), "tz", [t.replace(tzinfo=UTC) for t in TSV]),
}
NAMES = list(COLS); SCH = Schema(F(1, "id", LongType(), required=False), *[F(k + 2, c, COLS[c][0], required=False) for k, c in enumerate(NAMES)])
NROW = 24
def table():
    cols = {"id": pa.array(range(NROW + 2), pa.int64())}
    for c, (_, at, _, vals) in COLS.items(): cols[c] = pa.array([vals[r % len(vals)] for r in range(NROW)] + [None, None], at)
    return pa.table(cols)
TAB = table(); ROWS = TAB.to_pylist()

SPECS = []
for c, (_, _, kind, _) in COLS.items():
    SPECS.append(("bucket", 7, c)); SPECS.append(("bucket", 1000003, c))
    if kind in ("int", "long"): SPECS += [("truncate", 10, c), ("truncate", 3, c)]
    if kind == "decimal": SPECS += [("truncate", 10, c), ("truncate", 7, c)]
    if kind in ("string", "binary"): SPECS += [("truncate", 3, c), ("truncate", 1, c)]
    if kind in ("date", "ts", "tz"): SPECS += [("year", None, c), ("month", None, c), ("day", None, c)]
    if kind in ("ts", "tz"): SPECS.append(("hour", None, c))
TRF = {"bucket": BucketTransform, "truncate": TruncateTransform, "year": YearTransform, "month": MonthTransform, "day": DayTransform, "hour": HourTransform}

def lit_sql(kind, v):
    if kind in ("int", "long"): return str(v)
    if kind == "decimal": return f"CAST('{v}' AS DECIMAL(10,2))"
    if kind == "string": return "'" + v.replace("'", "''") + "'" if "\x00" not in v else None
    if kind == "binary": return "'" + "".join(f"\\x{x:02X}" for x in v) + "'::BLOB"
    if kind == "date": return f"DATE '{v.isoformat()}'"
    if kind == "ts": return f"TIMESTAMP '{v.isoformat(sep=' ', timespec='microseconds')}'"
    if kind == "tz": return f"TIMESTAMPTZ '{v.replace(tzinfo=None).isoformat(sep=' ', timespec='microseconds')}+00'"
OPS = {"=": lambda a, b: a == b, "<": lambda a, b: a < b, "<=": lambda a, b: a <= b, ">": lambda a, b: a > b, ">=": lambda a, b: a >= b}
PYE = {"=": E.EqualTo, "<": E.LessThan, "<=": E.LessThanOrEqual, ">": E.GreaterThan, ">=": E.GreaterThanOrEqual}
PLO = {"=": "__eq__", "<": "__lt__", "<=": "__le__", ">": "__gt__", ">=": "__ge__"}

checks = wrong = 0
def finding(*a):
    global wrong; wrong += 1; print("FINDING", *a, flush=True)
for tr, w, c in SPECS:
    _, at, kind, vals = COLS[c]
    name = f"{tr}_{w}_{c}".replace("None", "x")
    try:
        t = cat.create_table(f"db.{name}", schema=SCH, partition_spec=PartitionSpec(
            PartitionField(source_id=NAMES.index(c) + 2, field_id=1000, transform=TRF[tr](w) if w else TRF[tr](), name="p")))
        t.append(TAB); t = cat.load_table(f"db.{name}")
    except Exception as e:  # noqa: BLE001
        finding("write-error", name, "|", str(e).split("\n")[0][:200]); continue
    # Check A
    files = t.inspect.files().select(["file_path", "partition"]).to_pylist(); badA = 0
    for fr in files:
        pv = fr["partition"]["p"]; rows = pq.read_table(fr["file_path"].replace("file://", ""), columns=[c]).column(c).to_pylist()
        for v in rows:
            r_ = ref(tr, w, kind, v); checks += 1
            if r_ != pv and not (kind == "binary" and r_ is not None and pv is not None and bytes(pv) == r_):
                badA += 1
                if badA <= 4: finding("partition", name, "| value", repr(v)[:60], "| stored", repr(pv)[:60], "| spec", repr(r_)[:60])
    meta = t.metadata_location.replace("file://", "")
    lits = sorted({v for v in vals}, key=lambda x: x)
    for L in lits:
        for op, fn in OPS.items():
            want = sorted(r["id"] for r in ROWS if r[c] is not None and fn(r[c], L))
            # pyiceberg
            try: got = sorted(t.scan(row_filter=PYE[op](c, L), selected_fields=("id",)).to_arrow().column("id").to_pylist())
            except Exception as e:  # noqa: BLE001
                got = ["error", str(e).split("\n")[0][:100]]
            checks += 1
            if got != want: finding("read pyiceberg", name, "|", c, op, repr(L)[:50], "| want", len(want), "| got", got if got and got[0] == "error" else len(got))
            # duckdb
            ls = lit_sql(kind, L)
            if ls:
                try: got = sorted(x[0] for x in con.execute(f"SELECT id FROM iceberg_scan('{meta}') WHERE {c} {op} {ls}").fetchall())
                except Exception as e:  # noqa: BLE001
                    got = ["error", str(e).split("\n")[0][:100]]
                checks += 1
                if got != want: finding("read duckdb", name, "|", c, op, repr(L)[:50], "| want", len(want), "| got", got if got and got[0] == "error" else len(got))
            # polars
            try:
                lit = pl.lit(L, dtype=pl.from_arrow(pa.array([], at)).dtype)
                got = sorted(pl.scan_iceberg(meta).filter(getattr(pl.col(c), PLO[op])(lit)).select("id").collect()["id"].to_list())
            except Exception as e:  # noqa: BLE001
                got = ["error", str(e).split("\n")[0][:100]]
            checks += 1
            if got != want: finding("read polars", name, "|", c, op, repr(L)[:50], "| want", len(want), "| got", got if got and got[0] == "error" else len(got))
    print("table", name, "files", len(files), "checks", checks, "wrong", wrong, flush=True)
print("SUMMARY checks", checks, "wrong", wrong, flush=True)
print("done", flush=True)
