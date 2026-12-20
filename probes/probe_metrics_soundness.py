"""Metadata soundness of Iceberg writers, independent of any reader.

Several wrong-result bugs (iceberg#19064 OrcMetrics, delta-rs#5074 NaN stats,
iceberg#19023 truncate) come from a WRITER producing metadata that a reader then trusted. Reader sweeps cannot
see such a bug until some reader happens to exploit it. O9 checks the metadata directly:
  * lower_bound <= min and upper_bound >= max of the file's non-null, non-NaN values (truncation allowed);
  * null_value_count, nan_value_count and value_count equal the true counts (top-level and struct leaves);
  * leaves under a list or map: bounds enclosure only (count conventions differ by design).
Truth comes from the logical rows of each commit; each commit must produce exactly one data file.
-0.0 and 0.0 are compared as equal (the known #18723 class is out of scope).
Writers: Spark 4.0.1 + Iceberg 1.12.0 (Parquet, ORC), Trino 484 (Parquet, ORC), pyiceberg 0.12 (Parquet).
"""
import datetime as dt, math, os, shutil, subprocess, sys, traceback
from decimal import Decimal as D
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "trino==0.340.0"], check=False)
import qp_common as K

ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpms"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
UTC = dt.timezone.utc
NAN, INF = float("nan"), float("inf")
MAXCP = "\U0010FFFF"


def row(id_, s=None, b=None, f=None, r=None, d=None, dte=None, ts=None, st="null", l=None, m=None, bo=None):
    return dict(id=id_, s=s, b=b, f=f, r=r, d=d, dt=dte, ts=ts, tn=None if ts is None else ts.replace(tzinfo=None),
                st=None if st == "null" else st, l=l, m=m, bo=bo)


T = lambda s: dt.datetime.fromisoformat(s).replace(tzinfo=UTC)
F1 = [
    row(1, "a", b"\x00", 1.5, 1.5, D("1.0000000000"), dt.date(1900, 1, 1), T("1969-12-31 23:59:59.999999"), (1, "a"), [5], {"a": 1}, True),
    row(2, "", b"", NAN, NAN, D("-9999999999999999999999999999.9999999999"), dt.date(1969, 12, 31), T("2020-01-01 00:00:00"), "null", None, None, False),
    row(3, "z" * 20, b"\xff" * 20, -0.0, -0.0, D("9999999999999999999999999999.9999999999"), dt.date(2262, 4, 12), T("1900-01-01 00:00:00"),
        (None, "b"), [], {}, None),
    row(4, MAXCP * 20, None, INF, INF, None, None, None, (2, None), [None, 3], {"b": None}, True),
    row(5, "é" * 17, b"\x7f" * 17, -INF, -INF, D("0.0000000001"), dt.date(2000, 2, 29), T("2038-01-19 03:14:08"), (None, None), [None],
        {"z" * 20: 7}, False),
    row(6, "a\U0001F600" * 9, b"\xff\xfe", 0.0, 0.0, D("-0.0000000001"), dt.date(1970, 1, 1), T("1970-01-01 00:00:00"), (3, "é" * 20),
        [2147483647, -2147483648], {"a": -1}, None),
    row(7),
]
F2 = [
    row(8, None, None, NAN, NAN),
    row(9, MAXCP * 16, b"\xff" * 16, NAN, NAN, st=(None, None), l=[None, None]),
    row(10, "x" * 16 + MAXCP, b"\xff" * 16 + b"\x00", -0.0, 0.0, st="null", l=[]),
]
COMMITS = [F1, F2]

# leaf path -> (python extractor kind, iceberg type tag)
LEAVES = {"id": "int", "s": "str", "b": "bin", "f": "double", "r": "float", "d": "dec", "dt": "date", "ts": "tstz", "tn": "ts",
          "st.x": "int", "st.y": "str", "l.element": "int", "m.key": "str", "m.value": "int", "bo": "bool"}


def leaf_values(rowd, path):
    """Values of a leaf in one row. Struct leaves: one slot per row (NULL when an ancestor is NULL).
    List/map leaves: one value per element (none for a NULL or empty container)."""
    if path.startswith("st."):
        st = rowd["st"]
        return [None if st is None else st[0 if path == "st.x" else 1]]
    if path == "l.element":
        return list(rowd["l"] or [])
    if path in ("m.key", "m.value"):
        return [k if path == "m.key" else v for k, v in (rowd["m"] or {}).items()]
    return [rowd[path]]


def internal(tag, v):
    if v is None:
        return None
    if tag == "date":
        return (v - dt.date(1970, 1, 1)).days
    if tag in ("tstz", "ts"):
        if v.tzinfo is None:
            v = v.replace(tzinfo=UTC)
        delta = v - dt.datetime(1970, 1, 1, tzinfo=UTC)
        return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
    if tag == "float":
        import struct
        return struct.unpack("<f", struct.pack("<f", v))[0]
    return v


def is_nan(v):
    return isinstance(v, float) and math.isnan(v)


def truth(rows, path):
    tag = LEAVES[path]
    vals = [internal(tag, x) for r in rows for x in leaf_values(r, path)]
    nonnull = [x for x in vals if x is not None]
    finite = [x for x in nonnull if not is_nan(x)]
    return dict(values=len(vals), nulls=len(vals) - len(nonnull), nans=sum(1 for x in nonnull if is_nan(x)),
                lo=min(finite) if finite else None, hi=max(finite) if finite else None, repeated=path.startswith(("l.", "m.")))


def le(a, b):
    if isinstance(a, float) and isinstance(b, float):
        return a <= b  # -0.0 <= 0.0 and 0.0 <= -0.0 are both True
    return a <= b


def audit(writer, table_name, meta_path):
    from pyiceberg.table import StaticTable
    from pyiceberg.conversions import from_bytes
    t = StaticTable.from_metadata(meta_path)
    schema = t.schema()
    snaps = [s.snapshot_id for s in sorted(t.metadata.snapshots, key=lambda s: s.sequence_number)]
    # Read manifest entries directly: pyiceberg 0.12 inspect.entries() crashes when column_sizes is absent
    # (iceberg-python#4186, fixed on main), which Trino's ORC writer omits.
    by_snap = {}
    for mf in t.current_snapshot().manifests(t.io):
        for e in mf.fetch_manifest_entry(t.io, discard_deleted=True):
            f = e.data_file
            by_snap.setdefault(e.snapshot_id, []).append({
                "record_count": f.record_count, "value_counts": f.value_counts, "null_value_counts": f.null_value_counts,
                "nan_value_counts": f.nan_value_counts, "lower_bounds": f.lower_bounds, "upper_bounds": f.upper_bounds})
    data_snaps = [s for s in snaps if s in by_snap]
    if not K.require(len(data_snaps) == len(COMMITS) and all(len(by_snap[s]) == 1 for s in data_snaps),
                     f"{writer}: one data file per commit (got {[len(by_snap[s]) for s in data_snaps]})"):
        return
    for ci, snap in enumerate(data_snaps):
        df = by_snap[snap][0]
        rows = COMMITS[ci]
        fname = f"{table_name}/f{ci + 1}"
        K.check(writer, fname, "record_count", df["record_count"], len(rows))
        maps = {k: dict(df.get(k) or []) for k in ("value_counts", "null_value_counts", "nan_value_counts", "lower_bounds", "upper_bounds")}
        for path, tag in LEAVES.items():
            try:
                field = schema.find_field(path)
            except Exception:
                K.require(False, f"{writer}: field {path} in schema"); continue
            fid, ftype = field.field_id, field.field_type
            tr = truth(rows, path)
            if not tr["repeated"]:
                if fid in maps["value_counts"]:
                    K.check(writer, fname, f"{path}.value_count", maps["value_counts"][fid], tr["values"])
                if fid in maps["null_value_counts"]:
                    K.check(writer, fname, f"{path}.null_count", maps["null_value_counts"][fid], tr["nulls"])
                if tag in ("float", "double") and fid in maps["nan_value_counts"]:
                    K.check(writer, fname, f"{path}.nan_count", maps["nan_value_counts"][fid], tr["nans"])
            lo_b, hi_b = maps["lower_bounds"].get(fid), maps["upper_bounds"].get(fid)
            lo = from_bytes(ftype, lo_b) if lo_b is not None else None
            hi = from_bytes(ftype, hi_b) if hi_b is not None else None
            if isinstance(lo, (bytes, bytearray, memoryview)): lo = bytes(lo)
            if isinstance(hi, (bytes, bytearray, memoryview)): hi = bytes(hi)
            if tr["lo"] is not None:
                if lo is not None:
                    K.check(writer, fname, f"{path}.lower_encloses", le(lo, tr["lo"]) and not is_nan(lo), True) or \
                        print("FINDING detail", writer, fname, path, "lower", repr(lo)[:80], "min", repr(tr["lo"])[:80], flush=True)
                if hi is not None:
                    K.check(writer, fname, f"{path}.upper_encloses", le(tr["hi"], hi) and not is_nan(hi), True) or \
                        print("FINDING detail", writer, fname, path, "upper", repr(hi)[:80], "max", repr(tr["hi"])[:80], flush=True)
            else:  # no finite values: a bound would be invented
                if lo is not None or hi is not None:
                    K.check(writer, fname, f"{path}.bounds_without_values", (repr(lo)[:40], repr(hi)[:40]), (None, None))
        print("table", writer, fname, "bounds_fields", sorted(maps["lower_bounds"]), "null_fields", sorted(maps["null_value_counts"]), flush=True)


COLS = ["id", "s", "b", "f", "r", "d", "dt", "ts", "tn", "st", "l", "m", "bo"]
metas = {}
LOCAL = bool(os.environ.get("QP_ONLY_PY"))
if not LOCAL:
    # ------------------------------------------------------------------ Spark writer
    print("jvm spark java", K.use_java(21) or K.use_java(17), flush=True)
    spark = K.spark_iceberg(ROOT)
    from pyspark.sql import types as ST
    SSCHEMA = ST.StructType([
        ST.StructField("id", ST.IntegerType()), ST.StructField("s", ST.StringType()), ST.StructField("b", ST.BinaryType()),
        ST.StructField("f", ST.DoubleType()), ST.StructField("r", ST.FloatType()), ST.StructField("d", ST.DecimalType(38, 10)),
        ST.StructField("dt", ST.DateType()), ST.StructField("ts", ST.TimestampType()), ST.StructField("tn", ST.TimestampNTZType()),
        ST.StructField("st", ST.StructType([ST.StructField("x", ST.IntegerType()), ST.StructField("y", ST.StringType())])),
        ST.StructField("l", ST.ArrayType(ST.IntegerType())), ST.StructField("m", ST.MapType(ST.StringType(), ST.IntegerType())),
        ST.StructField("bo", ST.BooleanType())])
    COLS = ["id", "s", "b", "f", "r", "d", "dt", "ts", "tn", "st", "l", "m", "bo"]


    def spark_tuple(r):
        return tuple(bytearray(r[c]) if c == "b" and r[c] is not None else r[c] for c in COLS)


    spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
    DDL = ("id INT, s STRING, b BINARY, f DOUBLE, r FLOAT, d DECIMAL(38,10), dt DATE, ts TIMESTAMP, tn TIMESTAMP_NTZ, "
           "st STRUCT<x: INT, y: STRING>, l ARRAY<INT>, m MAP<STRING, INT>, bo BOOLEAN")
    metas = {}
    for fmt in ("parquet", "orc"):
        t = f"hc.db.ms_{fmt}"
        try:
            spark.sql(f"CREATE TABLE {t} ({DDL}) USING iceberg TBLPROPERTIES ('format-version'='2', 'write.format.default'='{fmt}')")
            for rows in COMMITS:
                spark.createDataFrame([spark_tuple(r) for r in rows], SSCHEMA).coalesce(1).writeTo(t).append()
            got = spark.sql(f"SELECT id, s, f, st.x, st.y FROM {t}").collect()
            want = {r["id"]: r for c in COMMITS for r in c}
            ok = len(got) == len(want) and all(g[1] == want[g[0]]["s"] for g in got)
            if K.require(ok, f"spark-{fmt}: rows round-trip"):
                metas[f"spark-{fmt}"] = (t, K.latest_metadata(f"{ROOT}/hwh/db/ms_{fmt}")[0])
        except Exception as e:
            K.require(False, f"spark-{fmt} write: {K.err(e)}")
    spark.stop()

# ------------------------------------------------------------------ pyiceberg writer
try:
    import pyarrow as pa
    from pyiceberg.catalog.sql import SqlCatalog
    cat = SqlCatalog("pc", uri=f"sqlite:///{ROOT}/pc.db", warehouse=f"file://{ROOT}/pwh")
    cat.create_namespace("db")
    AS = pa.schema([("id", pa.int32()), ("s", pa.large_string()), ("b", pa.large_binary()), ("f", pa.float64()), ("r", pa.float32()),
                    ("d", pa.decimal128(38, 10)), ("dt", pa.date32()), ("ts", pa.timestamp("us", tz="UTC")), ("tn", pa.timestamp("us")),
                    ("st", pa.struct([("x", pa.int32()), ("y", pa.large_string())])), ("l", pa.large_list(pa.int32())),
                    ("m", pa.map_(pa.large_string(), pa.int32())), ("bo", pa.bool_())])

    def arrow_rows(rows):
        out = []
        for r in rows:
            d = dict(r)
            d["st"] = None if r["st"] is None else {"x": r["st"][0], "y": r["st"][1]}
            d["m"] = None if r["m"] is None else list(r["m"].items())
            out.append(d)
        return pa.Table.from_pylist(out, schema=AS)
    pt = cat.create_table("db.ms", schema=AS)
    for rows in COMMITS:
        pt.append(arrow_rows(rows))
    metas["pyiceberg-parquet"] = ("db.ms", cat.load_table("db.ms").metadata_location.replace("file://", ""))
except Exception:
    K.require(False, "pyiceberg write: " + traceback.format_exc().splitlines()[-1][:300])

# ------------------------------------------------------------------ Trino writer
def tl(r):
    def s(v): return "NULL" if v is None else "'" + v.replace("'", "''") + "'"
    def b(v): return "NULL" if v is None else "X'" + v.hex() + "'"
    def fl(v, typ):
        if v is None: return f"CAST(NULL AS {typ})"
        if is_nan(v): return f"CAST(nan() AS {typ})"
        if v == INF: return f"CAST(infinity() AS {typ})"
        if v == -INF: return f"CAST(-infinity() AS {typ})"
        return f"{typ} '{repr(v)}'"
    def tsz(v): return "NULL" if v is None else f"TIMESTAMP '{v.strftime('%Y-%m-%d %H:%M:%S.%f')} UTC'"
    def tsn(v): return "NULL" if v is None else f"TIMESTAMP '{v.strftime('%Y-%m-%d %H:%M:%S.%f')}'"
    def i(v): return "NULL" if v is None else str(v)
    st = "CAST(NULL AS ROW(x INTEGER, y VARCHAR))" if r["st"] is None else f"CAST(ROW({i(r['st'][0])}, {s(r['st'][1])}) AS ROW(x INTEGER, y VARCHAR))"
    l = "CAST(NULL AS ARRAY(INTEGER))" if r["l"] is None else f"CAST(ARRAY[{', '.join(i(x) for x in r['l'])}] AS ARRAY(INTEGER))"
    if r["m"] is None:
        m = "CAST(NULL AS MAP(VARCHAR, INTEGER))"
    else:
        m = (f"CAST(MAP(ARRAY[{', '.join(s(k) for k in r['m'])}], ARRAY[{', '.join(i(v) for v in r['m'].values())}]) AS MAP(VARCHAR, INTEGER))"
             if r["m"] else "CAST(MAP() AS MAP(VARCHAR, INTEGER))")
    d = "NULL" if r["d"] is None else f"CAST('{r['d']}' AS DECIMAL(38,10))"
    dte = "NULL" if r["dt"] is None else f"DATE '{r['dt'].isoformat()}'"
    bo = "NULL" if r["bo"] is None else str(r["bo"]).upper()
    return f"({r['id']}, {s(r['s'])}, {b(r['b'])}, {fl(r['f'], 'DOUBLE')}, {fl(r['r'], 'REAL')}, {d}, {dte}, {tsz(r['ts'])}, {tsn(r['tn'])}, {st}, {l}, {m}, {bo})"


if not LOCAL:
  try:
    print("jvm trino java", K.use_java(25), flush=True)
    q = K.trino_iceberg(ROOT)
    for fmt in os.environ.get("QP_TRINO_FMTS", "parquet,orc").split(","):
        name = f"ms_{fmt}"
        try:
            q(f"CREATE TABLE iceberg.qp.{name} (id INTEGER, s VARCHAR, b VARBINARY, f DOUBLE, r REAL, d DECIMAL(38,10), dt DATE, "
              f"ts TIMESTAMP(6) WITH TIME ZONE, tn TIMESTAMP(6), st ROW(x INTEGER, y VARCHAR), l ARRAY(INTEGER), m MAP(VARCHAR, INTEGER), "
              f"bo BOOLEAN) WITH (format = '{fmt.upper()}', format_version = 2)")
            for rows in COMMITS:
                q(f"INSERT INTO iceberg.qp.{name} VALUES " + ", ".join(tl(r) for r in rows))
            mfile = q(f'SELECT file FROM iceberg.qp."{name}$metadata_log_entries" ORDER BY timestamp DESC LIMIT 1')[0][0]
            got = q(f"SELECT id, s FROM iceberg.qp.{name}")
            want = {r["id"]: r["s"] for c in COMMITS for r in c}
            if K.require(len(got) == len(want) and all(want[g[0]] == g[1] for g in got), f"trino-{fmt}: rows round-trip"):
                metas[f"trino-{fmt}"] = (name, mfile.replace("file://", "").replace("file:", ""))
        except Exception as e:
            K.require(False, f"trino-{fmt} write: {K.err(e)}")
  except Exception:
    K.require(False, "trino block: " + traceback.format_exc().splitlines()[-1][:300])

# ------------------------------------------------------------------ audit all
for writer, (tname, meta) in metas.items():
    try:
        audit(writer, tname, meta)
    except Exception:
        K.require(False, f"audit {writer}: " + " || ".join(l.strip() for l in traceback.format_exc().splitlines()[-12:])[:1500])
K.summary()
