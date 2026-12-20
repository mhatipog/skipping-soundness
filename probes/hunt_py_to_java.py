"""Tables written by the Python/Rust writers, read by the Java readers.

Writers: pyiceberg 0.12 (partition transforms, truncate(16) metrics) and delta-rs (log stats).
Reader under test: Spark with Iceberg Java (metadata file path) and Delta Spark (data skipping).
Reference: the same Spark predicate over the same Parquet data files, read directly with
Parquet filter pushdown off. A difference means Iceberg/Delta pruning disagreed with the data.
"""
import datetime as dt, decimal as D, glob, json, math, os, shutil, struct, traceback, warnings
from collections import Counter
warnings.filterwarnings("ignore")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qphg"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
ICEBERG_PKG = os.environ.get("QP_ICEBERG_PKG", "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0")
DELTA_PKG = os.environ.get("QP_DELTA_PKG", "io.delta:delta-spark_2.13:4.0.0")
ONLY = set(filter(None, os.environ.get("QP_ONLY", "").split(",")))

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import (NestedField, IntegerType, LongType, FloatType, DoubleType, DecimalType, DateType,
                             TimestampType, TimestamptzType, StringType, BinaryType)
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import (IdentityTransform, BucketTransform, TruncateTransform, DayTransform, HourTransform, MonthTransform, YearTransform)
from deltalake import write_deltalake
from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("local[2]").config("spark.jars.packages", f"{ICEBERG_PKG},{DELTA_PKG}")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false").config("spark.sql.shuffle.partitions", "2")
         .config("spark.driver.memory", "2g").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print("spark", spark.version, ICEBERG_PKG, DELTA_PKG, flush=True)

UTC = dt.timezone.utc
T = dt.datetime.fromisoformat
f32 = lambda x: struct.unpack("f", struct.pack("f", x))[0]
M = "\U0010ffff"
TYPES = {  # name: (iceberg type, arrow type, spark sql type, values)
  "int": (IntegerType(), pa.int32(), "INT", [-2**31, -11, -10, -9, -5, -1, 0, 1, 4, 5, 9, 10, 11, 2**31 - 1, None]),
  "long": (LongType(), pa.int64(), "BIGINT", [-2**63, -10, -1, 0, 1, 10, 2**53 + 1, 2**63 - 1, None]),
  "float": (FloatType(), pa.float32(), "FLOAT", [-0.0, 0.0, f32(0.1), -f32(0.1), 1.0, f32(3.4e38), float("inf"), float("-inf"), float("nan"), None]),
  "double": (DoubleType(), pa.float64(), "DOUBLE", [-0.0, 0.0, 0.1, -0.1, 1.0, float("inf"), float("-inf"), float("nan"), 5e-324, None]),
  "dec": (DecimalType(9, 2), pa.decimal128(9, 2), "DECIMAL(9,2)", [D.Decimal(x) for x in ["-9999999.98", "-10.00", "-1.05", "-0.01", "0.00", "0.01", "1.05", "4.99", "5.00", "9999999.99"]] + [None]),
  "dec38": (DecimalType(38, 18), pa.decimal128(38, 18), "DECIMAL(38,18)", [D.Decimal(x) for x in ["-1.000000000000000001", "0.000000000000000001", "12345678901234567890.123456789012345678", "-0.5"]] + [None]),
  "date": (DateType(), pa.date32(), "DATE", [dt.date(1, 1, 1), dt.date(1582, 10, 4), dt.date(1582, 10, 10), dt.date(1582, 10, 15), dt.date(1969, 12, 31), dt.date(1970, 1, 1), dt.date(2020, 2, 29), dt.date(9999, 12, 31), None]),
  "ts": (TimestampType(), pa.timestamp("us"), "TIMESTAMP_NTZ", [T(x) for x in ["1899-12-31 23:59:59.000000", "1969-12-31 23:00:00", "1969-12-31 23:59:59.999999", "1970-01-01 00:00:00", "1970-01-01 00:00:00.000001", "1970-01-01 00:00:00.000500", "2020-01-01 00:59:59.999999", "2020-01-01 01:00:00", "1582-10-10 12:00:00"]] + [None]),
  "tstz": (TimestamptzType(), pa.timestamp("us", tz="UTC"), "TIMESTAMP", [T(x).replace(tzinfo=UTC) for x in ["1969-12-31 23:59:59.999999", "1970-01-01 00:00:00", "1970-01-01 00:00:00.000999", "2020-01-01 00:59:59.999999", "2020-01-01 01:00:00", "1582-10-10 12:00:00"]] + [None]),
  "str": (StringType(), pa.string(), "STRING", ["", "a", "ab", "b", "Ä", "", "￿", "\U0001f600", M, "p" * 16, "p" * 16 + "a", "p" * 16 + "b", "p" * 15 + M * 2, M * 17, "x" * 15 + "\U0001f600z", "z" * 40, "a" * 32 + "b", "a" * 31 + M + "x", None]),
  "bin": (BinaryType(), pa.binary(), "BINARY", [b"", b"\x00", b"\x7f", b"\x80", b"\xff", b"\xff" * 20, b"\xff" * 16 + b"\x00", b"a" * 17, b"a" * 16 + b"\xff", None]),
}
TRANSFORMS = {"int": ["none", "identity", "bucket", "truncate"], "long": ["none", "bucket", "truncate"], "float": ["none"], "double": ["none"],
              "dec": ["none", "identity", "truncate"], "dec38": ["none"], "date": ["none", "day", "month", "year"],
              "ts": ["none", "hour", "day", "month", "year"], "tstz": ["none", "hour", "day"], "str": ["none", "identity", "truncate"], "bin": ["none", "truncate"]}
TR = {"identity": IdentityTransform(), "bucket": BucketTransform(3), "truncate": TruncateTransform(4), "day": DayTransform(),
      "hour": HourTransform(), "month": MonthTransform(), "year": YearTransform()}

def neighbours(t, v):
    if v is None: return []
    out = [v]
    if t in ("int", "long"):
        lo, hi = (-2**31, 2**31 - 1) if t == "int" else (-2**63, 2**63 - 1)
        out += [x for x in (v - 1, v + 1) if lo <= x <= hi]
    elif t == "float" and math.isfinite(v): out += [v * (1 + 1e-12) if v else 1e-9, math.nextafter(v, math.inf)]
    elif t == "double" and math.isfinite(v): out += [math.nextafter(v, -math.inf), math.nextafter(v, math.inf)]
    elif t == "dec": out += [x for x in (v - D.Decimal("0.01"), v + D.Decimal("0.01")) if abs(x) <= D.Decimal("9999999.99")]
    elif t == "dec38": out += [v + D.Decimal("0.000000000000000001")]
    elif t == "date":
        for d in (-1, 1):
            try: out.append(v + dt.timedelta(days=d))
            except OverflowError: pass
    elif t in ("ts", "tstz"): out += [v - dt.timedelta(microseconds=1), v + dt.timedelta(microseconds=1), v + dt.timedelta(microseconds=500)]
    elif t == "str": out += [v + "\x00"] + [v[:k] for k in (1, 4, 15, 16, 31, 32) if k < len(v)]
    elif t == "bin": out += [v + b"\x00"] + [v[:k] for k in (1, 4, 16) if k < len(v)]
    return out

def lit(t, v):
    sq = lambda s: "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"
    if t == "int": return f"CAST({v} AS INT)"
    if t == "long": return f"CAST({v} AS BIGINT)"
    if t in ("float", "double"):
        s = "'NaN'" if math.isnan(v) else ("'Infinity'" if v == math.inf else ("'-Infinity'" if v == -math.inf else repr(v)))
        return f"CAST({s} AS {'FLOAT' if t == 'float' else 'DOUBLE'})"
    if t == "dec": return f"CAST('{v}' AS DECIMAL(9,2))"
    if t == "dec38": return f"CAST('{v}' AS DECIMAL(38,18))"
    if t == "date": return f"DATE'{v.isoformat()}'"
    if t == "ts": return f"TIMESTAMP_NTZ'{v.isoformat(sep=' ')}'"
    if t == "tstz": return f"TIMESTAMP'{v.replace(tzinfo=None).isoformat(sep=' ')}'"
    if t == "str": return sq(v)
    if t == "bin": return f"X'{v.hex()}'"

def predicates(t, vals):
    lits = []
    for v in vals:
        for n in neighbours(t, v):
            if not any(type(n) == type(x) and repr(n) == repr(x) for x in lits): lits.append(n)
    out = ["v IS NULL", "v IS NOT NULL"]
    for l in lits:
        L = lit(t, l)
        out += [f"v = {L}", f"v <> {L}", f"v < {L}", f"v <= {L}", f"v > {L}", f"v >= {L}", f"NOT (v <=> {L})"]
        if t == "str" and l: out += [f"startswith(v, {L})", f"v LIKE {lit(t, l.replace('%', '').replace('_', '') + '%')}"]
    nn = [l for l in lits if not (isinstance(l, float) and math.isnan(l))]
    for i in range(0, len(nn), 2):
        pair = (nn[i], nn[(i * 7 + 3) % len(nn)])
        out += [f"v IN ({lit(t, pair[0])}, {lit(t, pair[1])})", f"v NOT IN ({lit(t, pair[0])}, {lit(t, pair[1])})"]
    if t in ("float", "double"): out += ["isnan(v)", "NOT isnan(v)", f"v = {lit(t, float('nan'))}", f"v > {lit(t, float('inf'))}"]
    return out

findings = []
def rec(**k): findings.append(k); print("FINDING", json.dumps(k, default=str)[:600], flush=True)

def compare(fmt, name, loader, files, n_rows, preds):
    try:
        spark.conf.set("spark.sql.parquet.filterPushdown", "false")
        spark.read.parquet(*files).createOrReplaceTempView("ref")
        tdf = loader(); tdf.createOrReplaceTempView("tbl")
        spark.conf.set("spark.sql.parquet.filterPushdown", "true")
        cnt = spark.sql("SELECT count(*) FROM tbl").collect()[0][0]
        if cnt != n_rows: rec(kind="row_count", fmt=fmt, table=name, got=cnt, want=n_rows)
    except Exception as e:
        rec(kind="read_error", fmt=fmt, table=name, err=traceback.format_exc()[-500:]); return
    bad = 0
    from collections import defaultdict
    def run(view, chunk, pushdown):
        spark.conf.set("spark.sql.parquet.filterPushdown", "true" if pushdown else "false")
        q = " UNION ALL ".join(f"SELECT {i} AS pid, id FROM {view} WHERE {p}" for i, p in chunk)
        out = defaultdict(list)
        for r in spark.sql(q).collect(): out[r[0]].append(r[1])
        return out
    idx = list(enumerate(preds))
    for c0 in range(0, len(idx), 80):
        chunk = idx[c0:c0 + 80]
        try:
            want = run("ref", chunk, False); got = run("tbl", chunk, True)
        except Exception:
            # fall back to one query per predicate to isolate the failing one
            want, got = {}, {}
            for i, p in chunk:
                try:
                    want.update(run("ref", [(i, p)], False)); got.update(run("tbl", [(i, p)], True))
                except Exception as e:
                    rec(kind="query_error", fmt=fmt, table=name, pred=p, err=str(e).splitlines()[0][:220])
                    want.pop(i, None); got[i] = "ERR"
        for i, p in chunk:
            if got.get(i) == "ERR": continue
            g, w = sorted(got.get(i, [])), sorted(want.get(i, []))
            if g != w: rec(kind="wrong_rows", fmt=fmt, table=name, pred=p, got=g, want=w); bad += 1
    print("done", fmt, name, len(preds), "preds", bad, "wrong", flush=True)

cat = SqlCatalog("qp", uri=f"sqlite:///{ROOT}/cat.db", warehouse=f"file://{ROOT}/ice"); cat.create_namespace("h")
for t, (itype, atype, stype, vals) in TYPES.items():
    if ONLY and t not in ONLY: continue
    preds = predicates(t, vals)
    rows = pa.table({"id": pa.array(range(len(vals)), pa.int64()), "v": pa.array(vals, atype)})
    for tr in TRANSFORMS[t]:
        for layout in ("row_per_file", "one_append"):
            name = f"{t}_{tr}_{layout}"
            try:
                spec = PartitionSpec() if tr == "none" else PartitionSpec(PartitionField(2, 1000, TR[tr], "v_p"))
                tab = cat.create_table(f"h.{name}", Schema(NestedField(1, "id", LongType()), NestedField(2, "v", itype)), partition_spec=spec,
                                       properties={"write.metadata.metrics.default": "truncate(16)"})
                if layout == "row_per_file":
                    for i in range(len(vals)): tab.append(rows.slice(i, 1))
                else: tab.append(rows)
                tab = cat.load_table(f"h.{name}")
                files = [f.replace("file://", "") for f in tab.inspect.files().column("file_path").to_pylist()]
                meta = tab.metadata_location
            except Exception as e:
                rec(kind="write_error", fmt="iceberg", table=name, err=repr(e)[:300]); continue
            compare("iceberg", name, lambda: spark.read.format("iceberg").load(meta), ["file://" + f for f in files], len(vals), preds)
    if t in ("bin",): continue
    for layout in ("row_per_file", "one_file", "partitioned"):
        name = f"{t}_{layout}"; path = f"{ROOT}/delta/{name}"
        try:
            r2 = rows.append_column("g", pa.array([i % 2 for i in range(len(vals))], pa.int32()))
            if layout == "row_per_file":
                for i in range(len(vals)): write_deltalake(path, r2.slice(i, 1), mode="append")
            elif layout == "one_file": write_deltalake(path, r2)
            else: write_deltalake(path, r2, partition_by=["g"])
            from deltalake import DeltaTable
            files = [os.path.join(path, f) for f in DeltaTable(path).file_uris()] if False else DeltaTable(path).file_uris()
        except Exception as e:
            rec(kind="write_error", fmt="delta", table=name, err=repr(e)[:300]); continue
        if layout == "partitioned":
            # partition column lives in the path; read the reference through Hive partition discovery
            compare("delta", name, lambda: spark.read.format("delta").load(path), [path + "/g=0", path + "/g=1"], len(vals), preds)
        else:
            compare("delta", name, lambda: spark.read.format("delta").load(path), files, len(vals), preds)

out = os.environ.get("QP_OUT", "qphg_out"); os.makedirs(out, exist_ok=True)
json.dump(findings, open(f"{out}/findings.json", "w"), default=str, indent=1)
print("SUMMARY", len(findings), Counter((f["kind"], f.get("fmt")) for f in findings))
