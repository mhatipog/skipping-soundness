"""Skip-model grid + string-order cells for Delta Lake data skipping (Delta Spark reader).

Delta stats are JSON: timestamps at millisecond precision, decimals as JSON numbers, strings truncated to a
prefix (with a tie-breaker on max). A writer/reader mismatch in rounding, truncation or string order skips
files that hold matching rows. Writers: Delta Spark ("sp") and delta-rs ("rs"), one file per unit.
Reader: Delta Spark, Parquet filter pushdown off (only Delta skipping is under test), skipping on vs off.
Truth: Python (UTC timestamps, Decimal, code point order = Spark's UTF-8 byte order).
"""
import datetime as dt, glob, json, os, shutil, sys
from decimal import Decimal as D
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
DELTA = os.environ.get("QP_DELTA", "4.4.1")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpdgrid"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
import pyarrow as pa, deltalake
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false").config("spark.sql.session.timeZone", "UTC")
         .config("spark.jars.packages", f"io.delta:delta-spark_2.13:{DELTA}")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate())
spark.conf.set("spark.sql.parquet.filterPushdown", os.environ.get("QP_PQ_PUSHDOWN", "false"))
print("spark", spark.version, "delta", DELTA, "deltalake", deltalake.__version__, flush=True)

UTC = dt.timezone.utc
T0 = dt.datetime(2026, 1, 1, tzinfo=UTC)
us = lambda n: T0 + dt.timedelta(microseconds=n)
A32 = "a" * 32
UNITS = [  # (ts, tsn, s, dec) per row
    [(us(999), us(999), A32 + "\U0001F600", D("12345678901234567890.1234567891")),
     (us(1500), us(1500), A32 + "￿", D("1.0000000001")),
     (us(2999), us(2999), "a" * 31 + "\U0001F600b", D("0.1000000001")),
     (us(-1), us(-1), "a" * 31, D("-12345678901234567890.1234567891"))],
    [(us(10_000_000), us(10_000_000), "zz", D("5"))],
    [(us(123_456_789), us(123_456_789), "é" * 40, D("99999999999999999999.9999999999")),
     (us(123_456_000), us(123_456_000), "é" * 33 + "\U0001F600", D("99999999999999999999.9999999998"))],
]
SCHEMA = pa.schema([("id", pa.int64()), ("ts", pa.timestamp("us", tz="UTC")), ("tsn", pa.timestamp("us")),
                    ("s", pa.string()), ("dec", pa.decimal128(38, 10))])
def unit_table(rows, start):
    return pa.table({"id": list(range(start, start + len(rows))), "ts": [r[0] for r in rows],
                     "tsn": [r[1].replace(tzinfo=None) for r in rows], "s": [r[2] for r in rows],
                     "dec": [r[3] for r in rows]}, schema=SCHEMA)
def make(kind):
    path = f"{ROOT}/{kind}"; start = 0
    if kind == "sp":
        spark.sql(f"CREATE TABLE delta.`{path}` (id BIGINT, ts TIMESTAMP, tsn TIMESTAMP_NTZ, s STRING, dec DECIMAL(38,10)) USING delta")
    for rows in UNITS:
        t = unit_table(rows, start); start += len(rows)
        if kind == "sp":
            spark.createDataFrame([(r["id"], r["ts"], r["tsn"], r["s"], r["dec"]) for r in t.to_pylist()],
                                  "id BIGINT, ts TIMESTAMP, tsn TIMESTAMP_NTZ, s STRING, dec DECIMAL(38,10)") \
                .write.format("delta").mode("append").save(path)
        else:
            deltalake.write_deltalake(path, t, mode="append")
    return path
def stats(path):
    out = []
    for f in sorted(glob.glob(f"{path}/_delta_log/*.json")):
        for line in open(f):
            a = json.loads(line).get("add")
            if a: out.append(a.get("stats"))
    return out

rows = [r for u in UNITS for r in u]
def lits(col, v):
    if col == "ts": return f"TIMESTAMP '{v.strftime('%Y-%m-%d %H:%M:%S.%f')}'"
    if col == "tsn": return f"TIMESTAMP_NTZ '{v.strftime('%Y-%m-%d %H:%M:%S.%f')}'"
    if col == "s": return "'" + v.replace("'", "''") + "'"
    return f"CAST('{v}' AS DECIMAL(38,10))"
COLS = {"ts": 0, "tsn": 1, "s": 2, "dec": 3}
def probes(col):
    vals = sorted({r[COLS[col]] for r in rows})
    extra = []
    for v in vals:
        if col in ("ts", "tsn"): extra += [v - dt.timedelta(microseconds=1), v + dt.timedelta(microseconds=1)]
        elif col == "dec": extra += [v - D("0.0000000001"), v + D("0.0000000001")]
        else: extra += [v[:32], v[:33], v + "\x00"]
    return sorted(set(vals) | set(extra))
OPS = {"=": lambda a, b: a == b, ">=": lambda a, b: a >= b, "<=": lambda a, b: a <= b, ">": lambda a, b: a > b, "<": lambda a, b: a < b}
total = wrong = 0
for kind in os.environ.get("QP_KINDS", "sp,rs").split(","):
    try: path = make(kind)
    except Exception as e:  # noqa: BLE001
        print("table", kind, "create failed", str(e).split("\n")[0][:300], flush=True); continue
    for s_ in stats(path): print("table", kind, "stats", s_[:400], flush=True)
    for col in COLS:
        for v in probes(col):
            for op, fn in OPS.items():
                keep = [i for i, r in enumerate(rows) if fn(r[COLS[col]], v)]
                truth = (len(keep), sum(keep))
                pred = f"{col} {op} {lits(col, v)}"
                got = {}
                for skip in ("true", "false"):
                    spark.conf.set("spark.databricks.delta.stats.skipping", skip)
                    try:
                        r = spark.read.format("delta").load(path).where(pred).selectExpr("count(*)", "coalesce(sum(id), 0)").collect()[0]
                        got[skip] = (r[0], r[1])
                    except Exception as e:  # noqa: BLE001
                        got[skip] = ("error", str(e).split("\n")[0][:160])
                total += 1
                bad = {("skip" if k == "true" else "noskip"): g for k, g in got.items() if g != truth}
                if bad:
                    wrong += 1
                    print("FINDING", kind, "|", pred.encode("unicode_escape").decode()[:200], "| want", truth, "| got", bad, flush=True)
print("SUMMARY checks", total, "wrong", wrong, flush=True)
print("done", flush=True)
