"""Skip-model coarse-grid cell: Delta stats at a coarser grid than the data, read by non-Spark engines.

Delta Spark writes timestamp stats truncated to milliseconds (its own reader widens max by 1 ms) and decimal
stats as exact JSON numbers. Readers that take the truncated max at face value, or parse decimal stats as
doubles, skip files holding matching rows. Writers: Delta Spark ("sp") and delta-rs ("rs", control).
Readers: delta-rs QueryBuilder, DuckDB delta extension, Polars scan_delta; each vs the same SQL in the same
engine over the rows held in memory.
"""
import datetime as dt, glob, json, os, shutil, subprocess, sys
from decimal import Decimal as D
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpdgr"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "datafusion==55.0.0"], check=False)
import pyarrow as pa, duckdb, deltalake, polars as pl, datafusion
from deltalake import DeltaTable, QueryBuilder
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.jars.packages", f"io.delta:delta-spark_2.13:{os.environ.get('QP_DELTA', '4.4.1')}")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate())
con = duckdb.connect(); con.execute("SET TimeZone = 'UTC'")
try: con.execute("INSTALL delta; LOAD delta;"); HAVE_DUCK = True
except Exception: HAVE_DUCK = False
print("spark", spark.version, "deltalake", deltalake.__version__, "duckdb", duckdb.__version__, "polars", pl.__version__, flush=True)

UTC = dt.timezone.utc
T0 = dt.datetime(2026, 1, 1, tzinfo=UTC)
us = lambda n: T0 + dt.timedelta(microseconds=n)
UNITS = [
    [(us(999), D("12345678901234567890.1234567891")), (us(1500), D("1.0000000001")), (us(2999), D("0.1000000001")),
     (us(-1), D("-12345678901234567890.1234567891"))],
    [(us(10_000_000), D("5"))],
    [(us(123_456_789), D("99999999999999999999.9999999999")), (us(123_456_000), D("99999999999999999999.9999999998"))],
    [(us(5_000_999), D("0.0000000001")), (us(5_000_001), D("-0.0000000001"))],
]
SCHEMA = pa.schema([("id", pa.int64()), ("ts", pa.timestamp("us", tz="UTC")), ("tsn", pa.timestamp("us")), ("dec", pa.decimal128(38, 10))])
def unit_table(rows, start):
    return pa.table({"id": list(range(start, start + len(rows))), "ts": [r[0] for r in rows],
                     "tsn": [r[0].replace(tzinfo=None) for r in rows], "dec": [r[1] for r in rows]}, schema=SCHEMA)
def make(kind):
    path = f"{ROOT}/{kind}"; start = 0; tabs = []
    for rows in UNITS:
        t = unit_table(rows, start); start += len(rows); tabs.append(t)
        if kind == "sp":
            spark.createDataFrame([(r["id"], r["ts"], r["tsn"], r["dec"]) for r in t.to_pylist()],
                                  "id BIGINT, ts TIMESTAMP, tsn TIMESTAMP_NTZ, dec DECIMAL(38,10)").write.format("delta").mode("append").save(path)
        else:
            deltalake.write_deltalake(path, t, mode="append")
    return path, pa.concat_tables(tabs)
def stats(path):
    out = []
    for f in sorted(glob.glob(f"{path}/_delta_log/*.json")):
        for line in open(f):
            a = json.loads(line).get("add")
            if a: out.append(a.get("stats", "")[:300])
    return out

rows = [r for u in UNITS for r in u]
def tslit(v, ntz):
    s = v.strftime("%Y-%m-%d %H:%M:%S.%f")
    return f"CAST('{s}' AS TIMESTAMP)" if ntz else f"CAST('{s}+00:00' AS TIMESTAMP WITH TIME ZONE)"
PREDS = []
for col, ntz in (("ts", False), ("tsn", True)):
    for v in sorted({r[0] for r in rows}):
        for x in (v, v - dt.timedelta(microseconds=1), v + dt.timedelta(microseconds=1)):
            L = tslit(x, ntz)
            PREDS += [f"{col} = {L}", f"{col} >= {L}", f"{col} > {L}", f"{col} <= {L}", f"{col} < {L}"]
for v in sorted({r[1] for r in rows}):
    for x in (v, v - D("0.0000000001"), v + D("0.0000000001")):
        if abs(x) >= D("1e28"): continue
        L = f"CAST('{x}' AS DECIMAL(38,10))"
        PREDS += [f"dec = {L}", f"dec >= {L}", f"dec > {L}", f"dec <= {L}", f"dec < {L}"]
PREDS = list(dict.fromkeys(PREDS))
Q = "SELECT count(*) AS n, coalesce(sum(id), 0) AS s FROM t WHERE {p}"
def df_p(p): return p.replace("AS TIMESTAMP WITH TIME ZONE", "AS TIMESTAMP")  # DataFusion: compare in UTC
def pl_p(p): return p.replace("+00:00' AS TIMESTAMP WITH TIME ZONE", "' AS TIMESTAMP").replace("AS DECIMAL(38,10)", "AS DECIMAL(38,10)")

total = wrong = 0
for kind in ("sp", "rs"):
    try: path, mem = make(kind)
    except Exception as e:  # noqa: BLE001
        print("table", kind, "create failed", str(e).split("\n")[0][:240], flush=True); continue
    for s_ in stats(path): print("table", kind, "stats", s_, flush=True)
    R = {}
    def rs_run(p): r = pa.table(QueryBuilder().register("t", DeltaTable(path)).execute(Q.format(p=df_p(p))).read_all()).to_pylist()[0]; return (r["n"], r["s"])
    def rs_ref(p):
        c = datafusion.SessionContext(); c.register_record_batches("t", [mem.to_batches()]); r = c.sql(Q.format(p=df_p(p))).to_pylist()[0]; return (r["n"], r["s"])
    R["delta-rs"] = (rs_ref, rs_run)
    if HAVE_DUCK:
        def duck_run(p): return tuple(con.execute(Q.format(p=p).replace(" FROM t", f" FROM delta_scan('{path}')")).fetchall()[0])
        def duck_ref(p): c = duckdb.connect(); c.execute("SET TimeZone = 'UTC'"); c.register("t", mem); return tuple(c.execute(Q.format(p=p)).fetchall()[0])
        R["duckdb"] = (duck_ref, duck_run)
    def pl_run(p): r = pl.SQLContext(t=pl.scan_delta(path)).execute(Q.format(p=pl_p(p)), eager=True).row(0); return (r[0], r[1])
    def pl_ref(p): r = pl.SQLContext(t=pl.from_arrow(mem)).execute(Q.format(p=pl_p(p)), eager=True).row(0); return (r[0], r[1])
    R["polars"] = (pl_ref, pl_run)
    for rname, (ref, run) in R.items():
        unsupported = 0
        for p in PREDS:
            try: want = ref(p)
            except Exception as e:  # noqa: BLE001
                unsupported += 1
                if unsupported <= 2: print("table", kind, rname, "ref unsupported", p[:90], str(e).split("\n")[0][:120], flush=True)
                continue
            try: got = run(p)
            except Exception as e:  # noqa: BLE001
                got = ("error", str(e).split("\n")[0][:160])
            total += 1
            if tuple(got) != tuple(want):
                wrong += 1
                print("FINDING", rname, kind, "|", p[:150], "| want", want, "| got", got, flush=True)
        print("table", kind, rname, "unsupported", unsupported, flush=True)
print("SUMMARY checks", total, "wrong", wrong, flush=True)
print("done", flush=True)
