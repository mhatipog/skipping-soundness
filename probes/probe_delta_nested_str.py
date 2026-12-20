"""Skip-model nested-null and string-order cells on Delta (writers Delta Spark / delta-rs; readers Delta Spark,
delta-rs QueryBuilder, DuckDB delta extension).

Nested null: files of only parent-NULL rows, only child-NULL rows, mixed, and no NULLs. If a writer's
nullCount for s.x excludes rows where s is NULL, `s.x IS NULL` skips files that hold matching rows.
String edges: Delta truncates string stats to a 32-character prefix; the max gets a tie-breaker (Delta Spark)
or an incremented last character (delta-rs). Values whose 33rd character is U+10FFFF, or whose prefix ends in
U+10FFFF / U+D7FF / U+FFFF, test whether the stored max still bounds the real max.
Reference per reader: Delta Spark with skipping off; delta-rs / DuckDB: same SQL over the rows in memory.
"""
import glob, json, os, shutil, subprocess, sys
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpdns"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "datafusion==55.0.0"], check=False)
import pyarrow as pa, duckdb, deltalake, datafusion
from deltalake import DeltaTable, QueryBuilder
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
         .config("spark.jars.packages", f"io.delta:delta-spark_2.13:{os.environ.get('QP_DELTA', '4.4.1')}")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate())
spark.conf.set("spark.sql.parquet.filterPushdown", "false")
con = duckdb.connect()
try: con.execute("INSTALL delta; LOAD delta;"); HAVE_DUCK = True
except Exception: HAVE_DUCK = False
print("spark", spark.version, "deltalake", deltalake.__version__, "duckdb", duckdb.__version__, flush=True)

E = "é" * 32
UNITS = [  # rows: (s struct-or-None, v string)
    [(None, "a")] * 3,                                               # parent NULL only
    [({"x": None}, "b")] * 3,                                        # child NULL only
    [({"x": 1}, "c"), (None, "d"), ({"x": None}, "e")],              # mixed
    [({"x": 2}, E + "\U0010FFFFx"), ({"x": 3}, E)],                  # 33rd char is U+10FFFF
    [({"x": 4}, "a" * 31 + "\U0010FFFF" + "zz"), ({"x": 5}, "a" * 31 + "퟿" + "zz"), ({"x": 6}, "a" * 31 + "￿" + "zz")],
    [({"x": 7}, "z" * 40 + "\U0001F600")],
]
STRUCT = pa.struct([("x", pa.int64())])
def unit_table(rows, start):
    return pa.table({"id": pa.array(range(start, start + len(rows)), pa.int64()),
                     "s": pa.array([r[0] for r in rows], STRUCT), "v": pa.array([r[1] for r in rows], pa.string())})
def make(kind):
    path = f"{ROOT}/{kind}"; start = 0; tabs = []
    for rows in UNITS:
        t = unit_table(rows, start); start += len(rows); tabs.append(t)
        if kind == "sp":
            spark.createDataFrame([(r["id"], r["s"], r["v"]) for r in t.to_pylist()], "id BIGINT, s STRUCT<x: BIGINT>, v STRING") \
                .write.format("delta").mode("append").save(path)
        else:
            deltalake.write_deltalake(path, t, mode="append")
    return path, pa.concat_tables(tabs)
def stats(path):
    out = []
    for f in sorted(glob.glob(f"{path}/_delta_log/*.json")):
        for line in open(f):
            a = json.loads(line).get("add")
            if a: out.append(a.get("stats", "")[:260].encode("unicode_escape").decode())
    return out

def lit(s): return "'" + s.replace("'", "''") + "'"
VALS = sorted({r[1] for u in UNITS for r in u})
PREDS = ["s.x IS NULL", "s.x IS NOT NULL", "s IS NULL", "s IS NOT NULL", "s.x = 1", "s.x > 3"]
for v in VALS:
    PREDS += [f"v = {lit(v)}", f"v >= {lit(v)}", f"v > {lit(v)}", f"v <= {lit(v)}"]
Q = "SELECT count(*) AS n, coalesce(sum(id), 0) AS s FROM t WHERE {p}"
def df_pred(p): return p.replace("s.x", "s['x']")

total = wrong = 0
for kind in ("sp", "rs"):
    try: path, mem = make(kind)
    except Exception as e:  # noqa: BLE001
        print("table", kind, "create failed", str(e).split("\n")[0][:240], flush=True); continue
    for s_ in stats(path): print("table", kind, "stats", s_, flush=True)
    sdf = lambda: spark.read.format("delta").load(path)
    def spark_run(p, skip):
        spark.conf.set("spark.databricks.delta.stats.skipping", skip)
        r = sdf().where(p).selectExpr("count(*)", "coalesce(sum(id), 0)").collect()[0]; return (r[0], r[1])
    def rs_run(p):
        r = pa.table(QueryBuilder().register("t", DeltaTable(path)).execute(Q.format(p=df_pred(p))).read_all()).to_pylist()[0]; return (r["n"], r["s"])
    def rs_ref(p):
        c = datafusion.SessionContext(); c.register_record_batches("t", [mem.to_batches()]); r = c.sql(Q.format(p=df_pred(p))).to_pylist()[0]; return (r["n"], r["s"])
    def duck_run(p): return tuple(con.execute(Q.format(p=p).replace(" FROM t", f" FROM delta_scan('{path}')")).fetchall()[0])
    def duck_ref(p): c = duckdb.connect(); c.register("t", mem); return tuple(c.execute(Q.format(p=p)).fetchall()[0])
    readers = {"delta-spark": (lambda p: spark_run(p, "false"), lambda p: spark_run(p, "true")), "delta-rs": (rs_ref, rs_run)}
    if HAVE_DUCK: readers["duckdb"] = (duck_ref, duck_run)
    for rname, (ref, run) in readers.items():
        for p in PREDS:
            try: want = ref(p)
            except Exception as e:  # noqa: BLE001
                print("table", kind, rname, "ref failed", p.encode("unicode_escape").decode()[:80], str(e).split("\n")[0][:120], flush=True); continue
            try: got = run(p)
            except Exception as e:  # noqa: BLE001
                got = ("error", str(e).split("\n")[0][:160])
            total += 1
            if tuple(got) != tuple(want):
                wrong += 1
                print("FINDING", rname, kind, "|", p.encode("unicode_escape").decode()[:170], "| want", want, "| got", got, flush=True)
print("SUMMARY checks", total, "wrong", wrong, flush=True)
print("done", flush=True)
