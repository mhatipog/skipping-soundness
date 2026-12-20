"""Skip-model float + partition-spelling cells: Delta tables from Delta Spark and delta-rs, read by other engines.

Writers: Delta Spark ("sp": stats with maxValues "NaN", min/max -0.0, partition values "-0.0"/"NaN") and
delta-rs ("rs": NaN-excluding stats, partition values "-0"/"NaN"), plain and partitioned by d.
Readers: DuckDB delta extension (delta-kernel-rs), delta-rs QueryBuilder (DataFusion), Polars scan_delta.
Each reader's reference is the same SQL in the same engine over the same rows held in memory (no stats, no
partitions), so the check is "pruning/partition decoding changed the answer", under that engine's semantics.
"""
import glob, json, math, os, shutil, subprocess, sys
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpdreaders"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "datafusion==55.0.0"], check=False)
import pyarrow as pa, duckdb, deltalake, polars as pl
from deltalake import DeltaTable, QueryBuilder
import datafusion
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.jars.packages", f"io.delta:delta-spark_2.13:{os.environ.get('QP_DELTA', '4.4.1')}")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate())
con = duckdb.connect()
try:
    con.execute("INSTALL delta; LOAD delta;"); HAVE_DUCK = True
except Exception as e:  # noqa: BLE001
    HAVE_DUCK = False; print("spark duckdb delta extension unavailable", str(e)[:200], flush=True)
print("spark", spark.version, "deltalake", deltalake.__version__, "duckdb", duckdb.__version__, "polars", pl.__version__,
      "datafusion", datafusion.__version__, flush=True)

nan = float("nan")
SETS = {
    "L_nan": [[998.0] * 40 + [nan] * 10, [float(i) for i in range(50)], [nan] * 50],
    "tail": [[float(i) for i in range(40)] + [nan] * 10, [float(i) for i in range(100, 150)]],
    "negzero": [[-0.0] * 50, [5.0] * 50],
    "poszero": [[0.0] * 50, [-5.0] * 50],
    "mixzero": [[-0.0] * 25 + [0.0] * 25, [5.0] * 50],
}
def unit_tables(units):
    out, start = [], 0
    for vals in units:
        out.append(pa.table({"id": pa.array(range(start, start + len(vals)), pa.int64()),
                             "d": pa.array(vals, pa.float64())})); start += len(vals)
    return out
def make(kind, sname, units):
    path = f"{ROOT}/{kind}_{sname}"; part = ["d"] if kind.endswith("_part") else []
    for t in unit_tables(units):
        if kind.startswith("sp"):
            w = spark.createDataFrame([(r["id"], r["d"]) for r in t.to_pylist()], "id BIGINT, d DOUBLE").write.format("delta").mode("append")
            (w.partitionBy(*part) if part else w).save(path)
        else:
            deltalake.write_deltalake(path, t, mode="append", partition_by=part or None)
    return path
def adds(path):
    out = []
    for f in sorted(glob.glob(f"{path}/_delta_log/*.json")):
        for line in open(f):
            a = json.loads(line).get("add")
            if a:
                s = json.loads(a.get("stats") or "{}")
                out.append(f"[{s.get('minValues', {}).get('d')},{s.get('maxValues', {}).get('d')} pv={a.get('partitionValues', {}).get('d')}]")
    return " ".join(sorted(set(out)))[:300]

N = "CAST('NaN' AS DOUBLE)"
PREDS = ["d <> 998.0", "d > 998.0", "d >= 998.0", "d < 998.0", "NOT (d <= 998.0)", "NOT (d < 998.0)", f"d = {N}", f"d <> {N}",
         f"d IN ({N}, 999.0)", "d NOT IN (998.0, 999.0)", "d IS DISTINCT FROM 998.0", "NOT (d BETWEEN 0.0 AND 998.0)",
         f"d > CAST('Infinity' AS DOUBLE)", "isnan(d)",
         "d = 0.0", "d = -0.0", "d >= 0.0", "d <= -0.0", "d < 0.0", "d > -0.0", "d <> 0.0", "d IN (0.0, 7.0)", "d IN (-0.0, 7.0)",
         "d BETWEEN 0.0 AND 0.0", "d BETWEEN -0.0 AND -0.0", "d IS NOT DISTINCT FROM 0.0", "d IS NOT DISTINCT FROM -0.0"]
Q = "SELECT count(*) AS n, coalesce(sum(id), 0) AS s FROM t WHERE {p}"

def duck_ref(tbl, p):
    return tuple(duckdb.connect().execute(Q.format(p=p).replace(" FROM t", " FROM tbl")).fetchall()[0])
def duck_scan(path, p):
    return tuple(con.execute(Q.format(p=p).replace(" FROM t", f" FROM delta_scan('{path}')")).fetchall()[0])
def df_ref(tbl, p):
    ctx = datafusion.SessionContext(); ctx.register_record_batches("t", [tbl.to_batches()])
    r = ctx.sql(Q.format(p=p)).to_pylist()[0]; return (r["n"], r["s"])
def rs_scan(path, p):
    r = pa.table(QueryBuilder().register("t", DeltaTable(path)).execute(Q.format(p=p)).read_all()).to_pylist()[0]
    return (r["n"], r["s"])
def duckpq_scan(path, p):  # control: DuckDB's own Parquet reader on the same data files, no Delta log
    files = sorted(glob.glob(f"{path}/**/*.parquet", recursive=True))
    if "=" in os.path.relpath(files[0], path):  # partitioned: d lives in the directory name, not the file
        raise RuntimeError("skip partitioned")
    return tuple(duckdb.connect().execute(Q.format(p=p).replace(" FROM t", f" FROM read_parquet({files!r})")).fetchall()[0])
def pl_expr(p):  # polars SQL over a LazyFrame
    return p.replace("isnan(d)", "d IS NAN") if False else p
def pl_ref(tbl, p):
    r = pl.SQLContext(t=pl.from_arrow(tbl)).execute(Q.format(p=p), eager=True).row(0); return (r[0], r[1])
def pl_scan(path, p):
    r = pl.SQLContext(t=pl.scan_delta(path)).execute(Q.format(p=p), eager=True).row(0); return (r[0], r[1])
READERS = {"duckdb": (duck_ref, duck_scan), "duckdb-parquet": (duck_ref, duckpq_scan), "delta-rs": (df_ref, rs_scan),
           "polars": (pl_ref, pl_scan)}
if not HAVE_DUCK: READERS.pop("duckdb")

total = wrong = 0
for kind in os.environ.get("QP_KINDS", "sp,sp_part,rs,rs_part").split(","):
    for sname, units in SETS.items():
        try: path = make(kind, sname, units)
        except Exception as e:  # noqa: BLE001
            print("table", kind, sname, "create failed", str(e).split("\n")[0][:200], flush=True); continue
        tbl = pa.concat_tables(unit_tables(units))
        print("table", kind, sname, adds(path), flush=True)
        for rname, (ref, scan) in READERS.items():
            for p in PREDS:
                try: want = ref(tbl, p)
                except Exception as e:  # noqa: BLE001
                    continue  # predicate not supported by this engine
                try: got = scan(path, p)
                except Exception as e:  # noqa: BLE001
                    if "skip partitioned" in str(e): continue
                    got = ("error", str(e).split("\n")[0][:160])
                total += 1
                if tuple(got) != tuple(want):
                    wrong += 1
                    print("FINDING", rname, kind, sname, "|", p, "| want", want, "| got", got, flush=True)
print("SUMMARY checks", total, "wrong", wrong, flush=True)
print("done", flush=True)
