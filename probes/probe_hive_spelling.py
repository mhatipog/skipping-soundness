"""Skip-model partition-spelling cell on plain Hive-style directories (no table format).

Directories spell float partition values in many ways (-0.0, -0, NaN, nan, Infinity, 1e2, 100.0, 0.10 ...).
Each engine reads them with the partition column typed DOUBLE. Reference: the same engine reads everything
without a filter, then the same filter runs over those rows held in memory. A difference means directory
pruning (or partition-filter evaluation) disagrees with the engine's own row-level answer on its own parsed values.
Engines: DuckDB, Polars, DataFusion, pyarrow.dataset, Spark.
"""
import math, os, shutil, subprocess, sys
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qphive"); shutil.rmtree(ROOT, ignore_errors=True)
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "datafusion==55.0.0"], check=False)
import pyarrow as pa, pyarrow.parquet as pq, pyarrow.dataset as ds, pyarrow.compute as pc, duckdb, polars as pl, datafusion

SPELLINGS = ["-0.0", "0.0", "-0", "0", "5", "NaN", "nan", "Infinity", "-Infinity", "inf", "1e2", "100.0", "0.10", "0.1", "1.5", "-5"]
TABLE = f"{ROOT}/t"
start = 0
for i, s in enumerate(SPELLINGS):
    d = f"{TABLE}/d={s}"; os.makedirs(d)
    n = 3 + i
    pq.write_table(pa.table({"id": pa.array(range(start, start + n), pa.int64())}), f"{d}/part.parquet"); start += n
NAN = "CAST('NaN' AS DOUBLE)"; INF = "CAST('Infinity' AS DOUBLE)"
PREDS = [("=", 0.0), ("=", -0.0), ("<", 0.0), (">", -0.0), ("<>", 0.0), (">=", 0.0), ("<=", -0.0), ("=", 100.0), ("=", 0.1),
         ("in", (100.0, 0.1)), ("in", (-0.0, 5.0)), (">", 99.0), (">", 1000.0), ("<>", 5.0), ("=", math.nan), ("<>", math.nan),
         (">", math.inf), ("=", math.inf), ("<", math.inf), ("=", -math.inf), ("<", -1.0), ("between", (0.0, 1.0)),
         ("between", (-0.0, -0.0)), ("isnan", None), ("not_between", (0.0, 1000.0))]
def lit(v):
    if isinstance(v, float) and math.isnan(v): return NAN
    if v == math.inf: return INF
    if v == -math.inf: return "CAST('-Infinity' AS DOUBLE)"
    return f"CAST('{'-0.0' if (v == 0 and math.copysign(1, v) < 0) else repr(v)}' AS DOUBLE)"
def sql_pred(op, v, isnan="isnan(d)"):
    if op == "in": return f"d IN ({', '.join(lit(x) for x in v)})"
    if op == "between": return f"d BETWEEN {lit(v[0])} AND {lit(v[1])}"
    if op == "not_between": return f"NOT (d BETWEEN {lit(v[0])} AND {lit(v[1])})"
    if op == "isnan": return isnan
    return f"d {op} {lit(v)}"
Q = "SELECT count(*) AS n, coalesce(sum(id), 0) AS s FROM t WHERE {p}"

def run_duck():
    con = duckdb.connect()
    src = f"read_parquet('{TABLE}/*/*.parquet', hive_partitioning = true, hive_types = {{'d': 'DOUBLE'}})"
    full = con.execute(f"SELECT id, d FROM {src}").to_arrow_table()
    def scan(p): return tuple(con.execute(Q.format(p=p).replace(" FROM t", f" FROM {src}")).fetchall()[0])
    def ref(p):
        c2 = duckdb.connect(); c2.register("t", full); return tuple(c2.execute(Q.format(p=p)).fetchall()[0])
    return full, scan, ref, sql_pred
def run_polars():
    lf = lambda: pl.scan_parquet(f"{TABLE}/**/*.parquet", hive_partitioning=True, hive_schema={"d": pl.Float64})
    full = lf().select("id", "d").collect().to_arrow()
    def scan(p): r = pl.SQLContext(t=lf()).execute(Q.format(p=p), eager=True).row(0); return (r[0], r[1])
    def ref(p): r = pl.SQLContext(t=pl.from_arrow(full)).execute(Q.format(p=p), eager=True).row(0); return (r[0], r[1])
    return full, scan, ref, lambda op, v: sql_pred(op, v, "d IS NAN") if op == "isnan" else sql_pred(op, v)
def run_df():
    def ctx_files():
        ctx = datafusion.SessionContext()
        ctx.register_parquet("t", TABLE, table_partition_cols=[("d", pa.float64())], file_extension=".parquet"); return ctx
    full = pa.table(ctx_files().sql("SELECT id, d FROM t").to_arrow_table())
    def scan(p): r = ctx_files().sql(Q.format(p=p)).to_pylist()[0]; return (r["n"], r["s"])
    def ref(p):
        ctx = datafusion.SessionContext(); ctx.register_record_batches("t", [full.to_batches()])
        r = ctx.sql(Q.format(p=p)).to_pylist()[0]; return (r["n"], r["s"])
    return full, scan, ref, sql_pred
def run_pyarrow():
    dset = ds.dataset(TABLE, format="parquet", partitioning=ds.partitioning(pa.schema([("d", pa.float64())]), flavor="hive"))
    full = dset.to_table(columns=["id", "d"])
    def expr(op, v):
        f = ds.field("d")
        if op == "in": return f.isin(list(v))
        if op == "between": return (f >= v[0]) & (f <= v[1])
        if op == "not_between": return ~((f >= v[0]) & (f <= v[1]))
        if op == "isnan": return pc.is_nan(f)
        return {"=": f == v, "<>": f != v, "<": f < v, ">": f > v, ">=": f >= v, "<=": f <= v}[op]
    def agg(t): ids = t.column("id").to_pylist(); return (len(ids), sum(ids))
    def scan(e): return agg(dset.to_table(filter=e, columns=["id"]))
    def ref(e): return agg(full.filter(e))
    return full, scan, ref, expr
def run_spark():
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    # Spark rejects lowercase 'nan'/'inf' partition values with INVALID_PARTITION_VALUE (a loud error, not a
    # wrong result), so it reads a copy without those two directories.
    t2 = f"{ROOT}/t_spark"
    shutil.copytree(TABLE, t2, ignore=lambda d, names: [n for n in names if n in ("d=nan", "d=inf")])
    rd = lambda: spark.read.schema("id BIGINT, d DOUBLE").parquet(t2)
    rows = rd().select("id", "d").collect()
    full = pa.table({"id": [r[0] for r in rows], "d": [r[1] for r in rows]})
    mem = spark.createDataFrame([(r[0], r[1]) for r in rows], "id BIGINT, d DOUBLE")
    def scan(p): r = rd().where(p).selectExpr("count(*)", "coalesce(sum(id), 0)").collect()[0]; return (r[0], r[1])
    def ref(p): r = mem.where(p).selectExpr("count(*)", "coalesce(sum(id), 0)").collect()[0]; return (r[0], r[1])
    return full, scan, ref, sql_pred

total = wrong = 0
for name, fn in (("duckdb", run_duck), ("polars", run_polars), ("datafusion", run_df), ("pyarrow", run_pyarrow), ("spark", run_spark)):
    try:
        full, scan, ref, mk = fn()
    except Exception as e:  # noqa: BLE001
        print("table", name, "setup failed", str(e).split("\n")[0][:240], flush=True); continue
    parsed = sorted({(str(v)) for v in full.column("d").to_pylist()})
    print("table", name, "parsed d values:", parsed, "rows", full.num_rows, flush=True)
    for op, v in PREDS:
        p = mk(op, v)
        try: want = ref(p)
        except Exception as e:  # noqa: BLE001
            print("table", name, "ref unsupported", str(p)[:80], str(e).split("\n")[0][:100], flush=True); continue
        try: got = scan(p)
        except Exception as e:  # noqa: BLE001
            got = ("error", str(e).split("\n")[0][:160])
        total += 1
        if tuple(got) != tuple(want):
            wrong += 1
            print("FINDING", name, "|", str(p)[:160], "| want", want, "| got", got, flush=True)
print("SUMMARY checks", total, "wrong", wrong, flush=True)
print("done", flush=True)
