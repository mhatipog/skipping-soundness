"""Partition-spelling cell for non-float Hive partition types (BIGINT, DECIMAL, DATE, TIMESTAMP, BOOLEAN, VARCHAR).

Same method as probe_hive_spelling.py: per engine, typed partition column; reference = the engine's own filter
over its own parsed values held in memory; a difference means directory pruning disagrees with row evaluation.
If an engine rejects the full spelling set (a loud error), it retries with the core subset.
"""
import datetime as dt, os, shutil, subprocess, sys
from decimal import Decimal
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qphive2"); shutil.rmtree(ROOT, ignore_errors=True)
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "datafusion==55.0.0"], check=False)
import pyarrow as pa, pyarrow.parquet as pq, pyarrow.dataset as ds, duckdb, polars as pl, datafusion

TYPES = {  # name: (core spellings, extra spellings, duckdb, polars, arrow, spark sql type)
    "bigint": (["7", "0", "-7", "10"], ["07", "+7", "-0", "007", "0010"], "BIGINT", pl.Int64, pa.int64(), "BIGINT"),
    "decimal": (["1.50", "0.00", "10.00"], ["1.5", "01.5", "+1.5", "0", "-0.00", "10"], "DECIMAL(5,2)", pl.Decimal(5, 2), pa.decimal128(5, 2), "DECIMAL(5,2)"),
    "date": (["2026-01-02", "1582-10-15", "1970-01-01"], ["2026-1-2", "2026-01-2", "1582-10-10", "0001-01-01"], "DATE", pl.Date, pa.date32(), "DATE"),
    "timestamp": (["2026-01-02 03:04:05", "1970-01-01 00:00:00"],
                  ["2026-01-02T03:04:05", "2026-01-02 03:04:05.000", "2026-01-02 03%3A04%3A05", "2026-01-02 03:04:05.5", "2026-01-02 03:04:05.500000"],
                  "TIMESTAMP", pl.Datetime("us"), pa.timestamp("us"), "TIMESTAMP"),
    "boolean": (["true", "false"], ["TRUE", "True", "FALSE"], "BOOLEAN", pl.Boolean, pa.bool_(), "BOOLEAN"),
    "varchar": (["a", "a b", "b"], ["a%20b", "a%2Fb", "%C3%A9", "é", "A"], "VARCHAR", pl.String, pa.string(), "STRING"),
}
def write(tname, spellings):
    root = f"{ROOT}/{tname}_{len(spellings)}"; start = 0
    for i, s in enumerate(spellings):
        d = os.path.join(root, f"p={s}"); os.makedirs(d, exist_ok=True)
        n = 2 + i
        pq.write_table(pa.table({"id": pa.array(range(start, start + n), pa.int64())}), f"{d}/part{i}.parquet"); start += n
    return root

def lit(v, sqltype):
    if isinstance(v, bool): return "true" if v else "false"
    if isinstance(v, dt.datetime): return f"CAST('{v.strftime('%Y-%m-%d %H:%M:%S.%f')}' AS {sqltype})"
    if isinstance(v, dt.date): return f"CAST('{v.isoformat()}' AS {sqltype})"
    if isinstance(v, str): return "'" + v.replace("'", "''") + "'"
    return f"CAST('{v}' AS {sqltype})"
Q = "SELECT count(*) AS n, coalesce(sum(id), 0) AS s FROM t WHERE {p}"
def preds(vals, sqltype):
    out = []
    for v in vals[:6]:
        L = lit(v, sqltype)
        out += [f"p = {L}", f"p <> {L}", f"p >= {L}", f"p <= {L}", f"p BETWEEN {L} AND {L}"]
        if not isinstance(v, bool): out += [f"p > {L}", f"p < {L}"]
    if len(vals) >= 2: out.append(f"p IN ({lit(vals[0], sqltype)}, {lit(vals[1], sqltype)})")
    return out

def eng_duck(root, T):
    src = f"read_parquet('{root}/*/*.parquet', hive_partitioning = true, hive_types = {{'p': '{T[2]}'}})"
    full = duckdb.connect().execute(f"SELECT id, p FROM {src}").to_arrow_table()
    def scan(q): return tuple(duckdb.connect().execute(q.replace(" FROM t", f" FROM {src}")).fetchall()[0])
    def ref(q): c = duckdb.connect(); c.register("t", full); return tuple(c.execute(q).fetchall()[0])
    return full, scan, ref, T[2]
def eng_polars(root, T):
    lf = lambda: pl.scan_parquet(f"{root}/**/*.parquet", hive_partitioning=True, hive_schema={"p": T[3]})
    full = lf().select("id", "p").collect().to_arrow()
    def scan(q): r = pl.SQLContext(t=lf()).execute(q, eager=True).row(0); return (r[0], r[1])
    def ref(q): r = pl.SQLContext(t=pl.from_arrow(full)).execute(q, eager=True).row(0); return (r[0], r[1])
    return full, scan, ref, T[2]
def eng_df(root, T):
    def ctx():
        c = datafusion.SessionContext(); c.register_parquet("t", root, table_partition_cols=[("p", T[4])], file_extension=".parquet"); return c
    full = pa.table(ctx().sql("SELECT id, p FROM t").to_arrow_table())
    def scan(q): r = ctx().sql(q).to_pylist()[0]; return (r["n"], r["s"])
    def ref(q):
        c = datafusion.SessionContext(); c.register_record_batches("t", [full.to_batches()]); r = c.sql(q).to_pylist()[0]; return (r["n"], r["s"])
    return full, scan, ref, T[2]
SPARK = None
def eng_spark(root, T):
    global SPARK
    from pyspark.sql import SparkSession
    if SPARK is None:
        SPARK = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                 .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    rd = lambda: SPARK.read.schema(f"id BIGINT, p {T[5]}").parquet(root)
    rows = rd().select("id", "p").collect()
    full = pa.table({"id": [r[0] for r in rows], "p": [r[1] for r in rows]})
    mem = SPARK.createDataFrame([(r[0], r[1]) for r in rows], f"id BIGINT, p {T[5]}")
    def run(df, q):
        r = df.where(q.split(" WHERE ", 1)[1]).selectExpr("count(*)", "coalesce(sum(id), 0)").collect()[0]; return (r[0], r[1])
    return full, (lambda q: run(rd(), q)), (lambda q: run(mem, q)), T[5]

total = wrong = 0
for tname, T in TYPES.items():
    for ename, eng in (("duckdb", eng_duck), ("polars", eng_polars), ("datafusion", eng_df), ("spark", eng_spark)):
        setup = None
        for label, spellings in (("full", T[0] + T[1]), ("core", T[0])):
            root = write(tname, spellings)
            try:
                setup = eng(root, T); break
            except Exception as e:  # noqa: BLE001
                print("table", tname, ename, label, "setup failed", str(e).split("\n")[0][:200], flush=True)
        if setup is None: continue
        full, scan, ref, sqltype = setup
        vals = sorted({v for v in full.column("p").to_pylist() if v is not None}, key=lambda x: (str(type(x)), x))
        print("table", tname, ename, label, "parsed", [str(v) for v in vals][:12], "rows", full.num_rows, flush=True)
        for p in preds(vals, sqltype):
            q = Q.format(p=p)
            try: want = ref(q)
            except Exception as e:  # noqa: BLE001
                continue
            try: got = scan(q)
            except Exception as e:  # noqa: BLE001
                got = ("error", str(e).split("\n")[0][:160])
            total += 1
            if tuple(got) != tuple(want):
                wrong += 1
                print("FINDING", tname, ename, label, "|", p[:150], "| want", want, "| got", got, flush=True)
print("SUMMARY checks", total, "wrong", wrong, flush=True)
print("done", flush=True)
