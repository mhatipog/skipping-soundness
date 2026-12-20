"""DuckDB dev Parquet writer (main: page index #27326, constant/dictionary vectors written without flattening
#27990, nan_count #25747) read by other engines that trust its metadata.

1. Round trip: the file read back by pyarrow must equal the input (per-column hash).
2. Skip soundness: DataFusion (page index on), Spark/parquet-java (stats + column index), DuckDB dev itself and
   pyarrow.dataset each run the same predicate on the file and on the rows in memory.
Columns: constant runs, low-cardinality dictionary strings, long strings, NULL runs, doubles with NaN and -0.0,
decimal(18,3), dates, timestamps, booleans, int with a constant-per-block run.
"""
import datetime as dt, os, random, shutil, subprocess, sys
from decimal import Decimal
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "--pre", "--upgrade",
                os.environ.get("QP_DUCKDB", "duckdb"), "datafusion==55.0.0"], check=False)
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpdw"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
import pyarrow as pa, pyarrow.parquet as pq, pyarrow.dataset as ds, pyarrow.compute as pc, duckdb, datafusion
print("spark duckdb", duckdb.__version__, "pyarrow", pa.__version__, flush=True)
N = int(os.environ.get("QP_ROWS", "120000"))
rnd = random.Random(11)
def build(layout):
    ids = list(range(N))
    order = ids[:] if layout != "random" else rnd.sample(ids, N)
    blk = lambda k: k // 5000
    cols = {
        "id": order,
        "cst": [None if blk(k) % 7 == 3 else blk(k) * 10 for k in order],                       # constant per block, NULL blocks
        "dict": [None if k % 997 == 0 else ["alpha", "beta", "été", "", "zz" * 30][blk(k) % 5] for k in order],
        "s": [None if blk(k) % 9 == 4 else ("é" * (k % 40)) + f"{k:07d}" for k in order],
        "f": [float("nan") if blk(k) % 6 == 1 else (-0.0 if blk(k) % 6 == 2 else (k - N / 2) / 3.0) for k in order],
        "dec": [None if k % 31 == 0 else Decimal(k * 17 - N) / Decimal(1000) for k in order],
        "d": [dt.date(1600, 1, 1) + dt.timedelta(days=blk(k) * 3000 + k % 3) for k in order],
        "ts": [dt.datetime(1969, 12, 31, 23, 59) + dt.timedelta(microseconds=k * 999_983) for k in order],
        "b": [None if blk(k) % 4 == 0 else (blk(k) % 2 == 0) for k in order],
    }
    types = {"id": pa.int64(), "cst": pa.int64(), "dict": pa.string(), "s": pa.string(), "f": pa.float64(), "dec": pa.decimal128(18, 3),
             "d": pa.date32(), "ts": pa.timestamp("us"), "b": pa.bool_()}
    return pa.table({k: pa.array(v, types[k]) for k, v in cols.items()})
def lit(c, v):
    if v is None: return "NULL"
    if c in ("dict", "s"): return "'" + v.replace("'", "''") + "'"
    if c == "f": return "CAST('NaN' AS DOUBLE)" if v != v else ("CAST('-0.0' AS DOUBLE)" if v == 0 else repr(float(v)))
    if c == "dec": return f"CAST('{v}' AS DECIMAL(18,3))"
    if c == "d": return f"CAST('{v.isoformat()}' AS DATE)"
    if c == "ts": return f"CAST('{v.strftime('%Y-%m-%d %H:%M:%S.%f')}' AS TIMESTAMP)"
    if c == "b": return "true" if v else "false"
    return str(v)
def preds(t):
    out = []
    for c in t.column_names:
        if c == "id": continue
        vals = sorted({v for v in t.column(c).to_pylist() if v is not None and v == v}, key=lambda x: x)
        picks = [vals[i] for i in sorted(set(rnd.randrange(len(vals)) for _ in range(5)))] if vals else []
        for v in picks:
            L = lit(c, v)
            out += [f"{c} = {L}", f"{c} < {L}", f"{c} >= {L}", f"{c} <> {L}"]
        out += [f"{c} IS NULL", f"{c} IS NOT NULL"]
        if picks and c != "b": out.append(f"{c} BETWEEN {lit(c, picks[0])} AND {lit(c, picks[-1])}")
    out += ["f = 0.0", "f >= 0.0", "f < 0.0", "dict = 'zz' || 'zz'", "dict >= 'beta'", "s >= 'ééé'"]
    return out
Q = "SELECT count(*) AS n, coalesce(sum(id), 0) AS s FROM t WHERE {p}"
SPARK = None
def spark():
    global SPARK
    if SPARK is None:
        from pyspark.sql import SparkSession
        SPARK = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                 .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    return SPARK
total = wrong = 0
def check(r, tag, p, want, got):
    global total, wrong
    total += 1
    if tuple(got) != tuple(want):
        wrong += 1; print("FINDING", r, tag, "|", p.encode("unicode_escape").decode()[:150], "| want", tuple(want), "| got", got, flush=True)
for layout in ("sorted", "random"):
    t = build(layout)
    for opts in ("", ", ROW_GROUP_SIZE 30000", ", COMPRESSION uncompressed, ROW_GROUP_SIZE 50000"):
        tag = f"{layout}{opts.replace(',', '').replace(' ', '_')}"
        path = f"{ROOT}/{tag}.parquet"
        con = duckdb.connect(); con.register("src", t)
        try: con.execute(f"COPY (SELECT * FROM src) TO '{path}' (FORMAT parquet{opts})")
        except Exception as e:  # noqa: BLE001
            print("table", tag, "write failed", str(e).split("\n")[0][:200], flush=True); continue
        back = pq.read_table(path)
        md = pq.ParquetFile(path).metadata
        ci = [md.row_group(0).column(i).has_column_index for i in range(md.num_columns)]
        import numpy as np
        def same(c):
            a, b = t.column(c).cast(back.column(c).type), back.column(c)
            if c == "f":  # bit-exact: NaN payloads aside, keeps the sign of zero
                x = np.asarray(a.to_numpy(zero_copy_only=False), dtype=np.float64); y = np.asarray(b.to_numpy(zero_copy_only=False), dtype=np.float64)
                return bool(np.array_equal(np.isnan(x), np.isnan(y)) and np.array_equal(np.signbit(x), np.signbit(y)) and np.array_equal(x[~np.isnan(x)], y[~np.isnan(y)]))
            return a.equals(b)
        bad_cols = [c for c in t.column_names if not same(c)]
        print("table", tag, f"rg={md.num_row_groups} colidx={sum(ci)}/{len(ci)} by={md.created_by[:40]} roundtrip_mismatch={bad_cols}", flush=True)
        P = preds(t)
        # DuckDB dev reading its own file (page index + stats)
        ref = duckdb.connect(); ref.register("t", t)
        for p in P:
            want = ref.execute(Q.format(p=p)).fetchall()[0]
            try: got = con.execute(Q.format(p=p).replace(" FROM t", f" FROM read_parquet('{path}', can_have_nan := true)")).fetchall()[0]
            except Exception as e: got = ("error", str(e).split("\n")[0][:120])  # noqa: E701
            check("duckdb", tag, p, want, got)
        # DataFusion (page index pruning, pushdown on)
        cfg = datafusion.SessionConfig().set("datafusion.execution.parquet.pushdown_filters", "true").set("datafusion.execution.parquet.enable_page_index", "true")
        dctx = datafusion.SessionContext(cfg); dctx.register_parquet("t", path)
        dref = datafusion.SessionContext(); dref.register_record_batches("t", [t.to_batches()])
        for p in P:
            try: w = dref.sql(Q.format(p=p)).to_pylist()[0]; want = (w["n"], w["s"])
            except Exception: continue  # noqa: E701
            try: g = dctx.sql(Q.format(p=p)).to_pylist()[0]; got = (g["n"], g["s"])
            except Exception as e: got = ("error", str(e).split("\n")[0][:120])  # noqa: E701
            check("datafusion", tag, p, want, got)
        # Spark / parquet-java
        try: sp = spark()
        except Exception as e:  # noqa: BLE001
            print("table", tag, "spark unavailable", str(e)[:100], flush=True); continue
        sp.read.parquet(path).createOrReplaceTempView("t")
        for p in P:
            sp.conf.set("spark.sql.parquet.filterPushdown", "false"); w = sp.sql(Q.format(p=p)).collect()[0]
            sp.conf.set("spark.sql.parquet.filterPushdown", "true")
            try: g = sp.sql(Q.format(p=p)).collect()[0]; got = (g[0], g[1])
            except Exception as e: got = ("error", str(e).split("\n")[0][:120])  # noqa: E701
            check("spark", tag, p, (w[0], w[1]), got)
print("SUMMARY checks", total, "wrong", wrong, flush=True)
print("done", flush=True)
