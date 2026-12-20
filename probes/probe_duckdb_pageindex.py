"""DuckDB (dev build, main after #27326 'read and write the page index') page-index pruning vs other writers.

Writers: pyarrow (page index, pages of 17 rows), DataFusion/arrow-rs (page-level stats, column index truncated
to 16 bytes), Spark/parquet-java (column index). Columns: int64, int32, double (NaN pages), string (non-ASCII,
long, shared prefixes), decimal(18,3), date, timestamp(us), boolean, nullable everything with all-NULL pages.
Reference: the same SQL in the same DuckDB over the rows held in memory (read with pyarrow).
"""
import datetime as dt, glob, os, random, shutil, subprocess, sys
from decimal import Decimal
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "--pre", "--upgrade",
                os.environ.get("QP_DUCKDB", "duckdb"), "datafusion==55.0.0"], check=False)
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpdpi"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
import pyarrow as pa, pyarrow.parquet as pq, duckdb, datafusion
from datafusion import ParquetWriterOptions
print("spark duckdb", duckdb.__version__, "pyarrow", pa.__version__, flush=True)
N = 680
rnd = random.Random(7)
def col_values(kind, layout):
    base = list(range(N))
    if layout == "random": rnd.shuffle(base)
    out = []
    for i, k in enumerate(base):
        page = i // 17
        if layout == "blocks" and page % 5 == 2: out.append(None); continue  # whole NULL pages
        if layout != "blocks" and k % 23 == 0: out.append(None); continue
        out.append(k)
    def conv(k):
        if k is None: return None
        if kind == "i64": return k * 1_000_003 - 300_000_000
        if kind == "i32": return k - 340
        if kind == "f64":
            if (k // 17) % 7 == 3: return float("nan")
            return (k - 340) / 8.0
        if kind == "str": return ["", "a", "ab", "é", "éé" * 20, "zz" * 40, "\U0001F600", "a" * 17][k % 8] + f"{k:04d}"
        if kind == "dec": return Decimal(k * 7 - 2000) / Decimal(1000)
        if kind == "date": return dt.date(1500, 1, 1) + dt.timedelta(days=k * 401)
        if kind == "ts": return dt.datetime(1969, 12, 31, 23, 59, 59) + dt.timedelta(microseconds=k * 1_000_037)
        if kind == "bool": return k % 3 == 0
    return [conv(k) for k in out]
TYPES = {"i64": pa.int64(), "i32": pa.int32(), "f64": pa.float64(), "str": pa.string(), "dec": pa.decimal128(18, 3),
         "date": pa.date32(), "ts": pa.timestamp("us"), "bool": pa.bool_()}
def table(layout):
    cols = {"id": pa.array(range(N), pa.int64())}
    for k, t in TYPES.items(): cols[k] = pa.array(col_values(k, layout), t)
    return pa.table(cols)
def write(writer, t, path):
    if writer == "pa":
        pq.write_table(t, path, row_group_size=N // 2, write_page_index=True, max_rows_per_page=17, write_batch_size=17, data_page_size=1 << 20)
    elif writer == "df":
        d = path + "_d"; os.makedirs(d)
        ctx = datafusion.SessionContext()
        ctx.from_arrow(t).write_parquet_with_options(d, ParquetWriterOptions(data_page_row_count_limit=17, write_batch_size=17,
            max_row_group_size=N // 2, statistics_enabled="page", column_index_truncate_length=16, allow_single_file_parallelism=False))
        shutil.move(glob.glob(f"{d}/*.parquet")[0], path); shutil.rmtree(d)
    elif writer == "spark":
        from pyspark.sql import SparkSession
        sp = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
              .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS").getOrCreate())
        sp.sparkContext._jsc.hadoopConfiguration().set("parquet.page.row.count.limit", "17")
        sp.sparkContext._jsc.hadoopConfiguration().set("parquet.block.size", str(16 * 1024))
        d = path + "_d"
        sp.createDataFrame([tuple(r.values()) for r in t.to_pylist()],
                           "id BIGINT, i64 BIGINT, i32 INT, f64 DOUBLE, str STRING, dec DECIMAL(18,3), date DATE, ts TIMESTAMP_NTZ, bool BOOLEAN").coalesce(1).write.option("parquet.page.row.count.limit", "17").parquet(d)
        shutil.move(glob.glob(f"{d}/*.parquet")[0], path); shutil.rmtree(d)
def lit(k, v):
    if v is None: return "NULL"
    if k == "str": return "'" + v.replace("'", "''") + "'"
    if k == "f64": return "'NaN'::DOUBLE" if v != v else repr(float(v))
    if k == "dec": return f"{v}::DECIMAL(18,3)"
    if k == "date": return f"DATE '{v.isoformat()}'"
    if k == "ts": return f"TIMESTAMP '{v.strftime('%Y-%m-%d %H:%M:%S.%f')}'"
    if k == "bool": return "true" if v else "false"
    return str(v)
def preds(t):
    out = []
    for k in TYPES:
        vals = [v for v in t.column(k).to_pylist() if v is not None]
        picks = sorted(set(rnd.sample(range(len(vals)), 6)))
        for i in picks:
            L = lit(k, vals[i])
            out += [f"{k} = {L}", f"{k} < {L}", f"{k} <= {L}", f"{k} > {L}", f"{k} >= {L}", f"{k} <> {L}"]
        a, b = lit(k, vals[picks[0]]), lit(k, vals[picks[-1]])
        out += [f"{k} BETWEEN {a} AND {b}", f"{k} IN ({a}, {b})", f"{k} IS NULL", f"{k} IS NOT NULL", f"NOT ({k} BETWEEN {a} AND {b})"]
        if k == "str":
            out += [f"{k} LIKE 'a%'", f"{k} LIKE 'éé%'", f"{k} >= 'zz'", f"{k} < 'é'", f"prefix({k}, 'zzzz')"]
        if k == "f64":
            out += ["isnan(f64)", "f64 > 1e9", "f64 = 'NaN'::DOUBLE", "NOT (f64 < 0)"]
    return out
Q = "SELECT count(*), coalesce(sum(id), 0), bit_xor(hash(id)) FROM t WHERE {p}"
total = wrong = 0
for layout in ("sorted", "blocks", "random"):
    t = table(layout)
    for writer in os.environ.get("QP_WRITERS", "pa,df,spark").split(","):
        path = f"{ROOT}/{writer}_{layout}.parquet"
        try: write(writer, t, path)
        except Exception as e:  # noqa: BLE001
            print("table", writer, layout, "write failed", str(e).split("\n")[0][:200], flush=True); continue
        mem = pq.read_table(path)
        md = pq.ParquetFile(path).metadata
        c0 = md.row_group(0).column(1)
        print("table", writer, layout, f"rg={md.num_row_groups} colidx={c0.has_column_index} by={md.created_by[:40]}", flush=True)
        ref = duckdb.connect(); ref.register("t", mem)
        con = duckdb.connect()
        opt = ", can_have_nan := true" if os.environ.get("QP_CAN_HAVE_NAN") else ""
        for p in preds(t):
            try: want = tuple(ref.execute(Q.format(p=p)).fetchall()[0])
            except Exception:  # noqa: BLE001
                continue
            try: got = tuple(con.execute(Q.format(p=p).replace(" FROM t", f" FROM read_parquet('{path}'{opt})")).fetchall()[0])
            except Exception as e:  # noqa: BLE001
                got = ("error", str(e).split("\n")[0][:160])
            total += 1
            if got != want:
                wrong += 1
                print("FINDING", writer, layout, "|", p.encode("unicode_escape").decode()[:150], "| want", want[:2], "| got", got[:2], flush=True)
print("SUMMARY checks", total, "wrong", wrong, flush=True)
print("done", flush=True)
