"""Skip soundness of parquet-java on files written by non-Java writers.

Writers: pyarrow (Arrow C++), DataFusion (arrow-rs), Polars (own writer). Every file has many small
pages per row group, a page index (column index + offset index) where the writer supports one, and
bloom filters where the writer supports them. Reader under test: Spark, which hands its pushed
filters to parquet-java (row-group statistics, dictionary, bloom and column-index page filtering).
Reference: the same Spark query over the same file with Parquet filter pushdown off, i.e. a full decode.
A difference means parquet-java (or Spark's filter conversion) skipped a unit that held matching rows.

Env: QP_ONLY=type,type  QP_WRITERS=pa,df,pl  QP_LAYOUTS=sorted,desc,blocks,random  QP_ROWS=1200
     QP_NESTED=1 (also wrap the column in a nullable struct)  QP_CONFIGS=vec,row,rowrec
"""
import datetime as dt, decimal as D, json, math, os, random, shutil, struct, subprocess, sys, traceback, warnings, zlib
import numpy as np
from collections import Counter, defaultdict
warnings.filterwarnings("ignore")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qphk"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
env = lambda k, d: [x for x in os.environ.get(k, d).split(",") if x]
ONLY = set(env("QP_ONLY", ""))
WRITERS = env("QP_WRITERS", "pa,df,pl")
LAYOUTS = env("QP_LAYOUTS", "sorted,desc,blocks,random")
CONFIGS = env("QP_CONFIGS", "vec,row,rowrec")
NROWS = int(os.environ.get("QP_ROWS", "1200"))
NESTED = os.environ.get("QP_NESTED", "0") == "1"

try:
    import datafusion  # noqa
except ImportError:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "datafusion==55.0.0"], check=False)
import pyarrow as pa, pyarrow.parquet as pq, polars as pl
try:
    import datafusion
    from datafusion import ParquetWriterOptions
except Exception as e:
    print("datafusion unavailable", repr(e)[:200], flush=True); WRITERS = [w for w in WRITERS if w != "df"]
from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("local[2]").config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.shuffle.partitions", "2").config("spark.driver.memory", "2g")
         .config("spark.sql.files.maxPartitionBytes", "1g").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
jvm_pq = spark.sparkContext._jvm.org.apache.parquet.Version.FULL_VERSION
print("spark", spark.version, "parquet-java", jvm_pq, "pyarrow", pa.__version__, "polars", pl.__version__,
      "datafusion", getattr(datafusion, "__version__", "-") if "df" in WRITERS else "-", flush=True)
hconf = spark.sparkContext._jsc.hadoopConfiguration()

T = dt.datetime.fromisoformat
f32 = lambda x: struct.unpack("f", struct.pack("f", x))[0]
M = "\U0010ffff"
DEC = lambda *xs: [D.Decimal(x) for x in xs]
# name: (arrow type, spark sql type, edge values)
TYPES = {
  "i8": (pa.int8(), "TINYINT", [-128, -2, -1, 0, 1, 2, 126, 127]),
  "i16": (pa.int16(), "SMALLINT", [-32768, -129, -128, -1, 0, 1, 127, 128, 255, 256, 32767]),
  "i32": (pa.int32(), "INT", [-2**31, -2**31 + 1, -65536, -1, 0, 1, 65535, 2**31 - 2, 2**31 - 1]),
  "i64": (pa.int64(), "BIGINT", [-2**63, -2**53 - 1, -2**31 - 1, -1, 0, 1, 2**31, 2**53 + 1, 2**63 - 1]),
  "u8": (pa.uint8(), "SMALLINT", [0, 1, 126, 127, 128, 129, 254, 255]),
  "u16": (pa.uint16(), "INT", [0, 1, 32766, 32767, 32768, 32769, 65534, 65535]),
  "u32": (pa.uint32(), "BIGINT", [0, 1, 2**31 - 2, 2**31 - 1, 2**31, 2**31 + 1, 2**32 - 2, 2**32 - 1]),
  "u64": (pa.uint64(), "DECIMAL(20,0)", [0, 1, 2**63 - 2, 2**63 - 1, 2**63, 2**63 + 1, 2**64 - 2, 2**64 - 1]),
  "f32": (pa.float32(), "FLOAT", [float("-inf"), -f32(3.4e38), -1.0, -f32(1e-45), -0.0, 0.0, f32(1e-45), f32(0.1), 1.0, f32(3.4e38), float("inf"), float("nan")]),
  "f64": (pa.float64(), "DOUBLE", [float("-inf"), -1.0, -5e-324, -0.0, 0.0, 5e-324, 0.1, 1.0, 1.7976931348623157e308, float("inf"), float("nan")]),
  "dec9": (pa.decimal128(9, 2), "DECIMAL(9,2)", DEC("-9999999.99", "-1.00", "-0.01", "0.00", "0.01", "1.00", "2147483.64", "9999999.99")),
  "dec18": (pa.decimal128(18, 3), "DECIMAL(18,3)", DEC("-999999999999999.999", "-4294967.296", "-0.001", "0.000", "0.001", "2147483.648", "999999999999999.999")),
  "dec38": (pa.decimal128(38, 6), "DECIMAL(38,6)", DEC("-99999999999999999999999999999999.999999", "-1.000000", "-0.000001", "0.000000", "0.000001", "9223372036854.775808", "99999999999999999999999999999999.999999")),
  "date": (pa.date32(), "DATE", [dt.date(1, 1, 1), dt.date(1899, 12, 31), dt.date(1969, 12, 31), dt.date(1970, 1, 1), dt.date(2000, 2, 29), dt.date(2038, 1, 19), dt.date(9999, 12, 31)]),
  "tsus": (pa.timestamp("us", tz="UTC"), "TIMESTAMP", [T(x).replace(tzinfo=dt.timezone.utc) for x in ["1900-01-01 00:00:00", "1969-12-31 23:59:59.999999", "1970-01-01 00:00:00", "1970-01-01 00:00:00.000001", "2020-06-01 12:00:00.5", "2262-04-11 23:47:16.854775"]]),
  "tsntz": (pa.timestamp("us"), "TIMESTAMP_NTZ", [T(x) for x in ["1900-01-01 00:00:00", "1969-12-31 23:59:59.999999", "1970-01-01 00:00:00", "2020-06-01 12:00:00.5", "9999-12-31 23:59:59.999999"]]),
  "str": (pa.string(), "STRING", ["", "\x00", "A", "Z", "a", "ab", "b", "z", "\x7f", "ä", "ÿ", "Ā", "￿", "\U0001f600", M,
                                   "p" * 63, "p" * 64, "p" * 64 + "a", "p" * 64 + "b", "p" * 65, "p" * 63 + M, "p" * 63 + "ä" + "q",
                                   M * 20, "q" * 100, "q" * 100 + "\x00"]),
  "bin": (pa.binary(), "BINARY", [b"", b"\x00", b"\x01", b"\x7f", b"\x80", b"\x81", b"\xfe", b"\xff", b"\xff" * 64, b"\xff" * 65,
                                   b"\x7f" * 64 + b"\x80", b"a" * 64 + b"\x00", b"a" * 64 + b"\xff", b"\x80" * 100]),
  "bool": (pa.bool_(), "BOOLEAN", [False, True]),
}

def nb(t, v):
    """Literals around v: v itself and its neighbours in the type's order."""
    out = [v]
    if t in ("i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64"):
        a = TYPES[t][0]
        lo, hi = (0, 2**a.bit_width - 1) if t[0] == "u" else (-2**(a.bit_width - 1), 2**(a.bit_width - 1) - 1)
        out += [x for x in (v - 1, v + 1) if lo <= x <= hi]
    elif t in ("f32", "f64") and not math.isnan(v):
        if t == "f64": out += [math.nextafter(v, -math.inf), math.nextafter(v, math.inf)]
        else: out += [float(np.nextafter(np.float32(v), np.float32(d))) for d in (-np.inf, np.inf)]
    elif t.startswith("dec"):
        q = D.Decimal(1).scaleb(-TYPES[t][0].scale); out += [v - q, v + q]
    elif t == "date":
        for d in (-1, 1):
            try: out.append(v + dt.timedelta(days=d))
            except OverflowError: pass
    elif t in ("tsus", "tsntz"):
        for d in (-1, 1):
            try: out.append(v + dt.timedelta(microseconds=d))
            except OverflowError: pass
    elif t == "str": out += [v + "\x00"] + [v[:k] for k in (1, 63, 64) if k < len(v)]
    elif t == "bin": out += [v + b"\x00"] + [v[:k] for k in (1, 63, 64) if k < len(v)]
    return out

def lit(t, v):
    st = TYPES[t][1]
    if t in ("f32", "f64"):
        s = "'NaN'" if math.isnan(v) else ("'Infinity'" if v == math.inf else ("'-Infinity'" if v == -math.inf else repr(v)))
        return f"CAST({s} AS {st})"
    if t == "date": return f"DATE'{v.isoformat()}'"
    if t == "tsus": return f"TIMESTAMP'{v.replace(tzinfo=None).isoformat(sep=' ')}'"
    if t == "tsntz": return f"TIMESTAMP_NTZ'{v.isoformat(sep=' ')}'"
    if t == "str": return "'" + v.replace("\\", "\\\\").replace("'", "\\'") + "'"
    if t == "bin": return f"X'{v.hex()}'"
    if t == "bool": return "TRUE" if v else "FALSE"
    if t.startswith("dec") or t == "u64": return f"CAST('{v}' AS {st})"
    return f"CAST({v} AS {st})"

def predicates(t, vals, col):
    lits = []
    for v in vals:
        for n in nb(t, v):
            key = (type(n), repr(n))
            if key not in {(type(x), repr(x)) for x in lits}:
                if t.startswith("dec"):
                    p, s = TYPES[t][0].precision, TYPES[t][0].scale
                    if abs(n) >= D.Decimal(10) ** (p - s): continue
                lits.append(n)
    out = [f"{col} IS NULL", f"{col} IS NOT NULL"]
    for l in lits:
        L = lit(t, l)
        out += [f"{col} = {L}", f"{col} <> {L}", f"{col} < {L}", f"{col} <= {L}", f"{col} > {L}", f"{col} >= {L}", f"{col} <=> {L}"]
        if t == "str" and l: out.append(f"startswith({col}, {L})")
    nn = [l for l in lits if not (isinstance(l, float) and math.isnan(l))]
    rng = random.Random(len(nn))
    for _ in range(min(12, len(nn))):
        k = rng.sample(nn, min(len(nn), rng.choice([2, 3, 5])))
        ins = ", ".join(lit(t, x) for x in k)
        out += [f"{col} IN ({ins})", f"{col} NOT IN ({ins})"]
        a, b = sorted(rng.sample(nn, 2)) if t != "bool" else (False, True)
        out += [f"{col} BETWEEN {lit(t, a)} AND {lit(t, b)}", f"({col} < {lit(t, a)} OR {col} > {lit(t, b)})"]
    if t in ("f32", "f64"): out += [f"isnan({col})", f"NOT isnan({col})"]
    return out

def column(t, vals, layout, seed):
    """NROWS values: edge values, many repeats, null runs (some whole pages null), arranged by layout."""
    rng = random.Random(seed)
    xs = [rng.choice(vals) for _ in range(NROWS - 200)]
    key = (lambda x: (math.isnan(x), x)) if t in ("f32", "f64") else (lambda x: x)
    if layout == "sorted": xs.sort(key=key)
    elif layout == "desc": xs.sort(key=key, reverse=True)
    elif layout == "blocks":
        order = list(vals); rng.shuffle(order); xs = [v for v in order for _ in range((NROWS - 200) // len(order))]
    # null runs: 64 nulls at the start, 64 in the middle, 72 scattered
    xs = [None] * 64 + xs[: len(xs) // 2] + [None] * 64 + xs[len(xs) // 2:]
    for _ in range(72): xs.insert(rng.randrange(len(xs)), None)
    return xs

def write(writer, tbl, path, variant):
    if writer == "pa":
        bloom = {("s.v" if c == "s" else c): {"ndv": 64, "fpp": 0.05} for c in tbl.column_names if c != "id"}
        kw = dict(row_group_size=NROWS // 2, write_page_index=True, max_rows_per_page=17, write_batch_size=17, data_page_size=1 << 20,
                  use_dictionary=variant != "plain", data_page_version="2.0" if variant == "v2" else "1.0",
                  store_decimal_as_integer=variant == "v2")
        try: pq.write_table(tbl, path, bloom_filter_options=bloom, **kw)
        except Exception: pq.write_table(tbl, path, **kw)
    elif writer == "df":
        ctx = datafusion.SessionContext()
        df = ctx.from_arrow(tbl)
        opts = ParquetWriterOptions(data_page_row_count_limit=17, write_batch_size=17, max_row_group_size=NROWS // 2,
                                    dictionary_enabled=variant != "plain", writer_version="2.0" if variant == "v2" else "1.0",
                                    statistics_enabled="page", column_index_truncate_length=16 if variant == "v2" else 64,
                                    statistics_truncate_length=16 if variant == "v2" else None,
                                    bloom_filter_on_write=True, bloom_filter_ndv=64, bloom_filter_fpp=0.05,
                                    allow_single_file_parallelism=False)
        os.makedirs(path, exist_ok=True)
        df.write_parquet_with_options(path, opts)
        files = [os.path.join(path, f) for f in os.listdir(path) if f.endswith(".parquet")]
        return files
    elif writer == "pl":
        pl.from_arrow(tbl).write_parquet(path, row_group_size=NROWS // 2, data_page_size=64 if variant != "plain" else 256, statistics="full")
    return [path]

findings = []
def rec(**k): findings.append(k); print("FINDING", json.dumps(k, default=str)[:850], flush=True)

CONF = {  # name: (vectorized, recordLevelFilter)
    "vec": ("true", "false"), "row": ("false", "false"), "rowrec": ("false", "true")}

def set_conf(pushdown, vec="true", recf="false"):
    spark.conf.set("spark.sql.parquet.filterPushdown", pushdown)
    spark.conf.set("spark.sql.parquet.enableVectorizedReader", vec)
    spark.conf.set("spark.sql.parquet.recordLevelFilter.enabled", recf)

def run(chunk, conf):
    set_conf(*conf)
    q = " UNION ALL ".join(f"SELECT {i} AS pid, count(*) AS c, coalesce(sum(id), -1) AS s, coalesce(bit_xor(xxhash64(id)), 0) AS h FROM t WHERE {p}" for i, p in chunk)
    return {r[0]: (r[1], r[2], r[3]) for r in spark.sql(q).collect()}

def scanned_rows(q, conf):
    """Rows the Parquet scan returned for q: below the table size only if row groups or pages were skipped."""
    set_conf(*conf); df = spark.sql(q); df.collect()
    nodes = [df._jdf.queryExecution().executedPlan()]
    while nodes:
        n = nodes.pop(); m = n.metrics()
        if "Scan" in n.nodeName() and m.contains("numOutputRows"): return m.apply("numOutputRows").value()
        ch = n.children(); nodes += [ch.apply(i) for i in range(ch.size())]
    return -1

def check(name, files, preds, want_rows, probe):
    try:
        set_conf("false"); spark.read.parquet(*files).createOrReplaceTempView("t")
        n = spark.sql("SELECT count(*) FROM t").collect()[0][0]
        if n != want_rows: rec(kind="row_count", table=name, got=n, want=want_rows)
    except Exception:
        rec(kind="read_error", table=name, err=traceback.format_exc()[-600:]); return 0, "-"
    try: skip = f"{scanned_rows(f'SELECT id FROM t WHERE {probe}', ('true',) + CONF['vec'])}/{n}"
    except Exception as e: skip = f"err {str(e)[:60]}"
    bad = 0
    idx = list(enumerate(preds))
    for c0 in range(0, len(idx), 60):
        chunk = idx[c0:c0 + 60]
        try: ref = run(chunk, ("false",))
        except Exception as e:
            rec(kind="ref_error", table=name, err=str(e).splitlines()[0][:300]); continue
        for cn in CONFIGS:
            conf = ("true",) + CONF[cn]
            try: got = run(chunk, conf)
            except Exception:
                got = {}
                for i, p in chunk:
                    try: got.update(run([(i, p)], conf))
                    except Exception as e:
                        rec(kind="query_error", table=name, conf=cn, pred=p, err=str(e).splitlines()[0][:300]); got[i] = "ERR"
            for i, p in chunk:
                if got.get(i) == "ERR": continue
                if got.get(i) != ref.get(i):
                    rec(kind="wrong_rows", table=name, conf=cn, pred=p, got=got.get(i), want=ref.get(i)); bad += 1
    return bad, skip

def describe(files):
    try:
        md = pq.ParquetFile(files[0]).metadata
        c = md.row_group(0).column(md.num_columns - 1)
        return f"rg={md.num_row_groups} ci={c.has_column_index} oi={c.has_offset_index} bloom={c.bloom_filter_offset is not None} enc={'/'.join(c.encodings)} phys={c.physical_type} by={md.created_by[:40]}"
    except Exception as e: return f"describe failed {e!r}"[:120]

VARIANTS = {"pa": ["dict", "plain", "v2"], "df": ["dict", "plain", "v2"], "pl": ["dict", "plain"]}
tot = Counter()
for t, (atype, stype, vals) in TYPES.items():
    if ONLY and t not in ONLY: continue
    for layout in LAYOUTS:
        if t == "bool" and layout == "blocks": continue
        xs = column(t, vals, layout, zlib.crc32(f'{t}/{layout}'.encode()))
        shapes = [("flat", "v")] + ([("nested", "s.v")] if NESTED else [])
        for shape, col in shapes:
            ids = pa.array(range(len(xs)), pa.int64())
            if shape == "flat": tbl = pa.table({"id": ids, "v": pa.array(xs, atype)})
            else:
                inner = pa.array(xs, atype)
                parent_null = pa.array([i % 11 == 3 for i in range(len(xs))])
                st = pa.StructArray.from_arrays([inner], names=["v"], mask=parent_null)
                tbl = pa.table({"id": ids, "s": st})
            preds = predicates(t, vals, col)
            srt = sorted((v for v in vals if not (isinstance(v, float) and math.isnan(v))))
            probe = f"{col} = {lit(t, srt[len(srt) // 2])}"
            for w in WRITERS:
                for var in VARIANTS[w]:
                    name = f"{t}_{layout}_{shape}_{w}_{var}"
                    path = f"{ROOT}/{name}" + ("" if w == "df" else ".parquet")
                    try: files = write(w, tbl, path, var)
                    except Exception as e:
                        rec(kind="write_error", table=name, err=repr(e)[:300]); continue
                    bad, skip = check(name, files, preds, len(xs), probe)
                    tot["tables"] += 1; tot["preds"] += len(preds) * len(CONFIGS); tot["wrong"] += bad
                    print("table", name, describe(files), f"probe_scanned={skip}", len(preds), "preds", bad, "wrong", flush=True)

print("SUMMARY", dict(tot), Counter((f["kind"], f["table"].split("_")[0]) for f in findings), flush=True)
