"""Probe for the NaN finding: Spark/parquet-java skips NaN rows of files whose writer leaves NaN out of min/max.

For each writer (pyarrow, DataFusion/arrow-rs, Polars, and Spark itself as the Java control) a DOUBLE and a
FLOAT column of 0..999 plus 10 NaN rows (NaN in its own row group and page, and NaN mixed into a page).
Each predicate runs with pushdown off (reference), pushdown on, and pushdown on with one parquet-java
filter level left on at a time (stats / dictionary / bloom / column index), so the dropping level is named.
QP_PARQUET_JARS=1.18.1 swaps pyspark's parquet-java jars for that version from Maven Central first.
"""
import glob, math, os, shutil, subprocess, sys, urllib.request
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpnan"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
PJ = os.environ.get("QP_PARQUET_JARS", "")
import pyspark
jars = os.path.join(os.path.dirname(pyspark.__file__), "jars")
if PJ:
    for old in glob.glob(f"{jars}/parquet-*.jar"):
        name = os.path.basename(old).rsplit("-", 1)[0]
        url = f"https://repo1.maven.org/maven2/org/apache/parquet/{name}/{PJ}/{name}-{PJ}.jar"
        urllib.request.urlretrieve(url, f"{jars}/{name}-{PJ}.jar"); os.remove(old)
print("spark-jars", sorted(os.path.basename(j) for j in glob.glob(f"{jars}/parquet-*.jar")), flush=True)
try:
    import datafusion
except ImportError:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "datafusion==55.0.0"], check=False); import datafusion
import pyarrow as pa, pyarrow.parquet as pq, polars as pl
from datafusion import ParquetWriterOptions
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[1]").config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print("spark", spark.version, spark.sparkContext._jvm.org.apache.parquet.Version.FULL_VERSION, flush=True)
hc = spark.sparkContext._jsc.hadoopConfiguration()

nan = float("nan")
vals = [float(i) for i in range(1000)] + [nan] * 10            # NaN rows last: own page and row group
mixed = [float(i) if i % 100 else nan for i in range(1000)]     # NaN mixed into pages with finite values
files = {}
for shape, xs in (("tail", vals), ("mixed", mixed)):
    t = pa.table({"id": pa.array(range(len(xs)), pa.int64()), "d": pa.array(xs, pa.float64()), "f": pa.array(xs, pa.float32())})
    p = f"{ROOT}/pa_{shape}.parquet"
    kw = dict(row_group_size=500, write_page_index=True, max_rows_per_page=50, write_batch_size=50)
    try: pq.write_table(t, p, bloom_filter_options={"d": {"ndv": 1000, "fpp": 0.05}, "f": {"ndv": 1000, "fpp": 0.05}}, **kw)
    except Exception as e: print("table pa bloom unsupported", repr(e)[:100]); pq.write_table(t, p, **kw)
    files[f"pa_{shape}"] = p
    d = f"{ROOT}/df_{shape}"; os.makedirs(d)
    datafusion.SessionContext().from_arrow(t).write_parquet_with_options(d, ParquetWriterOptions(
        data_page_row_count_limit=50, write_batch_size=50, max_row_group_size=500, statistics_enabled="page",
        bloom_filter_on_write=True, allow_single_file_parallelism=False)); files[f"df_{shape}"] = d
    p = f"{ROOT}/pl_{shape}.parquet"; pl.from_arrow(t).write_parquet(p, row_group_size=500, data_page_size=64, statistics="full"); files[f"pl_{shape}"] = p
    d = f"{ROOT}/spark_{shape}"
    spark.createDataFrame(t.to_pandas()).coalesce(1).write.option("parquet.block.size", 4000).option("parquet.page.row.count.limit", 50) \
        .option("parquet.bloom.filter.enabled", "true").parquet(d); files[f"spark_{shape}"] = d

def md(path):
    f = path if path.endswith(".parquet") else glob.glob(f"{path}/*.parquet")[0]
    m = pq.ParquetFile(f).metadata; out = []
    for r in range(m.num_row_groups):
        s = m.row_group(r).column(1).statistics
        out.append(f"[{s.min if s and s.has_min_max else '-'},{s.max if s and s.has_min_max else '-'}]")
    return f"rg={m.num_row_groups} d_minmax={' '.join(out)} by={m.created_by[:30]}"

LEVELS = {"all": dict(stats="true", dictionary="true", bloom="true", columnindex="true"),
          "stats": dict(stats="true", dictionary="false", bloom="false", columnindex="false"),
          "dict": dict(stats="false", dictionary="true", bloom="false", columnindex="false"),
          "bloom": dict(stats="false", dictionary="false", bloom="true", columnindex="false"),
          "colidx": dict(stats="false", dictionary="false", bloom="false", columnindex="true")}
def level(name):
    for k, v in LEVELS[name].items(): hc.set(f"parquet.filter.{k}.enabled", v)

PREDS = []
for c, ty in (("d", "DOUBLE"), ("f", "FLOAT")):
    N = f"CAST('NaN' AS {ty})"; I = f"CAST('Infinity' AS {ty})"
    PREDS += [f"{c} = {N}", f"{c} <=> {N}", f"{c} >= {N}", f"{c} > {I}", f"{c} >= {I}", f"{c} > CAST(998 AS {ty})",
              f"{c} IN ({N}, CAST(5 AS {ty}))", f"{c} <> CAST(5 AS {ty})", f"NOT ({c} < CAST(998 AS {ty}))", f"isnan({c})"]

for name, path in files.items():
    print("table", name, md(path), flush=True)
    for pred in PREDS:
        res = {}
        for mode in ("ref", "all", "stats", "dict", "bloom", "colidx"):
            spark.conf.set("spark.sql.parquet.filterPushdown", "false" if mode == "ref" else "true")
            level("all" if mode == "ref" else mode)
            for vec in ("true", "false"):
                spark.conf.set("spark.sql.parquet.enableVectorizedReader", vec)
                df = spark.read.parquet(path)
                res[(mode, vec)] = df.where(pred).count()
        ref = res[("ref", "true")]
        bad = {f"{m}/{'vec' if v == 'true' else 'row'}": n for (m, v), n in res.items() if n != ref}
        if bad: print("FINDING", name, "|", pred, "| want", ref, "| got", bad, flush=True)
print("SUMMARY done", flush=True)
