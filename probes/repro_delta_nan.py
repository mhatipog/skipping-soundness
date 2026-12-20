"""Minimal repro: delta-rs writes float stats that leave NaN out of min/max; Delta Spark data skipping then
skips files that hold NaN. Control: the same rows written by Delta Spark (which records maxValues NaN)."""
import json, glob, os, shutil, sys
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2)  # JVM stderr interleaves with and garbles stdout lines
sys.stderr = sys.stdout
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpdnan"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
import pyarrow as pa, deltalake
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
         .config("spark.jars.packages", f"io.delta:delta-spark_2.13:{os.environ.get('QP_DELTA', '4.4.1')}")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print("spark", spark.version, "deltalake", deltalake.__version__, flush=True)
# Spark 4.2.1 ships parquet-java 1.17, whose own row-group filter also drops NaN for these files (fixed in
# parquet-java 1.18). Turn Parquet filter pushdown off so only Delta data skipping is under test.
spark.conf.set("spark.sql.parquet.filterPushdown", os.environ.get("QP_PQ_PUSHDOWN", "false"))
rs, sp = f"{ROOT}/rs", f"{ROOT}/sp"
deltalake.write_deltalake(rs, pa.table({"id": pa.array([1, 2], pa.int64()), "d": pa.array([998.0, float("nan")], pa.float64())}))
spark.sql(f"CREATE TABLE delta.`{sp}` (id BIGINT, d DOUBLE) USING delta")
spark.sql(f"INSERT INTO delta.`{sp}` VALUES (1, 998.0), (2, CAST('NaN' AS DOUBLE))")
for name, path in (("delta-rs", rs), ("delta-spark", sp)):
    for f in sorted(glob.glob(f"{path}/_delta_log/*.json")):
        for line in open(f):
            a = json.loads(line).get("add")
            if a: print("table", name, "add.stats", a.get("stats"), flush=True)
for q in ["SELECT id FROM delta.`{p}` WHERE d > 998.0", "SELECT id FROM delta.`{p}` WHERE d <> 998.0",
          "SELECT id FROM delta.`{p}` WHERE d = CAST('NaN' AS DOUBLE)", "SELECT id FROM delta.`{p}` WHERE isnan(d)"]:
    for name, path in (("delta-rs", rs), ("delta-spark", sp)):
        res = {}
        for skip in ("true", "false"):
            spark.conf.set("spark.databricks.delta.stats.skipping", skip)
            res["skipping=" + skip] = [r[0] for r in spark.sql(q.format(p=path)).collect()]
        print("table", name, "|", q.format(p="t"), "->", res, flush=True)
print("done", flush=True)
