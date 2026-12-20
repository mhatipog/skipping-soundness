"""Verify the exact G snippet: a pyarrow-written DATE 1582-10-10 and equality pushdown in Spark."""
import datetime, os, shutil, pyarrow as pa, pyarrow.parquet as pq
from pyspark.sql import SparkSession
d = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "gap2"); shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
pq.write_table(pa.table({"d": pa.array([datetime.date(1582, 10, 10)], pa.date32())}), f"{d}/a.parquet")
spark = SparkSession.builder.master("local[1]").config("spark.ui.showConsoleProgress", "false").getOrCreate()
for pd in ("true", "false"):
    spark.conf.set("spark.sql.parquet.filterPushdown", pd)
    for q in ("d = DATE'1582-10-10'", "d >= DATE'1582-10-10'", "d <= DATE'1582-10-10'"):
        print("FINDING" if pd == "true" else "done", spark.version, "pushdown", pd, q, spark.read.parquet(d).where(q).count(), flush=True)
print("SUMMARY probe_gap_pyarrow")
