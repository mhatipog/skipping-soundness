"""Probe: are the Delta gap-date failures Spark Parquet pushdown (bug G) or Delta data skipping?"""
import datetime as dt, os, shutil
import pyarrow as pa
from deltalake import write_deltalake, DeltaTable
from pyspark.sql import SparkSession
R = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpgap"); shutil.rmtree(R, ignore_errors=True)
spark = (SparkSession.builder.master("local[2]").config("spark.jars.packages", "io.delta:delta-spark_2.13:4.0.0")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.showConsoleProgress", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
vals = [dt.date(1582, 10, 4), dt.date(1582, 10, 10), dt.date(1582, 10, 15), dt.date(2020, 1, 1)]
ts = [dt.datetime(1582, 10, 4, 12, tzinfo=dt.timezone.utc), dt.datetime(1582, 10, 10, 12, tzinfo=dt.timezone.utc), dt.datetime(2020, 1, 1, tzinfo=dt.timezone.utc)]
for name, arr in (("d", pa.array(vals, pa.date32())), ("t", pa.array(ts, pa.timestamp("us", tz="UTC")))):
    p = f"{R}/{name}"
    for i in range(len(arr)):
        write_deltalake(p, pa.table({"id": pa.array([i], pa.int64()), "v": arr.slice(i, 1)}), mode="append")
    files = DeltaTable(p).file_uris()
    preds = ["v = DATE'1582-10-10'", "v > DATE'1582-10-05'", "v <> DATE'1582-10-10'"] if name == "d" else \
            ["v = TIMESTAMP'1582-10-10 12:00:00'", "v >= TIMESTAMP'1582-10-10 12:00:00'"]
    for pred in preds:
        out = {}
        for mode, conf in {"parquet_pushdown_off": {"spark.sql.parquet.filterPushdown": "false"},
                           "parquet_pushdown_on": {"spark.sql.parquet.filterPushdown": "true"}}.items():
            for k, v in conf.items(): spark.conf.set(k, v)
            out[mode] = sorted(r[0] for r in spark.read.parquet(*files).where(pred).select("id").collect())
        for skip in ("true", "false"):
            for pd in ("true", "false"):
                spark.conf.set("spark.databricks.delta.stats.skipping", skip); spark.conf.set("spark.sql.parquet.filterPushdown", pd)
                out[f"delta_skipping={skip}_pushdown={pd}"] = sorted(r[0] for r in spark.read.format("delta").load(p).where(pred).select("id").collect())
        print("FINDING" if len({str(v) for v in out.values()}) > 1 else "SAME", name, pred, out, flush=True)
    print("done", name, open(sorted(__import__("glob").glob(p + "/_delta_log/*.json"))[1]).read().split('"stats":')[1][:200], flush=True)
print("SUMMARY probe done")
