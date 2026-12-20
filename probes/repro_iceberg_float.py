"""Minimal Spark SQL reproductions for apache/iceberg#18723 (signed zero) and #9130 (NaN under Spark order).
Each query runs on an Iceberg table and on the same rows in a plain Parquet table (control)."""
import os, shutil
ICE = os.environ.get("QP_ICEBERG", "1.12.0"); SPV = os.environ.get("QP_PYSPARK", "4.0.1")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qprepro"); shutil.rmtree(ROOT, ignore_errors=True)
from pyspark.sql import SparkSession
sv = ".".join(SPV.split(".")[:2])
spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
         .config("spark.jars.packages", f"org.apache.iceberg:iceberg-spark-runtime-{sv}_2.13:{ICE}")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.local.type", "hadoop").config("spark.sql.catalog.local.warehouse", f"{ROOT}/wh")
         .config("spark.sql.warehouse.dir", f"{ROOT}/sw").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print("spark", spark.version, "iceberg", ICE, flush=True)
spark.sql("CREATE NAMESPACE IF NOT EXISTS local.db")
def q(s):
    try: return [tuple(r) for r in spark.sql(s).collect()]
    except Exception as e: return "ERROR " + str(e).split("\n")[0][:200]
SETUP = [
    "CREATE TABLE {t} (id BIGINT, d DOUBLE) USING {u}{p}",
    "INSERT INTO {t} VALUES (1, CAST('-0.0' AS DOUBLE))",
    "INSERT INTO {t} VALUES (2, 5.0)",
]
NSETUP = [
    "CREATE TABLE {t} (id BIGINT, d DOUBLE) USING {u}",
    "INSERT INTO {t} VALUES (1, 1.0), (2, CAST('NaN' AS DOUBLE))",
    "INSERT INTO {t} VALUES (3, CAST('NaN' AS DOUBLE))",
]
for label, setup, p, queries in [
    ("zero", SETUP, "", ["SELECT id FROM {t} WHERE d = 0.0", "SELECT id FROM {t} WHERE d >= 0.0", "SELECT id FROM {t} WHERE d IN (0.0, 7.0)"]),
    ("zero_part", SETUP, " PARTITIONED BY (d)", ["SELECT id FROM {t} WHERE d = 0.0", "SELECT id FROM {t} WHERE d < 0.0",
                                                 "SELECT id FROM {t} WHERE d <> 0.0 ORDER BY id"]),
    ("nan", NSETUP, "", ["SELECT id FROM {t} WHERE d > 1.0 ORDER BY id", "SELECT id FROM {t} WHERE d >= 1.0 ORDER BY id",
                         "SELECT id FROM {t} WHERE NOT (d <= 1.0) ORDER BY id", "SELECT count(*) FROM {t} WHERE d > 1.0"]),
]:
    for u, t in (("iceberg", f"local.db.{label}"), ("parquet", f"default.{label}_pq")):
        pp = p if u == "iceberg" else p.replace("PARTITIONED BY", "PARTITIONED BY")
        for s in setup: r = q(s.format(t=t, u=u, p=pp))
        if u == "iceberg": print("table", label, "values", q(f"SELECT id, CAST(d AS STRING) FROM {t} ORDER BY id"), flush=True)
        for s in queries:
            print("table", label, u, "|", s.format(t="t"), "->", q(s.format(t=t)), flush=True)
print("done", flush=True)
