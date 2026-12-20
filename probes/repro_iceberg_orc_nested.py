"""Minimal repro: Iceberg ORC null_value_counts ignore NULL ancestor structs, so IS NULL prunes matching files."""
import os, shutil
ICE = os.environ.get("QP_ICEBERG", "1.12.0")
SPV = os.environ.get("QP_PYSPARK", "4.0.1")
sv, scala = ".".join(SPV.split(".")[:2]), ("2.13" if SPV.startswith("4") else "2.12")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qprep"); shutil.rmtree(ROOT, ignore_errors=True)
for k, v in os.environ.items():
    if k.startswith("JAVA_HOME_17_" if SPV.startswith("3") else "JAVA_HOME_21_"):
        os.environ["JAVA_HOME"] = v; os.environ["PATH"] = v + "/bin:" + os.environ["PATH"]
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
         .config(*(("spark.jars", os.environ["QP_ICEBERG_JAR"]) if os.environ.get("QP_ICEBERG_JAR")
                   else ("spark.jars.packages", f"org.apache.iceberg:iceberg-spark-runtime-{sv}_{scala}:{ICE}")))
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.hc.type", "hadoop").config("spark.sql.catalog.hc.warehouse", f"file://{ROOT}").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print("spark", spark.version, "iceberg", ICE, "jar", os.environ.get("QP_ICEBERG_JAR", "maven"), flush=True)
bad = 0
for fmt in ("orc", "parquet"):
    t = f"hc.db.t_{fmt}"
    spark.sql(f"CREATE TABLE {t} (id INT, st STRUCT<x: INT>) USING iceberg TBLPROPERTIES ('write.format.default'='{fmt}')")
    spark.sql(f"INSERT INTO {t} VALUES (1, NULL), (2, named_struct('x', 5))")
    sel = [r[0] for r in spark.sql(f"SELECT id FROM {t} WHERE st.x IS NULL").collect()]
    nulls = spark.sql(f"SELECT null_value_counts FROM {t}.files").collect()[0][0]
    spark.sql(f"DELETE FROM {t} WHERE st.x IS NULL")
    left = sorted(r[0] for r in spark.sql(f"SELECT id FROM {t}").collect())
    ok = sel == [1] and left == [2]
    bad += not ok
    print(("table" if ok else "FINDING"), fmt, "select", sel, "(want [1])", "after DELETE", left, "(want [2])",
          "null_value_counts", dict(sorted(nulls.items())), flush=True)
print("SUMMARY checks 2 wrong", bad, flush=True)
print("done", flush=True)
