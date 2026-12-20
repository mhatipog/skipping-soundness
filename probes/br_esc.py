"""Read-side bugs escalated to table state: G (SPARK-61739) through Delta DML, S (ORC-2237) through Iceberg ORC DML.

G: Delta table written by Spark, one file per date around the 1582 gap. Control: the same table and statement with
   spark.sql.parquet.filterPushdown=false. Statements: SELECT, DELETE, UPDATE, MERGE.
S: Iceberg ORC table (one file per row: U+1F600, '', U+FFFF, U+10000, 'z'). Control: the same rows in Iceberg Parquet.
   Statements: SELECT, DELETE, UPDATE (copy-on-write and merge-on-read). Also Spark plain ORC with pushdown on vs off.
"""
import os, shutil, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import br_lib as B
B.quiet_stderr()
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "bresc"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
ICE = os.environ.get("QP_ICEBERG", "1.12.0")
DELTA = os.environ.get("QP_DELTA", "4.4.1")
B.info("spark java", B.use_java(21))
from pyspark.sql import SparkSession
import pyspark
sv = ".".join(pyspark.__version__.split(".")[:2])
PART = os.environ.get("QP_PART", "G")  # G needs Delta (pyspark 4.2.1), S needs Iceberg (pyspark 4.0.1)
b = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
     .config("spark.sql.session.timeZone", "UTC"))
if PART == "G":
    b = (b.config("spark.jars.packages", f"io.delta:delta-spark_2.13:{DELTA}")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
else:
    b = (b.config("spark.jars.packages", f"org.apache.iceberg:iceberg-spark-runtime-{sv}_2.13:{ICE}")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog").config("spark.sql.catalog.hc.type", "hadoop")
         .config("spark.sql.catalog.hc.cache-enabled", "false").config("spark.sql.catalog.hc.warehouse", f"file://{ROOT}/hwh"))
spark = b.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
print("spark", spark.version, "delta", DELTA, "iceberg", ICE, flush=True)
full = lambda t: [tuple(r) for r in spark.sql(f"SELECT id, v FROM {t}").collect()]

# ---------------- G through Delta ----------------
if PART == "G":
  exec(compile(r'''
DATES = ["1582-10-04", "1582-10-10", "1582-10-15", "1582-10-16"]
GPREDS = ["d > DATE'1582-10-10'", "d <> DATE'1582-10-10'", "d = DATE'1582-10-10'", "d >= DATE'1582-10-12'", "d < DATE'1582-10-15'"]
GDML = [("DELETE", "d > DATE'1582-10-10'"), ("UPDATE", "d = DATE'1582-10-10'"), ("DELETE", "d <> DATE'1582-10-10'")]
n_g = 0


def g_table():
    global n_g
    n_g += 1
    path = f"{ROOT}/g{n_g}"
    for k, d in enumerate(DATES):
        spark.sql(f"SELECT {k} AS id, DATE'{d}' AS d, 0 AS v").coalesce(1).write.format("delta").mode("append").save(path)
    return f"delta.`{path}`"


def with_pushdown(on, f):
    spark.conf.set("spark.sql.parquet.filterPushdown", "true" if on else "false")
    try:
        return B.attempt(f)
    finally:
        spark.conf.set("spark.sql.parquet.filterPushdown", "true")


gt = g_table()
for p in GPREDS:
    B.cmp("G", "delta-spark", p, *[with_pushdown(on, lambda: [r[0] for r in spark.sql(f"SELECT id FROM {gt} WHERE {p}").collect()])
                                   for on in (True, False)])
for stmt, cond in GDML:
    res = []
    for on in (True, False):
        t = g_table()
        sql = f"DELETE FROM {t} WHERE {cond}" if stmt == "DELETE" else f"UPDATE {t} SET v = 1 WHERE {cond}"
        res.append(with_pushdown(on, lambda: (spark.sql(sql), full(t))[1]))
    B.cmp("G", "delta-spark", f"{stmt} WHERE {cond}", *res, dml=True)
res = []
for on in (True, False):
    t = g_table()
    res.append(with_pushdown(on, lambda: (spark.sql(f"MERGE INTO {t} x USING (SELECT DATE'1582-10-10' AS k) s ON x.d = s.k "
                                                    "WHEN MATCHED THEN UPDATE SET v = 1"), full(t))[1]))
B.cmp("G", "delta-spark", "MERGE ON d = gap date UPDATE", *res, dml=True)

''', 'G', 'exec'))
# ---------------- S through Iceberg ORC ----------------
if PART == "S":
  exec(compile(r'''
SROWS = [(1, "\U0001F600"), (2, ""), (3, "￿"), (4, "\U00010000"), (5, "z"), (6, "")]
lit = lambda s: "'" + s + "'"
SPREDS = ["s > ''", "s <> ''", "s > 'z'", f"s = {lit(chr(0x1F600))}", f"s >= {lit(chr(0x10000))}", f"s > {lit(chr(0xE000))}",
          f"s < {lit(chr(0xFFFF))}"]
SDML = [("DELETE", "s > 'z'"), ("UPDATE", f"s >= {lit(chr(0x10000))}"), ("DELETE", "s <> ''")]
spark.sql("CREATE NAMESPACE hc.db")
n_s = 0


def s_table(fmt, mode="copy-on-write"):
    global n_s
    n_s += 1
    t = f"hc.db.s{n_s}_{fmt}"
    spark.sql(f"CREATE TABLE {t} (id INT, s STRING, v INT) USING iceberg TBLPROPERTIES ('write.format.default'='{fmt}', "
              f"'write.delete.mode'='{mode}', 'write.update.mode'='{mode}', 'format-version'='2')")
    for k, s in SROWS:
        spark.createDataFrame([(k, s, 0)], "id INT, s STRING, v INT").writeTo(t).append()
    return t


tb, tc = s_table("orc"), s_table("parquet")
for p in SPREDS:
    B.cmp("S", "spark-iceberg-orc", p, *[B.attempt(lambda: [r[0] for r in spark.sql(f"SELECT id FROM {t} WHERE {p}").collect()]) for t in (tb, tc)])
for mode in ("copy-on-write", "merge-on-read"):
    for stmt, cond in SDML:
        res = []
        for fmt in ("orc", "parquet"):
            t = s_table(fmt, mode)
            sql = f"DELETE FROM {t} WHERE {cond}" if stmt == "DELETE" else f"UPDATE {t} SET v = 1 WHERE {cond}"
            res.append(B.attempt(lambda: (spark.sql(sql), full(t))[1]))
        B.cmp("S", "spark-iceberg-orc", f"{stmt} WHERE {cond} [{mode}]", *res, dml=True)
# plain Spark ORC files, pushdown on vs off (the filed reproduction, as a reference point)
for k, s in SROWS:
    spark.createDataFrame([(k, s, 0)], "id INT, s STRING, v INT").coalesce(1).write.mode("append").orc(f"{ROOT}/sorc")
for p in SPREDS:
    res = []
    for on in ("true", "false"):
        spark.conf.set("spark.sql.orc.filterPushdown", on)
        res.append(B.attempt(lambda: [r[0] for r in spark.read.orc(f"{ROOT}/sorc").where(p).select("id").collect()]))
    B.cmp("S", "spark-orc", p, *res)
spark.conf.set("spark.sql.orc.filterPushdown", "true")
''', 'S', 'exec'))
spark.stop()
B.summary()
