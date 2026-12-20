"""pyiceberg: a row filter on a column that is absent from older files compares the column's initial-default
(a Python object such as datetime.date) with the bound literal (internal form, e.g. days since epoch).
Full scans fill the default correctly; filters on it drop or add the old rows, or raise TypeError.

Spark + Iceberg Java only create the v3 table (pyiceberg 0.12 cannot write v3): one Parquet file with id=1,
then columns are added through the Java API with initial-defaults. pyiceberg then reads with row filters.
"""
import glob, os, shutil, sys


def use_java(v):
    for k, val in os.environ.items():
        if k.startswith(f"JAVA_HOME_{v}_"):
            os.environ["JAVA_HOME"] = val; os.environ["PATH"] = os.path.join(val, "bin") + os.pathsep + os.environ["PATH"]
            return val


ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpdf"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
print("jvm java", use_java(21) or use_java(17), flush=True)
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
         .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.12.0")
         .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog").config("spark.sql.catalog.hc.type", "hadoop")
         .config("spark.sql.catalog.hc.warehouse", f"file://{ROOT}/wh").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
spark.sql("CREATE TABLE hc.db.t (id INT) USING iceberg TBLPROPERTIES ('format-version'='3', 'write.format.default'='parquet')")
spark.sql("INSERT INTO hc.db.t VALUES (1)")
jvm = spark._jvm
Ty = jvm.org.apache.iceberg.types.Types
Lit = jvm.org.apache.iceberg.expressions.Literal
# name, Iceberg type, default as a string (Literal.of(str).to(type)), pyiceberg filter literal, a smaller literal
CASES = [
    ("c_long", Ty.LongType.get(), None, "5", "4"),
    ("c_str", Ty.StringType.get(), "US", "'US'", "'AA'"),
    ("c_dec", Ty.DecimalType.of(9, 2), "3.14", "3.14", "1.00"),
    ("c_date", Ty.DateType.get(), "2020-01-01", "'2020-01-01'", "'2019-01-01'"),
    ("c_ts", Ty.TimestampType.withoutZone(), "2020-01-01T12:00:00", "'2020-01-01T12:00:00'", "'2019-01-01T00:00:00'"),
    ("c_tstz", Ty.TimestampType.withZone(), "2020-01-01T12:00:00+00:00", "'2020-01-01T12:00:00+00:00'", "'2019-01-01T00:00:00+00:00'"),
    ("c_time", Ty.TimeType.get(), "12:00:00", "'12:00:00'", "'01:00:00'"),
    ("c_uuid", Ty.UUIDType.get(), "12345678-1234-5678-1234-567812345678", "'12345678-1234-5678-1234-567812345678'",
     "'00000000-0000-0000-0000-000000000001'"),
]
tbl = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, "hc.db.t")
u = tbl.updateSchema()
for name, typ, d, _, _ in CASES:
    lit = Lit.of(jvm.java.lang.Long.valueOf("5")) if d is None else Lit.of(d).to(typ)
    u = u.addColumn(name, typ, lit)
u.commit()
# Spark (Iceberg Java) is the reference: the same filters on the same table
ref = {}
for name, _, _, lit, small in CASES:
    sl = {"c_long": "5", "c_dec": "3.14"}.get(name, lit)
    cast = {"c_date": "DATE", "c_ts": "TIMESTAMP_NTZ", "c_tstz": "TIMESTAMP"}.get(name)
    for op in ("=", "<>", ">="):
        if name in ("c_time", "c_uuid"):
            continue  # no Spark type
        expr = f"{name} {op} CAST({sl} AS {cast})" if cast else f"{name} {op} {sl}"
        try:
            ref[(name, op)] = [r[0] for r in spark.sql(f"SELECT id FROM hc.db.t WHERE {expr}").collect()]
        except Exception as e:
            ref[(name, op)] = "spark error " + [l for l in str(e).splitlines() if l.strip()][0][:80]
meta = max(glob.glob(f"{ROOT}/wh/db/t/metadata/v*.metadata.json"), key=lambda p: int(os.path.basename(p)[1:].split(".")[0]))
spark.stop()

import pyiceberg
from pyiceberg.table import StaticTable
print("polars pyiceberg", pyiceberg.__version__, flush=True)
t = StaticTable.from_metadata(meta)
print("table defaults", {f.name: repr(f.initial_default) for f in t.schema().fields if f.name != "id"}, flush=True)
print("table full_scan", t.scan().to_arrow().to_pylist(), flush=True)
bad = 0
for name, _, _, lit, small in CASES:
    for op, flit, want in (("==", lit, [1]), ("!=", lit, []), (">=", lit, [1]), ("<", lit, []), (">", small, [1])):
        f = f"{name} {op} {flit}"
        try:
            got = sorted(r["id"] for r in t.scan(row_filter=f, selected_fields=("id",)).to_arrow().to_pylist())
        except Exception as e:
            got = "error " + repr(e)[:140]
        sop = {"==": "=", "!=": "<>"}.get(op, op)
        r = ref.get((name, sop), "-")
        bad += got != want
        print(("table OK " if got == want else "FINDING ") + f"{f:52s} pyiceberg {got} want {want} spark {r}", flush=True)
print("SUMMARY wrong", bad, flush=True)
print("done", flush=True)
