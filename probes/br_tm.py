"""Blast radius of TM (apache/iceberg#19023): truncate(W) wraps near INT_MIN / LONG_MIN.

Bug tables: PARTITIONED BY (truncate(10, i), truncate(10, l)). Control: the same rows, unpartitioned, same writer.
Writers: Spark + Iceberg Java, pyiceberg (pyiceberg-core), Trino. Readers: Spark, pyiceberg, DuckDB iceberg,
Polars, ClickHouse (chDB), Trino. DML on copies: Spark DELETE / UPDATE / MERGE, pyiceberg delete, Trino DELETE / UPDATE.
"""
import glob, json, os, shutil, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import br_lib as B
B.quiet_stderr()
B.pip("chdb", "trino==0.340.0")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "brtm"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
os.chdir(ROOT)  # chDB reads only under cwd
ICE = os.environ.get("QP_ICEBERG", "1.12.0")
BUG = "TM"
IMIN, LMIN = -2147483648, -9223372036854775808
ROWS = [(0, IMIN, LMIN, 0), (1, IMIN + 3, LMIN + 3, 0), (2, -21, -21, 0), (3, 5, 5, 0), (4, 2147483647, 9223372036854775807, 0)]
PREDS = ["i < -21", "i <= -21", f"i = {IMIN}", f"i > {IMIN}", f"i >= {IMIN + 3}", "i < 0", "i <> 5",
         "l < -21", f"l = {LMIN}", f"l > {LMIN}", "l < 0", f"i < 0 AND l < 0"]
DML = [("DELETE", "i < 0"), ("UPDATE", "l < 0"), ("DELETE", f"i = {IMIN}")]
VALUES = ", ".join(f"({a}, {b}, {c}, {d})" for a, b, c, d in ROWS)
META = {}  # (writer, kind) -> metadata json path


def latest(table_dir):
    ms = glob.glob(f"{table_dir}/metadata/*.metadata.json")
    return max(ms, key=os.path.getmtime)


# ---------------- Spark writer + reader + DML ----------------
B.info("spark java", B.use_java(21))
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
         .config("spark.jars.packages", f"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{ICE}")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog").config("spark.sql.catalog.hc.type", "hadoop")
         .config("spark.sql.catalog.hc.cache-enabled", "false")
         .config("spark.sql.catalog.hc.warehouse", f"file://{ROOT}/hwh").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print("spark", spark.version, "iceberg", ICE, flush=True)
spark.sql("CREATE NAMESPACE hc.db")
PART = {"bug": "PARTITIONED BY (truncate(10, i), truncate(10, l))", "ctl": ""}


def sp_make(name, kind):
    spark.sql(f"CREATE TABLE hc.db.{name} (id INT, i INT, l BIGINT, v INT) USING iceberg {PART[kind]}")
    spark.sql(f"INSERT INTO hc.db.{name} VALUES {VALUES}")


def sp_rows(name, where=None):
    q = f"SELECT id FROM hc.db.{name}" + (f" WHERE {where}" if where else "")
    return [r[0] for r in spark.sql(q).collect()]


for kind in ("bug", "ctl"):
    sp_make(f"sp_{kind}", kind)
    META[("spark", kind)] = latest(f"{ROOT}/hwh/db/sp_{kind}")
for p in PREDS:
    B.cmp(f"{BUG}/spark-written", "spark", p, B.attempt(lambda: sp_rows("sp_bug", p)), B.attempt(lambda: sp_rows("sp_ctl", p)))
for n, (stmt, cond) in enumerate(DML):
    res = {}
    for kind in ("bug", "ctl"):
        t = f"sp_{kind}_dml{n}"; sp_make(t, kind)
        sql = f"DELETE FROM hc.db.{t} WHERE {cond}" if stmt == "DELETE" else f"UPDATE hc.db.{t} SET v = 1 WHERE {cond}"
        res[kind] = B.attempt(lambda: (spark.sql(sql), [tuple(r) for r in spark.sql(f"SELECT id, v FROM hc.db.{t}").collect()])[1])
    B.cmp(f"{BUG}/spark-written", "spark", f"{stmt} WHERE {cond}", res["bug"], res["ctl"], dml=True)
res = {}
for kind in ("bug", "ctl"):
    t = f"sp_{kind}_merge"; sp_make(t, kind)
    res[kind] = B.attempt(lambda: (spark.sql(f"MERGE INTO hc.db.{t} x USING (SELECT {IMIN} AS k UNION ALL SELECT -21) s ON x.i = s.k "
                                             "WHEN MATCHED THEN UPDATE SET v = 1"),
                                   [tuple(r) for r in spark.sql(f"SELECT id, v FROM hc.db.{t}").collect()])[1])
B.cmp(f"{BUG}/spark-written", "spark", "MERGE ON i = key UPDATE", res["bug"], res["ctl"], dml=True)
spark.stop()

# ---------------- pyiceberg writer + reader + DML ----------------
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField as F, IntegerType, LongType
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import TruncateTransform
from pyiceberg.table import StaticTable
pyc = SqlCatalog("py", uri=f"sqlite:///{ROOT}/py.db", warehouse=f"file://{ROOT}/pwh"); pyc.create_namespace("db")
SCH = Schema(F(1, "id", IntegerType(), required=False), F(2, "i", IntegerType(), required=False),
             F(3, "l", LongType(), required=False), F(4, "v", IntegerType(), required=False))
SPEC = {"bug": PartitionSpec(PartitionField(2, 1000, TruncateTransform(10), "i_t"), PartitionField(3, 1001, TruncateTransform(10), "l_t")),
        "ctl": PartitionSpec()}
ARROW = pa.table({"id": pa.array([r[0] for r in ROWS], pa.int32()), "i": pa.array([r[1] for r in ROWS], pa.int32()),
                  "l": pa.array([r[2] for r in ROWS], pa.int64()), "v": pa.array([r[3] for r in ROWS], pa.int32())})


def py_make(name, kind):
    t = pyc.create_table(f"db.{name}", schema=SCH, partition_spec=SPEC[kind]); t.append(ARROW); return pyc.load_table(f"db.{name}")


for kind in ("bug", "ctl"):
    META[("pyiceberg", kind)] = py_make(f"py_{kind}", kind).metadata_location.replace("file://", "")


def pyi_rows(meta, p):
    rf = p.replace(" AND ", " and ")
    return StaticTable.from_metadata(meta).scan(row_filter=rf, selected_fields=("id",)).to_arrow().column("id").to_pylist()


for n, (stmt, cond) in enumerate(DML):
    if stmt != "DELETE":
        continue
    res = {}
    for kind in ("bug", "ctl"):
        t = py_make(f"py_{kind}_dml{n}", kind)
        res[kind] = B.attempt(lambda: (t.delete(delete_filter=cond),
                                       [tuple(r.values()) for r in pyc.load_table(t.name()).scan(selected_fields=("id", "v")).to_arrow().to_pylist()])[1])
    B.cmp(f"{BUG}/pyiceberg-written", "pyiceberg", f"DELETE WHERE {cond}", res["bug"], res["ctl"], dml=True)

# ---------------- Python-side readers on Spark- and pyiceberg-written tables ----------------
import duckdb, polars as pl
con = duckdb.connect()
HAVE_DUCK = not isinstance(B.attempt(lambda: con.execute("INSTALL iceberg; LOAD iceberg;")), Exception)
try:
    import chdb
    HAVE_CH = True
    B.info("chdb", chdb.__version__)
except Exception as e:  # noqa: BLE001
    HAVE_CH = False; B.info("chdb unavailable", B.short(e))


def duck_rows(meta, p):
    return [r[0] for r in con.execute(f"SELECT id FROM iceberg_scan('{meta}') WHERE {p}").fetchall()]


def pl_rows(meta, p):
    return pl.SQLContext(t=pl.scan_iceberg(meta)).execute(f"SELECT id FROM t WHERE {p}", eager=True)["id"].to_list()


def ch_rows(meta, p):
    tdir = os.path.relpath(os.path.dirname(os.path.dirname(meta)), ROOT)
    out = str(chdb.query(f"SELECT id FROM icebergLocal('{tdir}') WHERE {p} ORDER BY id", "CSV")).split()
    return [int(x) for x in out]


READERS = {"pyiceberg": pyi_rows, "polars": pl_rows}
if HAVE_DUCK: READERS["duckdb"] = duck_rows
if HAVE_CH: READERS["clickhouse"] = ch_rows
for writer in ("spark", "pyiceberg"):
    for rname, fn in READERS.items():
        for p in PREDS:
            B.cmp(f"{BUG}/{writer}-written", rname, p, B.attempt(lambda: fn(META[(writer, "bug")], p)),
                  B.attempt(lambda: fn(META[(writer, "ctl")], p)))

# ---------------- Trino: reader on all, writer + DML ----------------
B.info("trino java", B.use_java(25))
import trino_server
tsql = trino_server.start(f"{ROOT}/trino", plugins=("iceberg",), catalogs={"iceberg": {
    "connector.name": "iceberg", "iceberg.catalog.type": "TESTING_FILE_METASTORE", "hive.metastore.catalog.dir": f"file://{ROOT}/imeta",
    "fs.hadoop.enabled": "true", "iceberg.register-table-procedure.enabled": "true"}})
TLMIN = "(-9223372036854775807 - 1)"  # Trino rejects the literal 9223372036854775808
q = lambda s: tsql(s.replace(str(LMIN), TLMIN), catalog="iceberg")[0]
q(f"CREATE SCHEMA iceberg.qp WITH (location = 'file://{ROOT}/ischema')")
for (writer, kind), meta in META.items():
    loc = json.load(open(meta))["location"]
    q(f"CALL iceberg.system.register_table(schema_name => 'qp', table_name => '{writer}_{kind}', table_location => '{loc}', "
      f"metadata_file_name => '{os.path.basename(meta)}')")
TPART = {"bug": "WITH (partitioning = ARRAY['truncate(i, 10)', 'truncate(l, 10)'])", "ctl": ""}


def tr_make(name, kind):
    q(f"CREATE TABLE iceberg.qp.{name} (id INT, i INT, l BIGINT, v INT) {TPART[kind]}")
    q(f"INSERT INTO iceberg.qp.{name} SELECT CAST(a AS INTEGER), CAST(b AS INTEGER), CAST(c AS BIGINT), CAST(d AS INTEGER) "
      f"FROM (VALUES {VALUES}) AS x(a, b, c, d)")  # Trino does not coerce bigint literals into INTEGER columns


TR_OK = True
for kind in ("bug", "ctl"):
    r = B.attempt(lambda: tr_make(f"trino_{kind}", kind))
    if isinstance(r, Exception):
        TR_OK = False
        print("FINDING", BUG + "/trino-written", "trino", "| INSERT into", kind, "table fails:", B.short(r), flush=True)
for writer in (("spark", "pyiceberg", "trino") if TR_OK else ("spark", "pyiceberg")):
    for p in PREDS:
        B.cmp(f"{BUG}/{writer}-written", "trino", p, B.attempt(lambda: [r[0] for r in q(f"SELECT id FROM iceberg.qp.{writer}_bug WHERE {p}")]),
              B.attempt(lambda: [r[0] for r in q(f"SELECT id FROM iceberg.qp.{writer}_ctl WHERE {p}")]))
for n, (stmt, cond) in enumerate(DML):
    res = {}
    for kind in ("bug", "ctl"):
        t = f"trino_{kind}_dml{n}"
        if isinstance(B.attempt(lambda: tr_make(t, kind)), Exception):
            continue
        sql = f"DELETE FROM iceberg.qp.{t} WHERE {cond}" if stmt == "DELETE" else f"UPDATE iceberg.qp.{t} SET v = 1 WHERE {cond}"
        res[kind] = B.attempt(lambda: (q(sql), [tuple(r) for r in q(f"SELECT id, v FROM iceberg.qp.{t}")])[1])
    if len(res) == 2:
        B.cmp(f"{BUG}/trino-written", "trino", f"{stmt} WHERE {cond}", res["bug"], res["ctl"], dml=True)
B.summary()
