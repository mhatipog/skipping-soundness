"""Blast radius of the nested-null chain IN (apache/iceberg#19064) + ON (ORC-2238).

Bug table: Iceberg ORC (Spark + Iceberg Java writes null_value_count 0 for st.x when only the parent struct is NULL,
and ORC's SARG skips row groups on IS NULL). Control: the same rows in an Iceberg Parquet table, same writer.
One file per insert so file pruning matters. Readers: Spark, Trino Iceberg, pyiceberg, ClickHouse (chDB), DuckDB.
DML on copies (copy-on-write and merge-on-read): Spark DELETE / UPDATE / MERGE, Trino DELETE / UPDATE.
"""
import glob, json, os, shutil, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import br_lib as B
B.quiet_stderr()
B.pip("chdb", "trino==0.340.0")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "brin"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
os.chdir(ROOT)
ICE = os.environ.get("QP_ICEBERG", "1.12.0")
BUG = "IN+ON"
INSERTS = ["(1, NULL, 0)", "(2, named_struct('x', 5), 0)", "(3, named_struct('x', CAST(NULL AS INT)), 0)",
           "(4, NULL, 0), (5, named_struct('x', 7), 0)"]
PREDS = ["st.x IS NULL", "st.x IS NOT NULL", "st IS NULL", "st.x IS NULL AND id > 0", "NOT (st.x IS NOT NULL)",
         "st.x IS NULL OR id = 2", "st.x = 5"]
DML = [("DELETE", "st.x IS NULL"), ("UPDATE", "st.x IS NULL"), ("DELETE", "st.x IS NULL OR id = 2")]
FMT = {"bug": "orc", "ctl": "parquet"}
MODES = ("copy-on-write", "merge-on-read")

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


def mk(name, kind, mode="copy-on-write"):
    spark.sql(f"CREATE TABLE hc.db.{name} (id INT, st STRUCT<x: INT>, v INT) USING iceberg TBLPROPERTIES "
              f"('write.format.default'='{FMT[kind]}', 'write.delete.mode'='{mode}', 'write.update.mode'='{mode}', "
              f"'write.merge.mode'='{mode}', 'format-version'='2')")
    for ins in INSERTS:
        spark.sql(f"INSERT INTO hc.db.{name} VALUES {ins}")


def latest(tdir):
    return max(glob.glob(f"{tdir}/metadata/*.metadata.json"), key=os.path.getmtime)


rows = lambda name, p: [r[0] for r in spark.sql(f"SELECT id FROM hc.db.{name} WHERE {p}").collect()]
for k in ("bug", "ctl"):
    mk(f"t_{k}", k)
B.info("null_value_counts bug", [dict(r[0]) for r in spark.sql("SELECT null_value_counts FROM hc.db.t_bug.files").collect()])
for p in PREDS:
    B.cmp(BUG, "spark", p, B.attempt(lambda: rows("t_bug", p)), B.attempt(lambda: rows("t_ctl", p)))
for mode in MODES:
    for n, (stmt, cond) in enumerate(DML):
        res = {}
        for k in ("bug", "ctl"):
            t = f"d_{k}_{n}_{mode[:1]}"; mk(t, k, mode)
            sql = f"DELETE FROM hc.db.{t} WHERE {cond}" if stmt == "DELETE" else f"UPDATE hc.db.{t} SET v = 1 WHERE {cond}"
            res[k] = B.attempt(lambda: (spark.sql(sql), [tuple(r) for r in spark.sql(f"SELECT id, v FROM hc.db.{t}").collect()])[1])
        B.cmp(BUG, "spark", f"{stmt} WHERE {cond} [{mode}]", res["bug"], res["ctl"], dml=True)
    res = {}
    for k in ("bug", "ctl"):
        t = f"m_{k}_{mode[:1]}"; mk(t, k, mode)
        res[k] = B.attempt(lambda: (spark.sql(f"MERGE INTO hc.db.{t} x USING (SELECT 1 AS k UNION ALL SELECT 3 UNION ALL SELECT 4) s "
                                              "ON x.id = s.k AND x.st.x IS NULL WHEN MATCHED THEN DELETE"),
                                    [tuple(r) for r in spark.sql(f"SELECT id, v FROM hc.db.{t}").collect()])[1])
    B.cmp(BUG, "spark", f"MERGE ON id AND st.x IS NULL DELETE [{mode}]", res["bug"], res["ctl"], dml=True)
META = {k: latest(f"{ROOT}/hwh/db/t_{k}") for k in ("bug", "ctl")}
TMETA = {}
for n in range(len(DML)):
    for k in ("bug", "ctl"):
        mk(f"x_{k}_{n}", k, "merge-on-read")
        TMETA[(k, n)] = latest(f"{ROOT}/hwh/db/x_{k}_{n}")
spark.stop()

# ---------------- pyiceberg, DuckDB, chDB ----------------
from pyiceberg.table import StaticTable
pyi = lambda meta, p: StaticTable.from_metadata(meta).scan(row_filter=p.replace(" AND ", " and ").replace(" OR ", " or ").replace("NOT ", "not "),
                                                           selected_fields=("id",)).to_arrow().column("id").to_pylist()
for p in PREDS:
    if "st IS NULL" in p:
        continue  # pyiceberg filters reference primitive fields only
    B.cmp(BUG, "pyiceberg", p, *[B.attempt(lambda: pyi(META[k], p)) for k in ("bug", "ctl")])
import duckdb
con = duckdb.connect()
if not isinstance(B.attempt(lambda: con.execute("INSTALL iceberg; LOAD iceberg;")), Exception):
    for p in PREDS:
        B.cmp(BUG, "duckdb", p, *[B.attempt(lambda: [r[0] for r in con.execute(f"SELECT id FROM iceberg_scan('{META[k]}') WHERE {p}").fetchall()])
                                  for k in ("bug", "ctl")])
try:
    import chdb
    for p in PREDS:
        B.cmp(BUG, "clickhouse", p, *[B.attempt(lambda: [int(x) for x in str(chdb.query(
            f"SELECT id FROM icebergLocal('{os.path.relpath(os.path.dirname(os.path.dirname(META[k])), ROOT)}') WHERE {p} ORDER BY id",
            "CSV")).split()]) for k in ("bug", "ctl")])
except ImportError as e:
    B.info("chdb unavailable", e)

# ---------------- Trino ----------------
B.info("trino java", B.use_java(25))
import trino_server
tsql = trino_server.start(f"{ROOT}/trino", plugins=("iceberg",), catalogs={"iceberg": {
    "connector.name": "iceberg", "iceberg.catalog.type": "TESTING_FILE_METASTORE", "hive.metastore.catalog.dir": f"file://{ROOT}/imeta",
    "fs.hadoop.enabled": "true", "iceberg.register-table-procedure.enabled": "true"}})
q = lambda s: tsql(s, catalog="iceberg")[0]
q(f"CREATE SCHEMA iceberg.qp WITH (location = 'file://{ROOT}/ischema')")


def reg(name, meta):
    q(f"CALL iceberg.system.register_table(schema_name => 'qp', table_name => '{name}', "
      f"table_location => '{json.load(open(meta))['location']}', metadata_file_name => '{os.path.basename(meta)}')")


for k in ("bug", "ctl"):
    reg(f"t_{k}", META[k])
for p in PREDS:
    B.cmp(BUG, "trino", p, *[B.attempt(lambda: [r[0] for r in q(f"SELECT id FROM iceberg.qp.t_{k} WHERE {p}")]) for k in ("bug", "ctl")])
# Trino DML on Spark-written tables (separate copies made by Spark above)
for n, (stmt, cond) in enumerate(DML):
    res = {}
    for k in ("bug", "ctl"):
        name = f"tr_{k}_{n}"
        r = B.attempt(lambda: reg(name, TMETA[(k, n)]))
        if isinstance(r, Exception):
            B.info("register failed", name, B.short(r))
        sql = f"DELETE FROM iceberg.qp.{name} WHERE {cond}" if stmt == "DELETE" else f"UPDATE iceberg.qp.{name} SET v = 1 WHERE {cond}"
        res[k] = B.attempt(lambda: (q(sql), [tuple(r) for r in q(f"SELECT id, v FROM iceberg.qp.{name}")])[1])
    B.cmp(BUG, "trino", f"{stmt} WHERE {cond}", res["bug"], res["ctl"], dml=True)
B.summary()
