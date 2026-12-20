"""Blast radius of DN (delta-io/delta-rs#5074): delta-rs float stats leave NaN out of min/max.

Bug table: written by delta-rs with default stats. Control: the same rows written by delta-rs with
delta.dataSkippingNumIndexedCols = 0 (no column stats), so readers cannot skip. Same files layout (3 appends).
Readers: Delta Spark, delta-rs (DataFusion), DuckDB delta, Polars scan_delta, Trino Delta Lake, ClickHouse (chDB).
DML on copies: Delta Spark DELETE / UPDATE, delta-rs delete / update, Trino DELETE.
QP_PQ_PUSHDOWN (default false) isolates Delta skipping from parquet-java 1.17's own NaN row-group bug in Spark.
"""
import glob, json, os, shutil, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import br_lib as B
B.quiet_stderr()
B.pip("chdb", "trino==0.340.0", "datafusion==55.0.0")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "brdn"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
os.chdir(ROOT)
BUG = "DN"
import pyarrow as pa, deltalake
from deltalake import DeltaTable, QueryBuilder, write_deltalake
nan = float("nan")
UNITS = [[998.0] * 4 + [nan] * 2, [0.0, 1.0, 2.0, 3.0, 4.0, 5.0], [nan] * 3, [2000.0, 3000.0]]
PREDS = ["d > 998.0", "d >= 998.0", "d <> 998.0", "NOT (d <= 998.0)", "d NOT IN (998.0, 999.0)", "d > 5.0",
         "d IS DISTINCT FROM 998.0", "NOT (d BETWEEN 0.0 AND 998.0)", "d > 2500.0", "d <> 3000.0"]
DML = [("DELETE", "d > 998.0"), ("UPDATE", "d <> 998.0"), ("DELETE", "d > 2500.0")]


def units():
    out, k = [], 0
    for vals in UNITS:
        out.append(pa.table({"id": pa.array(range(k, k + len(vals)), pa.int64()), "d": pa.array(vals, pa.float64()),
                             "v": pa.array([0] * len(vals), pa.int64())})); k += len(vals)
    return out


def make(name, kind):
    path = f"{ROOT}/{name}"
    for t in units():
        write_deltalake(path, t, mode="append",
                        configuration=None if kind == "bug" else {"delta.dataSkippingNumIndexedCols": "0"})
    return path


def stats(path):
    out = []
    for f in sorted(glob.glob(f"{path}/_delta_log/*.json")):
        for line in open(f):
            a = json.loads(line).get("add")
            if a:
                s = json.loads(a.get("stats") or "{}")
                out.append(f"[{s.get('minValues', {}).get('d')},{s.get('maxValues', {}).get('d')}]")
    return " ".join(out)


P = {k: make(f"rs_{k}", k) for k in ("bug", "ctl")}
B.info("deltalake", deltalake.__version__, "bug stats", stats(P["bug"]), "| ctl stats", stats(P["ctl"]))
if not ("998" in stats(P["bug"]) and "998" not in stats(P["ctl"])):
    print("SETUP_FAIL control table still has d stats or bug table has none", flush=True)

# ---------------- delta-rs (DataFusion) ----------------
def rs_rows(path, p):
    return [r["id"] for r in pa.table(QueryBuilder().register("t", DeltaTable(path)).execute(f"SELECT id FROM t WHERE {p}").read_all()).to_pylist()]


def full(path):
    return [tuple(r.values()) for r in DeltaTable(path).to_pyarrow_table(columns=["id", "v"]).to_pylist()]


for p in PREDS:
    B.cmp(BUG, "delta-rs", p, B.attempt(lambda: rs_rows(P["bug"], p)), B.attempt(lambda: rs_rows(P["ctl"], p)))
for n, (stmt, cond) in enumerate(DML):
    res = {}
    for kind in ("bug", "ctl"):
        path = make(f"rs_{kind}_dml{n}", kind)
        res[kind] = B.attempt(lambda: ((DeltaTable(path).delete(cond) if stmt == "DELETE" else DeltaTable(path).update({"v": "1"}, predicate=cond)),
                                       full(path))[1])
    B.cmp(BUG, "delta-rs", f"{stmt} WHERE {cond}", res["bug"], res["ctl"], dml=True)

# ---------------- DuckDB, Polars, chDB ----------------
import duckdb, polars as pl
con = duckdb.connect()
if not isinstance(B.attempt(lambda: con.execute("INSTALL delta; LOAD delta;")), Exception):
    for p in PREDS:
        B.cmp(BUG, "duckdb", p, *[B.attempt(lambda: [r[0] for r in con.execute(f"SELECT id FROM delta_scan('{P[k]}') WHERE {p}").fetchall()])
                                  for k in ("bug", "ctl")])
for p in PREDS:
    B.cmp(BUG, "polars", p, *[B.attempt(lambda: pl.SQLContext(t=pl.scan_delta(P[k])).execute(f"SELECT id FROM t WHERE {p}", eager=True)["id"].to_list())
                              for k in ("bug", "ctl")])
try:
    import chdb
    for p in PREDS:
        B.cmp(BUG, "clickhouse", p, *[B.attempt(lambda: [int(x) for x in str(chdb.query(
            f"SELECT id FROM deltaLakeLocal('{P[k]}') WHERE {p} ORDER BY id", "CSV")).split()]) for k in ("bug", "ctl")])
except ImportError as e:
    B.info("chdb unavailable", e)

# ---------------- Delta Spark ----------------
B.info("spark java", B.use_java(21))
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
         .config("spark.jars.packages", f"io.delta:delta-spark_2.13:{os.environ.get('QP_DELTA', '4.4.1')}")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.parquet.filterPushdown", os.environ.get("QP_PQ_PUSHDOWN", "false"))
print("spark", spark.version, "delta", os.environ.get("QP_DELTA", "4.4.1"), flush=True)
for p in PREDS:
    B.cmp(BUG, "delta-spark", p, *[B.attempt(lambda: [r[0] for r in spark.sql(f"SELECT id FROM delta.`{P[k]}` WHERE {p}").collect()])
                                   for k in ("bug", "ctl")])
for n, (stmt, cond) in enumerate(DML):
    res = {}
    for kind in ("bug", "ctl"):
        path = make(f"sp_{kind}_dml{n}", kind)
        sql = f"DELETE FROM delta.`{path}` WHERE {cond}" if stmt == "DELETE" else f"UPDATE delta.`{path}` SET v = 1 WHERE {cond}"
        res[kind] = B.attempt(lambda: (spark.sql(sql), [tuple(r) for r in spark.sql(f"SELECT id, v FROM delta.`{path}`").collect()])[1])
    B.cmp(BUG, "delta-spark", f"{stmt} WHERE {cond}", res["bug"], res["ctl"], dml=True)
spark.stop()

# ---------------- Trino Delta Lake ----------------
B.info("trino java", B.use_java(25))
import trino_server
tsql = trino_server.start(f"{ROOT}/trino", plugins=("delta-lake",), catalogs={"delta": {
    "connector.name": "delta_lake", "hive.metastore": "file", "hive.metastore.catalog.dir": f"file://{ROOT}/dmeta",
    "delta.register-table-procedure.enabled": "true", "delta.enable-non-concurrent-writes": "true", "fs.hadoop.enabled": "true"}})
q = lambda s: tsql(s, catalog="delta")[0]
q(f"CREATE SCHEMA delta.qp WITH (location = 'file://{ROOT}/dschema')")
reg = lambda name, path: q(f"CALL delta.system.register_table(schema_name => 'qp', table_name => '{name}', table_location => 'file://{path}')")
for k in ("bug", "ctl"):
    reg(f"rs_{k}", P[k])
for p in PREDS:
    B.cmp(BUG, "trino", p, *[B.attempt(lambda: [r[0] for r in q(f"SELECT id FROM delta.qp.rs_{k} WHERE {p}")]) for k in ("bug", "ctl")])
for n, (stmt, cond) in enumerate(DML):
    res = {}
    for kind in ("bug", "ctl"):
        name = f"tr_{kind}_dml{n}"; reg(name, make(name, kind))
        sql = f"DELETE FROM delta.qp.{name} WHERE {cond}" if stmt == "DELETE" else f"UPDATE delta.qp.{name} SET v = 1 WHERE {cond}"
        res[kind] = B.attempt(lambda: (q(sql), [tuple(r) for r in q(f"SELECT id, v FROM delta.qp.{name}")])[1])
    B.cmp(BUG, "trino", f"{stmt} WHERE {cond}", res["bug"], res["ctl"], dml=True)
B.summary()
