"""Blast radius of A1 (apache/arrow#55618): the pyarrow ORC writer shifts child values of a struct<struct> whose
inner struct has nulls while the outer struct has none.

Bug files: written by pyarrow.orc. Control: the same rows written by Spark's ORC writer. Two files, one mixed and
one where the inner struct is always NULL. Readers: pyarrow, Spark ORC (vectorized and row reader), Trino Hive,
ClickHouse (chDB). Checks: full scan values and filtered queries.
"""
import os, shutil, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import br_lib as B
B.quiet_stderr()
B.pip("chdb", "trino==0.340.0")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "bra1"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
os.chdir(ROOT)
BUG = "A1"
import pyarrow as pa, pyarrow.orc as orc
FILES = [[(1, {"i": {"c": 1}}), (2, {"i": None}), (3, {"i": {"c": 3}}), (4, {"i": {"c": None}})],
         [(5, {"i": None}), (6, {"i": None}), (7, {"i": {"c": 7}})]]
TYPE = pa.struct([("i", pa.struct([("c", pa.int32())]))])
D = {"bug": f"{ROOT}/bug", "ctl": f"{ROOT}/ctl"}
os.makedirs(D["bug"])
for n, rows in enumerate(FILES):
    orc.write_table(pa.table({"id": pa.array([r[0] for r in rows], pa.int32()), "o": pa.array([r[1] for r in rows], TYPE)}),
                    f"{D['bug']}/part-{n}.orc")
PREDS = ["o.i IS NULL", "o.i IS NOT NULL", "o.i.c IS NULL", "o.i.c IS NOT NULL", "o.i.c = 3", "o.i.c > 1", "o.i.c = 7"]

B.info("spark java", B.use_java(21))
from pyspark.sql import SparkSession
spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
print("spark", spark.version, "pyarrow", pa.__version__, flush=True)
for n, rows in enumerate(FILES):
    spark.createDataFrame(rows, "id INT, o STRUCT<i: STRUCT<c: INT>>").coalesce(1).write.mode("append").orc(D["ctl"])
FULL = "SELECT id, o.i IS NULL AS inull, o.i.c AS c FROM t"


def pyarrow_full(d):
    out = []
    for f in sorted(os.listdir(d)):
        if f.endswith(".orc") or f.startswith("part-"):
            if f.endswith(".crc") or f.startswith("_") or f.startswith("."):
                continue
            for r in orc.read_table(f"{d}/{f}").to_pylist():
                i = r["o"]["i"] if r["o"] else None
                out.append((r["id"], i is None, None if i is None else i["c"]))
    return out


B.cmp(BUG, "pyarrow", "full scan", B.attempt(lambda: pyarrow_full(D["bug"])), B.attempt(lambda: pyarrow_full(D["ctl"])))
for vec in ("true", "false"):
    spark.conf.set("spark.sql.orc.enableVectorizedReader", vec)
    eng = "spark-orc" + ("" if vec == "true" else "-rowreader")
    for k in ("bug", "ctl"):
        spark.read.orc(D[k]).createOrReplaceTempView(f"t_{k}")
    B.cmp(BUG, eng, "full scan", *[B.attempt(lambda: [tuple(r) for r in spark.sql(FULL.replace(" t", f" t_{k}")).collect()]) for k in ("bug", "ctl")])
    for p in PREDS:
        B.cmp(BUG, eng, p, *[B.attempt(lambda: [r[0] for r in spark.sql(f"SELECT id FROM t_{k} WHERE {p}").collect()]) for k in ("bug", "ctl")])
spark.stop()

try:
    import chdb
    ch = lambda k, sql: str(chdb.query(sql.replace("TBL", f"file('{os.path.relpath(D[k], ROOT)}/*.orc', ORC)"), "TSV")).splitlines()
    B.cmp(BUG, "clickhouse", "full scan", *[B.attempt(lambda: ch(k, "SELECT id, o FROM TBL ORDER BY id")) for k in ("bug", "ctl")])
except ImportError as e:
    B.info("chdb unavailable", e)

B.info("trino java", B.use_java(25))
import trino_server
tsql = trino_server.start(f"{ROOT}/trino", plugins=("hive",), catalogs={"hive": {
    "connector.name": "hive", "hive.metastore": "file", "hive.metastore.catalog.dir": f"file://{ROOT}/hmeta", "fs.hadoop.enabled": "true"}})
q = lambda s: tsql(s, catalog="hive")[0]
q(f"CREATE SCHEMA hive.qp WITH (location = 'file://{ROOT}/hschema')")
for k in ("bug", "ctl"):
    for junk in os.listdir(D[k]):
        if not junk.endswith(".orc") and not junk.startswith("part-"):
            os.remove(f"{D[k]}/{junk}")
        elif junk.endswith(".crc"):
            os.remove(f"{D[k]}/{junk}")
    q(f"CREATE TABLE hive.qp.t_{k} (id integer, o row(i row(c integer))) WITH (external_location = 'file://{D[k]}', format = 'ORC')")
B.cmp(BUG, "trino-hive", "full scan", *[B.attempt(lambda: [tuple(r) for r in q(f"SELECT id, o.i IS NULL, o.i.c FROM hive.qp.t_{k}")])
                                       for k in ("bug", "ctl")])
for p in PREDS:
    B.cmp(BUG, "trino-hive", p, *[B.attempt(lambda: [r[0] for r in q(f"SELECT id FROM hive.qp.t_{k} WHERE {p}")]) for k in ("bug", "ctl")])
B.summary()
