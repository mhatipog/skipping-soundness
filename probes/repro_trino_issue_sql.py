"""Run the exact SQL from the Trino ORC string-maximum report."""
import os, shutil, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import qp_common as K
import trino_server

ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpis"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
print("jvm trino java", K.use_java(25), flush=True)
sql = trino_server.start(f"{ROOT}/trino", plugins=("hive", "iceberg", "memory"), catalogs={
    "hive": {"connector.name": "hive", "hive.metastore": "file", "hive.metastore.catalog.dir": f"file://{ROOT}/hmeta", "fs.hadoop.enabled": "true"},
    "memory": {"connector.name": "memory"}}, version=os.environ.get("QP_TRINO_VERSION", "484"))
STMTS = [
    "CREATE SCHEMA hive.test",
    "CREATE TABLE hive.test.t (id integer, s varchar) WITH (format = 'ORC')",
    "INSERT INTO hive.test.t VALUES (1, ''), (2, rpad('', 20, U&'\\+10FFFF'))",
    "SELECT id, length(s) FROM hive.test.t ORDER BY id",
    "SELECT id FROM hive.test.t WHERE s <> ''",
    "SELECT id FROM hive.test.t WHERE s > 'b'",
    "SELECT id FROM hive.test.t WHERE s = rpad('', 20, U&'\\+10FFFF')",
    "INSERT INTO hive.test.t VALUES (3, 'a'), (4, rpad('', 20, U&'\\+10FFFF'))",
    "INSERT INTO hive.test.t VALUES (5, rpad('', 30, U&'\\D7FF'))",
]
for s in STMTS:
    try:
        rows = sql(s, catalog="hive")[0]
        print("table SQL", s, "=>", rows, flush=True)
    except Exception as e:
        print("table SQL", s, "=> ERROR", K.err(e)[:300], flush=True)
print("done", flush=True)
