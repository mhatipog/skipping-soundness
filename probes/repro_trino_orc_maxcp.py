"""Trino ORC writer: a string longer than the ORC string-statistics limit (64 bytes) whose retained prefix is all
U+10FFFF gets maximum = '' (StringStatisticsBuilder.StringCompactor.truncateMax returns EMPTY_SLICE), and the
empty maximum is written to the file. Readers that trust it prune the file / stripe for predicates on that value.
Found by O9 (probe_metrics_soundness.py): Trino Iceberg ORC upper_bound = ''.

Each table holds two rows (1, 'a') and (2, V) in one file. Variants of V:
  maxcp20   U+10FFFF x 20 (80 bytes)
  maxcp16x  U+10FFFF x 16 + 'abc' (67 bytes): the first 64 bytes are all U+10FFFF
  b_maxcp   'b' + U+10FFFF x 20 (control: truncates to 'c', correct)
  short     U+10FFFF x 15 (60 bytes, under the limit: control)
  surr      U+D7FF x 30 (90 bytes): truncation increments U+D7FF to U+D800, a surrogate
Readers: Trino Hive ORC, Trino Iceberg ORC, Spark 4.0.1 native ORC on the Trino-written files (pushdown on/off),
Spark + Iceberg 1.12 on the Trino Iceberg table, Iceberg scan planning.
"""
import glob, os, shutil, subprocess, sys, traceback
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "trino==0.340.0"], check=False)
import qp_common as K
import trino_server

ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpmc"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
M = "\U0010FFFF"
SUR = "\uD7FF"
V20, V16X = M * 20, M * 16 + "abc"
VARIANTS = {  # name: rows (id, s); one INSERT, one file
    "empty_maxcp20": [(1, ""), (2, V20)],        # silent: min '' lets max '' pass Trino's min<=max check
    "empty_maxcp16x": [(1, ""), (2, V16X)],
    "a_maxcp20": [(1, "a"), (2, V20)],           # write fails: min 'a' > max ''
    "only_maxcp20": [(1, V20), (2, V20)],
    "empty_b_maxcp": [(1, ""), (2, "b" + M * 20)],  # control: truncates to 'c'
    "empty_short": [(1, ""), (2, M * 15)],       # control: 60 bytes, under the limit
    "a_surr": [(1, "a"), (2, SUR * 30)],         # U+D7FF + 1 = U+D800 (surrogate)
}


def preds(rows):
    v = max(s for _, s in rows)
    cands = [("eq_max", f"s = {lit(v)}", lambda s: s == v), ("gt_b", "s > 'b'", lambda s: s > "b"),
             ("ge_max", f"s >= {lit(v)}", lambda s: s >= v), ("ne_empty", "s <> ''", lambda s: s != ""),
             ("not_lt_max", f"NOT (s < {lit(v)})", lambda s: not s < v), ("eq_empty", "s = ''", lambda s: s == "")]
    return [(n, p, sorted(i for i, s in rows if f(s))) for n, p, f in cands]


def lit(v):
    return "'" + v.replace("'", "''") + "'"


print("jvm trino java", K.use_java(25), flush=True)
FS = {"fs.hadoop.enabled": "true"}
sql = trino_server.start(f"{ROOT}/trino", plugins=("hive", "iceberg", "memory"), catalogs={
    "hive": {"connector.name": "hive", "hive.metastore": "file", "hive.metastore.catalog.dir": f"file://{ROOT}/hmeta", **FS},
    "iceberg": {"connector.name": "iceberg", "iceberg.catalog.type": "TESTING_FILE_METASTORE",
                "hive.metastore.catalog.dir": f"file://{ROOT}/imeta", **FS},
    "memory": {"connector.name": "memory"}}, version=os.environ.get("QP_TRINO_VERSION", "484"))
print("jvm trino version", os.environ.get("QP_TRINO_VERSION", "484"), flush=True)
q = lambda s, c="hive": sql(s, catalog=c)[0]
q("CREATE SCHEMA hive.qp")
q(f"CREATE SCHEMA iceberg.qp WITH (location = 'file://{ROOT}/idata')", "iceberg")
made = {}
for name, rows in VARIANTS.items():
    vals = ", ".join(f"({i}, {lit(x)})" for i, x in rows)
    try:
        q(f"CREATE TABLE hive.qp.h_{name} (id INTEGER, s VARCHAR) WITH (format = 'ORC')")
        q(f"INSERT INTO hive.qp.h_{name} VALUES {vals}")
        q(f"CREATE TABLE iceberg.qp.i_{name} (id INTEGER, s VARCHAR) WITH (format = 'ORC')", "iceberg")
        q(f"INSERT INTO iceberg.qp.i_{name} VALUES {vals}", "iceberg")
    except Exception as e:
        K.error("trino-write", name, "insert", e); continue
    hfiles = [f for f in glob.glob(f"{ROOT}/hmeta/qp/h_{name}/*") if os.path.isfile(f)]
    full = sorted(tuple(r) for r in q(f"SELECT id, s FROM hive.qp.h_{name}"))
    if not K.require(full == sorted(rows) and len(hfiles) == 1, f"{name}: hive round-trip, 1 file ({len(hfiles)})"):
        continue
    up = q(f"SELECT upper_bounds FROM iceberg.qp.\"i_{name}$files\"", "iceberg")
    print("table", name, "iceberg_upper_bounds", repr(up)[:200], flush=True)
    meta = q(f'SELECT file FROM iceberg.qp."i_{name}$metadata_log_entries" ORDER BY timestamp DESC LIMIT 1', "iceberg")[0][0]
    made[name] = dict(rows=rows, hfile=hfiles[0], meta=meta.replace("file://", "").replace("file:", ""))
    for pn, p, want in preds(rows):
        for cat, tbl in (("hive", f"hive.qp.h_{name}"), ("iceberg", f"iceberg.qp.i_{name}")):
            try:
                got = sorted(r[0] for r in q(f"SELECT id FROM {tbl} WHERE {p}", cat))
            except Exception as e:
                K.error(f"trino-{cat}", name, pn, e); continue
            K.check(f"trino-{cat}", name, pn, got, want)

# ------------------------------------------------------------------ Spark on the same files
print("jvm spark java", K.use_java(21), flush=True)
try:
    spark = K.spark_iceberg(ROOT)
    print("spark", spark.version, flush=True)
    jvm = spark._jvm
    for name, d in made.items():
        for push in ("true", "false"):
            spark.conf.set("spark.sql.orc.filterPushdown", push)
            df = spark.read.orc(d["hfile"]).toDF("id", "s")
            df.createOrReplaceTempView("tv")
            for pn, p, want in preds(d["rows"]):
                try:
                    got = sorted(r[0] for r in spark.sql(f"SELECT id FROM tv WHERE {p}").collect())
                except Exception as e:
                    K.error(f"spark-orc-file-push={push}", name, pn, e); continue
                K.check(f"spark-orc-file-push={push}", name, pn, got, want)
        spark.conf.set("spark.sql.orc.filterPushdown", "true")
        try:
            idf = spark.read.format("iceberg").load(d["meta"])
            idf.createOrReplaceTempView("iv")
            for pn, p, want in preds(d["rows"]):
                got = sorted(r[0] for r in spark.sql(f"SELECT id FROM iv WHERE {p}").collect())
                K.check("spark-iceberg", name, pn, got, want)
        except Exception as e:
            K.error("spark-iceberg", name, "load", e)
except Exception:
    K.require(False, "spark block: " + " || ".join(traceback.format_exc().splitlines()[-4:])[:600])
K.summary()
