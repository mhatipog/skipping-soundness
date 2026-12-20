"""Nested-null metrics cell: Iceberg Java ORC metrics for struct children under a NULL parent.

Hypothesis (from source, iceberg main orc/OrcMetrics.java buildOrcMetrics):
    nullCount = colStat.hasNull() ? numOfRows - numberOfValues : 0
ORC Java counts a struct child only in rows where its parent is present and sets hasNull from the child's
own nulls. So a file where the parent struct is NULL in some rows, but the child is never NULL under a
present parent, gets null_value_count(child) = 0. InclusiveMetricsEvaluator.isNull then prunes the file
for `child IS NULL` although rows match. Trino's Iceberg OrcMetrics uses rows - numberOfValues (correct).

Writers: Spark 4.0.1 + Iceberg 1.12.0 (ORC, and Parquet as control), Trino 484 Iceberg (ORC).
Readers: Iceberg scan planning (planFiles, no data read), Spark SQL, Trino Iceberg.
Every fixture is decoded in full and compared with the intended rows before any filtered check.
"""
import json, os, shutil, subprocess, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "trino==0.340.0"], check=False)
ICE = os.environ.get("QP_ICEBERG", "1.12.0")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpion"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)


def use_java(v):
    for k, val in os.environ.items():
        if k.startswith(f"JAVA_HOME_{v}_"):
            os.environ["JAVA_HOME"] = val; os.environ["PATH"] = os.path.join(val, "bin") + os.pathsep + os.environ["PATH"]
            return val
    return None


def R(id_, o="absent", st="absent"):
    """o: None | (i, z) with i None | (c, s); st: None | x"""
    return {"id": id_, "o": o, "st": st}


# one list per data file ("unit")
UNITS = {
    "trigger": [  # parents NULL in some rows, children never NULL under a present parent
        R(1, (None, 10), None), R(2, ((7, "a"), None), 5), R(3, ((8, "b"), 11), 6)],
    "allnull": [  # parents NULL in every row
        R(10, (None, 1), None), R(11, (None, 2), None)],
    "explicit": [  # a present parent with a NULL child: hasNull = true, counts right
        R(20, (None, 3), None), R(21, ((None, None), 4), None), R(22, ((9, "c"), 5), 7)],
    "present": [  # no NULL anywhere
        R(30, ((12, "d"), 6), 8), R(31, ((13, "e"), 7), 9)],
    "outer": [  # the top-level struct itself NULL
        R(40, None, None), R(41, ((14, "f"), 8), 10)],
}
ROWS = [r for u in UNITS.values() for r in u]


def logical(r):
    o = r["o"]
    i = None if o is None else o[0]
    return {"id": r["id"], "o_null": o is None, "i_null": i is None,
            "c": None if i is None else i[0], "s": None if i is None else i[1],
            "z": None if o is None else o[1], "x": r["st"]}


LOG = [logical(r) for r in ROWS]
CHECKS = {  # name: (Spark/Trino SQL, Iceberg expression for planFiles or None, python predicate)
    "c_isnull": ("o.i.c IS NULL", ("isNull", "o.i.c"), lambda r: r["c"] is None),
    "s_isnull": ("o.i.s IS NULL", ("isNull", "o.i.s"), lambda r: r["s"] is None),
    "x_isnull": ("st.x IS NULL", ("isNull", "st.x"), lambda r: r["x"] is None),
    "z_isnull": ("o.z IS NULL", ("isNull", "o.z"), lambda r: r["z"] is None),
    "c_notnull": ("o.i.c IS NOT NULL", ("notNull", "o.i.c"), lambda r: r["c"] is not None),
    "x_notnull": ("st.x IS NOT NULL", ("notNull", "st.x"), lambda r: r["x"] is not None),
    "c_isnull_or": ("(o.i.c IS NULL OR id < 0)", None, lambda r: r["c"] is None),
    "not_c_notnull": ("NOT (o.i.c IS NOT NULL)", None, lambda r: r["c"] is None),
    "c_eq7": ("o.i.c = 7", ("equal", "o.i.c"), lambda r: r["c"] == 7),
}
SEL = "id, o IS NULL, o.i IS NULL, o.i.c, o.i.s, o.z, st.x"


def as_tuple(d):
    return (d["id"], d["o_null"], d["i_null"], d["c"], d["s"], d["z"], d["x"])


EXPECT_FULL = sorted(as_tuple(d) for d in LOG)
total = wrong = 0
findings = []


def check(tag, name, got, want):
    global total, wrong
    total += 1
    if got != want:
        wrong += 1
        findings.append((tag, name))
        print("FINDING", tag, name, "got", got, "want", want, flush=True)


# ---------------------------------------------------------------- Spark writers and readers
print("jvm spark java", use_java(21) or use_java(17), flush=True)
from pyspark.sql import SparkSession, types as T
spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
         .config("spark.jars.packages", f"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{ICE}")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.hc.type", "hadoop").config("spark.sql.catalog.hc.warehouse", f"file://{ROOT}/hwh").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print("spark", spark.version, "iceberg", ICE, flush=True)
spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
SCHEMA = T.StructType([
    T.StructField("id", T.IntegerType()),
    T.StructField("o", T.StructType([
        T.StructField("i", T.StructType([T.StructField("c", T.IntegerType()), T.StructField("s", T.StringType())])),
        T.StructField("z", T.IntegerType())])),
    T.StructField("st", T.StructType([T.StructField("x", T.IntegerType())]))])
DDL = "id INT, o STRUCT<i: STRUCT<c: INT, s: STRING>, z: INT>, st STRUCT<x: INT>"


def spark_row(r):
    o = r["o"]
    return (r["id"], None if o is None else (None if o[0] is None else (o[0][0], o[0][1]), o[1]),
            None if r["st"] is None else (r["st"],))


jvm = spark._jvm
Expr = jvm.org.apache.iceberg.expressions.Expressions
metas = {}
for fmt in ("orc", "parquet"):
    t = f"hc.db.sp_{fmt}"
    spark.sql(f"CREATE TABLE {t} ({DDL}) USING iceberg TBLPROPERTIES ('write.format.default'='{fmt}')")
    for uname, unit in UNITS.items():  # one append per unit -> one file per unit
        spark.createDataFrame([spark_row(r) for r in unit], SCHEMA).coalesce(1).writeTo(t).append()
    full = sorted(tuple(x) for x in spark.sql(f"SELECT {SEL} FROM {t}").collect())
    ok = full == EXPECT_FULL
    print("table", t, "files", spark.sql(f"SELECT count(*) FROM {t}.files").collect()[0][0], "decode_ok", ok, flush=True)
    if not ok:
        print("table", t, "DECODE MISMATCH", full, flush=True); continue
    for fr in spark.sql(f"SELECT file_path, record_count, null_value_counts, value_counts FROM {t}.files").collect():
        print("table", t, "file", os.path.basename(fr[0])[:24], "rows", fr[1], "nulls", dict(sorted(fr[2].items())),
              "values", dict(sorted(fr[3].items())), flush=True)
    itbl = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, t)
    itbl.refresh()
    file_of = {fr[1]: fr[0] for fr in spark.sql(f"SELECT _file, id FROM {t}").collect()}
    for name, (sql, ice, pred) in CHECKS.items():
        want = sorted(d["id"] for d in LOG if pred(d))
        for pushdown in ("true", "false"):
            spark.conf.set("spark.sql.orc.filterPushdown", pushdown)
            got = sorted(r[0] for r in spark.sql(f"SELECT id FROM {t} WHERE {sql}").collect())
            check(f"spark_iceberg_{fmt}_orcpush={pushdown}", name, got, want)
        spark.conf.set("spark.sql.orc.filterPushdown", "true")
        if ice:
            kind, col = ice
            e = getattr(Expr, kind)(col) if kind != "equal" else Expr.equal(col, 7)
            it = itbl.newScan().filter(e).planFiles().iterator()
            planned = []
            while it.hasNext():
                planned.append(it.next().file().location())
            # files that hold a matching row but were pruned by scan planning (no data read)
            need = {file_of[i] for i in want}
            missing = sorted(os.path.basename(p)[:24] for p in need if p not in set(planned))
            check(f"iceberg_planfiles_{fmt}", name, missing, [])
    import glob
    meta = max(glob.glob(f"{ROOT}/hwh/db/sp_{fmt}/metadata/v*.metadata.json"),
               key=lambda p: int(os.path.basename(p)[1:].split(".")[0]))
    metas[fmt] = (json.load(open(meta))["location"], meta)
spark.stop()

# ---------------------------------------------------------------- Trino 484 Iceberg: reads Spark tables, writes its own ORC table
print("jvm trino java", use_java(25), flush=True)
import trino, trino_server
FS = {"fs.hadoop.enabled": "true", "iceberg.register-table-procedure.enabled": "true"}
cfg = {"connector.name": "iceberg", "iceberg.catalog.type": "TESTING_FILE_METASTORE",
       "hive.metastore.catalog.dir": f"file://{ROOT}/imeta", **FS}
trino_server.start(f"{ROOT}/trino", plugins=("iceberg", "memory"), catalogs={"iceberg": cfg, "memory": {"connector.name": "memory"}})
conn = trino.dbapi.connect(host="localhost", port=18080, user="qp", catalog="iceberg", schema="qp")


def q(sql):
    cur = conn.cursor(); cur.execute(sql); return cur.fetchall()


q(f"CREATE SCHEMA IF NOT EXISTS iceberg.qp WITH (location = 'file://{ROOT}/ischema')")
TTYPE = "ROW(i ROW(c INTEGER, s VARCHAR), z INTEGER)"


def trino_lit(r):
    o = r["o"]
    if o is None:
        ol = f"CAST(NULL AS {TTYPE})"
    else:
        i = "NULL" if o[0] is None else f"ROW({'NULL' if o[0][0] is None else o[0][0]}, {'NULL' if o[0][1] is None else repr(o[0][1])})"
        ol = f"CAST(ROW({i}, {'NULL' if o[1] is None else o[1]}) AS {TTYPE})"
    sl = "CAST(NULL AS ROW(x INTEGER))" if r["st"] is None else f"CAST(ROW({r['st']}) AS ROW(x INTEGER))"
    return f"({r['id']}, {ol}, {sl})"


tables = {}
for fmt, (loc, meta) in metas.items():
    name = f"sp_{fmt}"
    q(f"CALL iceberg.system.register_table(schema_name => 'qp', table_name => '{name}', table_location => '{loc}', "
      f"metadata_file_name => '{os.path.basename(meta)}')")
    tables[name] = "spark-" + fmt
q("CREATE TABLE iceberg.qp.tr_orc (id INTEGER, o " + TTYPE + ", st ROW(x INTEGER)) WITH (format = 'ORC')")
for unit in UNITS.values():
    q("INSERT INTO iceberg.qp.tr_orc VALUES " + ", ".join(trino_lit(r) for r in unit))
tables["tr_orc"] = "trino-orc"
for name, writer in tables.items():
    full = sorted(tuple(x) for x in q(f"SELECT {SEL} FROM iceberg.qp.{name}"))
    ok = full == EXPECT_FULL
    print("table trino", name, "decode_ok", ok, flush=True)
    if not ok:
        print("table trino", name, "DECODE MISMATCH", full, flush=True); continue
    for fr in q(f'SELECT record_count, null_value_counts, value_counts FROM iceberg.qp."{name}$files"'):
        print("table trino", name, "rows", fr[0], "nulls", dict(sorted((fr[1] or {}).items())), "values", dict(sorted((fr[2] or {}).items())), flush=True)
    q(f"CREATE TABLE memory.default.m_{name} AS SELECT * FROM iceberg.qp.{name}")
    for cname, (sql, _ice, pred) in CHECKS.items():
        want = sorted(d["id"] for d in LOG if pred(d))
        got = sorted(r[0] for r in q(f"SELECT id FROM iceberg.qp.{name} WHERE {sql}"))
        check(f"trino_iceberg_{writer}", cname, got, want)
        full_got = sorted(r[0] for r in q(f"SELECT id FROM memory.default.m_{name} WHERE {sql}"))
        check(f"trino_memory_copy_{writer}", cname, full_got, want)
print("SUMMARY checks", total, "wrong", wrong, flush=True)
for f in sorted(set(findings)):
    print("SUMMARY finding", *f, flush=True)
print("done", flush=True)
