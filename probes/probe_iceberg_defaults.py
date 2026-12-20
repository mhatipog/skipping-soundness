"""Iceberg v3 initial-default values on columns added after data was written.

Rule (spec v3): a file that predates a column must read that column as its initial-default, not NULL.
Readers that treat an absent column as "all NULL" when pruning or filtering will drop rows.
Known: apache/iceberg#16690 (Parquet row-group filter, fixed by #16692 in July 2026), #14611 (struct defaults).
This cell covers every reader in reach: Spark + Iceberg 1.12 (Parquet/ORC/Avro, vectorized on/off),
Iceberg scan planning, Trino 484 Iceberg, pyiceberg 0.12, DuckDB 2.0 iceberg, Polars.

File A: ids 1, 2 written before the columns exist (must read as defaults).
File B: id 3 = every default spelled out, id 4 = other values, id 5 = NULLs.
"""
import glob, json, os, shutil, subprocess, sys, traceback
from datetime import date
from decimal import Decimal
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "trino==0.340.0"], check=False)
ICE = os.environ.get("QP_ICEBERG", "1.12.0")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpdef"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
FORMATS = os.environ.get("QP_FORMATS", "parquet,orc,avro").split(",")


def use_java(v):
    for k, val in os.environ.items():
        if k.startswith(f"JAVA_HOME_{v}_"):
            os.environ["JAVA_HOME"] = val; os.environ["PATH"] = os.path.join(val, "bin") + os.pathsep + os.environ["PATH"]
            return val
    return None


# name: (spark type, trino type, default, other, spark literal fn, trino literal fn, pyiceberg literal fn)
def q_s(v): return "'" + v + "'"
COLS = {
    "ci": ("INT", "INTEGER", 5, 7, str, str, str),
    "cl": ("BIGINT", "BIGINT", 5000000000, 7000000000, lambda v: f"{v}L", str, str),
    "cs": ("STRING", "VARCHAR", "US", "ZZ", q_s, q_s, q_s),
    "cd": ("DOUBLE", "DOUBLE", 1.5, 2.5, lambda v: f"CAST({v} AS DOUBLE)", lambda v: f"DOUBLE '{v}'", str),
    "cz": ("DOUBLE", "DOUBLE", -0.0, 1.0, lambda v: f"CAST('{v}' AS DOUBLE)", lambda v: f"DOUBLE '{v}'", str),
    "cdt": ("DATE", "DATE", date(2020, 1, 1), date(2021, 6, 1), lambda v: f"DATE'{v}'", lambda v: f"DATE '{v}'", lambda v: f"'{v}'"),
    "cdec": ("DECIMAL(9,2)", "DECIMAL(9,2)", Decimal("3.14"), Decimal("9.99"), lambda v: f"CAST('{v}' AS DECIMAL(9,2))",
             lambda v: f"DECIMAL '{v}'", str),
    "cb": ("BOOLEAN", "BOOLEAN", True, False, lambda v: str(v).upper(), lambda v: str(v).upper(), lambda v: str(v).lower()),
}
ROWS = [  # logical rows: id -> {col: value}
    {"id": 1, **{c: v[2] for c, v in COLS.items()}},
    {"id": 2, **{c: v[2] for c, v in COLS.items()}},
    {"id": 3, **{c: v[2] for c, v in COLS.items()}},
    {"id": 4, **{c: v[3] for c, v in COLS.items()}},
    {"id": 5, **{c: None for c in COLS}},
]


def preds(c):
    """(name, sql template with {d}/{o} literals, python predicate, pyiceberg filter template or None)"""
    d, o = COLS[c][2], COLS[c][3]
    lt = (lambda a, b: a < b)
    return [
        ("eq_d", "{c} = {d}", lambda v: v is not None and v == d, "{c} == {d}"),
        ("ne_d", "{c} <> {d}", lambda v: v is not None and v != d, "{c} != {d}"),
        ("eq_o", "{c} = {o}", lambda v: v is not None and v == o, "{c} == {o}"),
        ("ne_o", "{c} <> {o}", lambda v: v is not None and v != o, "{c} != {o}"),
        ("isnull", "{c} IS NULL", lambda v: v is None, "{c} IS NULL"),
        ("notnull", "{c} IS NOT NULL", lambda v: v is not None, "{c} IS NOT NULL"),
        ("ge_d", "{c} >= {d}", lambda v: v is not None and not lt(v, d), "{c} >= {d}"),
        ("lt_d", "{c} < {d}", lambda v: v is not None and lt(v, d), "{c} < {d}"),
        ("in_do", "{c} IN ({d}, {o})", lambda v: v is not None and v in (d, o), "{c} IN ({d}, {o})"),
        ("not_eq_o", "NOT ({c} = {o})", lambda v: v is not None and v != o, "NOT ({c} == {o})"),
    ]


total = wrong = 0
findings = []


def emsg(e):
    lines = [l.strip() for l in str(e).splitlines() if l.strip()]
    cause = [l for l in lines if l.startswith("Caused by") or ("Exception:" in l and not l.startswith("at "))]
    return (lines[0][:120] + " | " + " | ".join(cause[-2:])[:500]) if lines else repr(e)[:300]


def check(tag, name, got, want):
    global total, wrong
    total += 1
    if got != want:
        wrong += 1
        findings.append((tag, name))
        print("FINDING", tag, name, "got", got, "want", want, flush=True)


def expect(c, pred):
    return sorted(r["id"] for r in ROWS if pred(r[c]))


def norm(v):
    if isinstance(v, float) and v == 0.0:
        return 0.0
    return v


EXPECT_FULL = sorted(tuple([r["id"]] + [norm(r[c]) for c in COLS]) for r in ROWS)
SEL = ", ".join(["id"] + list(COLS))
metas = {}

# ---------------------------------------------------------------- Spark + Iceberg Java
print("jvm spark java", use_java(21) or use_java(17), flush=True)
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
         .config("spark.jars.packages", f"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{ICE}")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.hc.cache-enabled", "false")
         .config("spark.sql.catalog.hc.type", "hadoop").config("spark.sql.catalog.hc.warehouse", f"file://{ROOT}/hwh").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print("spark", spark.version, "iceberg", ICE, flush=True)
spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
jvm = spark._jvm
I = jvm.org.apache.iceberg
Lit = I.expressions.Literal
Expr = I.expressions.Expressions
ITYPES = {"ci": I.types.Types.IntegerType.get(), "cl": I.types.Types.LongType.get(), "cs": I.types.Types.StringType.get(),
          "cd": I.types.Types.DoubleType.get(), "cz": I.types.Types.DoubleType.get(), "cdt": I.types.Types.DateType.get(),
          "cdec": I.types.Types.DecimalType.of(9, 2), "cb": I.types.Types.BooleanType.get()}


def jlit(c, v):
    if c in ("cd", "cz"):
        return Lit.of(float(v))
    if c == "cb":
        return Lit.of(bool(v))
    if c == "ci":
        return Lit.of(jvm.java.lang.Integer.valueOf(str(v)))
    if c == "cl":
        return Lit.of(jvm.java.lang.Long.valueOf(str(v)))
    return Lit.of(str(v)).to(ITYPES[c])


def jexpr_val(c, v):
    if c in ("cd", "cz"):
        return float(v)
    if c == "cb":
        return bool(v)
    if c == "ci":
        return int(v)
    if c == "cl":
        return jvm.java.lang.Long.valueOf(str(v))
    return str(v)  # string, date, decimal bind from strings


def spark_row_sql(r):
    vals = [str(r["id"]), "'b'"]
    for c, spec in COLS.items():
        vals.append(f"CAST(NULL AS {spec[0]})" if r[c] is None else spec[4](r[c]))
    return "(" + ", ".join(vals) + ")"


for fmt in FORMATS:
    t = f"hc.db.d_{fmt}"
    try:
        spark.sql(f"CREATE TABLE {t} (id INT, b STRING) USING iceberg TBLPROPERTIES "
                  f"('format-version'='3', 'write.format.default'='{fmt}')")
        spark.sql(f"INSERT INTO {t} VALUES (1, 'a'), (2, 'a')")
        itbl = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, t)
        upd = itbl.updateSchema()
        for c in COLS:
            upd = upd.addColumn(c, ITYPES[c], jlit(c, COLS[c][2]))
        upd.commit()
        itbl.refresh()
        print("table", t, "schema", str(itbl.schema().toString()).replace("\n", " ")[:600], flush=True)
        spark.sql(f"INSERT INTO {t} VALUES " + ", ".join(spark_row_sql(r) for r in ROWS[2:]))
    except Exception as e:
        print("FINDING setup", t, "error", emsg(e), flush=True); continue
    for fr in spark.sql(f"SELECT file_path, record_count, null_value_counts, lower_bounds FROM {t}.files").collect():
        print("table", t, "file", os.path.basename(fr[0])[:20], "rows", fr[1], "nulls", dict(sorted((fr[2] or {}).items())), flush=True)
    for vec in ("true", "false"):
        spark.conf.set("spark.sql.iceberg.vectorization.enabled", vec)
        tag = f"spark_{fmt}_vec={vec}"
        try:
            full = sorted(tuple([x[0]] + [norm(v) for v in x[1:]]) for x in spark.sql(f"SELECT {SEL} FROM {t}").collect())
        except Exception as e:
            print("FINDING", tag, "full_scan error", emsg(e), flush=True); continue
        check(tag, "full_scan", full, EXPECT_FULL)
        for c in COLS:
            d, o, sl = COLS[c][2], COLS[c][3], COLS[c][4]
            for pname, tmpl, pred, _ in preds(c):
                sql = tmpl.format(c=c, d=sl(d), o=sl(o))
                try:
                    got = sorted(r[0] for r in spark.sql(f"SELECT id FROM {t} WHERE {sql}").collect())
                except Exception as e:
                    print("FINDING", tag, f"{c}.{pname}", "error", emsg(e), flush=True); continue
                check(tag, f"{c}.{pname}", got, expect(c, pred))
    # Iceberg scan planning only: which files survive the filter (file A must survive eq_d / notnull / ge_d / in)
    itbl.refresh()
    file_of = {fr[1]: fr[0] for fr in spark.sql(f"SELECT _file, id FROM {t}").collect()}
    for c in COLS:
        d, o = COLS[c][2], COLS[c][3]
        exprs = {"eq_d": (Expr.equal(c, jexpr_val(c, d)), lambda v: v == d),
                 "notnull": (Expr.notNull(c), lambda v: v is not None),
                 "ge_d": (Expr.greaterThanOrEqual(c, jexpr_val(c, d)), lambda v: v is not None and not v < d),
                 "ne_o": (Expr.notEqual(c, jexpr_val(c, o)), lambda v: v is not None and v != o)}
        for pname, (e, pred) in exprs.items():
            try:
                it = itbl.newScan().filter(e).planFiles().iterator()
                planned = set()
                while it.hasNext():
                    planned.add(it.next().file().location())
            except Exception as ex:
                print("FINDING", f"planfiles_{fmt}", f"{c}.{pname}", "error", emsg(ex), flush=True); continue
            need = {file_of[r["id"]] for r in ROWS if pred(r[c])}
            check(f"iceberg_planfiles_{fmt}", f"{c}.{pname}", sorted(os.path.basename(p)[:20] for p in need - planned), [])
    meta = max(glob.glob(f"{ROOT}/hwh/db/d_{fmt}/metadata/v*.metadata.json"), key=lambda p: int(os.path.basename(p)[1:].split(".")[0]))
    md = json.load(open(meta))
    fields = md["schemas"][-1]["fields"]
    print("table", t, "meta_defaults", {f["name"]: f.get("initial-default") for f in fields if f["name"] in COLS}, flush=True)
    metas[fmt] = (md["location"], meta)
spark.stop()


# ---------------------------------------------------------------- Python readers on the Spark-written tables
def py_full(rows):
    return sorted(tuple([r["id"]] + [norm(r[c]) for c in COLS]) for r in rows)


try:
    from pyiceberg.table import StaticTable
    import pyiceberg
    print("polars pyiceberg", pyiceberg.__version__, flush=True)
    for fmt, (loc, meta) in metas.items():
        if fmt == "orc":
            continue  # pyiceberg has no ORC reader
        tag = f"pyiceberg_{fmt}"
        try:
            st = StaticTable.from_metadata(meta)
            full = py_full(st.scan().to_arrow().to_pylist())
        except Exception as e:
            print("FINDING", tag, "full_scan error", repr(e)[:300], flush=True); continue
        check(tag, "full_scan", full, EXPECT_FULL)
        print("table", tag, "arrow_schema", str(st.scan().to_arrow().schema).replace("\n", " ")[:400], flush=True)
        print("table", tag, "cdt_values", [(r["id"], repr(r["cdt"])) for r in st.scan().to_arrow().to_pylist()], flush=True)
        for c in COLS:
            d, o, pl_ = COLS[c][2], COLS[c][3], COLS[c][6]
            for pname, _tmpl, pred, ptmpl in preds(c):
                if ptmpl is None:
                    continue
                f = ptmpl.format(c=c, d=pl_(d), o=pl_(o))
                try:
                    got = sorted(r["id"] for r in st.scan(row_filter=f, selected_fields=("id",)).to_arrow().to_pylist())
                except Exception as e:
                    print("FINDING", tag, f"{c}.{pname}", "error", repr(e)[:200], flush=True); continue
                check(tag, f"{c}.{pname}", got, expect(c, pred))
except Exception:
    print("polars pyiceberg block crashed", traceback.format_exc().splitlines()[-1][:300], flush=True)

try:
    import duckdb
    con = duckdb.connect()
    con.execute("INSTALL iceberg; LOAD iceberg;")
    print("polars duckdb", duckdb.__version__, flush=True)
    for fmt, (loc, meta) in metas.items():
        tag = f"duckdb_{fmt}"
        src = f"iceberg_scan('{meta}')"
        try:
            full = sorted(tuple([x[0]] + [norm(v) for v in x[1:]]) for x in con.execute(f"SELECT {SEL} FROM {src}").fetchall())
        except Exception as e:
            print("FINDING", tag, "full_scan error", emsg(e), flush=True); continue
        check(tag, "full_scan", full, EXPECT_FULL)
        for c in COLS:
            d, o, tl = COLS[c][2], COLS[c][3], COLS[c][5]
            for pname, tmpl, pred, _ in preds(c):
                sql = tmpl.format(c=c, d=tl(d), o=tl(o))
                try:
                    got = sorted(r[0] for r in con.execute(f"SELECT id FROM {src} WHERE {sql}").fetchall())
                except Exception as e:
                    print("FINDING", tag, f"{c}.{pname}", "error", emsg(e), flush=True); continue
                check(tag, f"{c}.{pname}", got, expect(c, pred))
except Exception:
    print("polars duckdb block crashed", traceback.format_exc().splitlines()[-1][:300], flush=True)

try:
    import polars as pl
    print("polars version", pl.__version__, flush=True)
    for fmt, (loc, meta) in metas.items():
        if fmt != "parquet":
            continue
        tag = f"polars_{fmt}"
        try:
            lf = pl.scan_iceberg(meta)
            full = py_full(lf.collect().to_dicts())
        except Exception as e:
            print("FINDING", tag, "full_scan error", repr(e)[:300], flush=True); continue
        check(tag, "full_scan", full, EXPECT_FULL)
        for c in COLS:
            d, o = COLS[c][2], COLS[c][3]
            col = pl.col(c)
            pe = {"eq_d": (col == d, lambda v: v is not None and v == d), "isnull": (col.is_null(), lambda v: v is None),
                  "notnull": (col.is_not_null(), lambda v: v is not None), "ne_o": (col != o, lambda v: v is not None and v != o),
                  "ge_d": (col >= d, lambda v: v is not None and not v < d)}
            for pname, (e, pred) in pe.items():
                try:
                    got = sorted(pl.scan_iceberg(meta).filter(e).select("id").collect()["id"].to_list())
                except Exception as ex:
                    print("FINDING", tag, f"{c}.{pname}", "error", repr(ex)[:200], flush=True); continue
                check(tag, f"{c}.{pname}", got, expect(c, pred))
except Exception:
    print("polars polars block crashed", traceback.format_exc().splitlines()[-1][:300], flush=True)

# ---------------------------------------------------------------- Trino 484 Iceberg: reads Spark tables, writes its own v3 table
try:
    print("jvm trino java", use_java(25), flush=True)
    import trino, trino_server
    cfg = {"connector.name": "iceberg", "iceberg.catalog.type": "TESTING_FILE_METASTORE",
           "hive.metastore.catalog.dir": f"file://{ROOT}/imeta", "fs.hadoop.enabled": "true",
           "iceberg.register-table-procedure.enabled": "true"}
    trino_server.start(f"{ROOT}/trino", plugins=("iceberg", "memory"), catalogs={"iceberg": cfg, "memory": {"connector.name": "memory"}})
    conn = trino.dbapi.connect(host="localhost", port=18080, user="qp", catalog="iceberg", schema="qp")

    def q(sql):
        cur = conn.cursor(); cur.execute(sql); return cur.fetchall()

    q(f"CREATE SCHEMA IF NOT EXISTS iceberg.qp WITH (location = 'file://{ROOT}/ischema')")
    tables = {}
    for fmt, (loc, meta) in metas.items():
        try:
            q(f"CALL iceberg.system.register_table(schema_name => 'qp', table_name => 'sp_{fmt}', table_location => '{loc}', "
              f"metadata_file_name => '{os.path.basename(meta)}')")
            tables[f"sp_{fmt}"] = f"spark-{fmt}"
        except Exception as e:
            print("FINDING trino register", fmt, "error", emsg(e), flush=True)
    for fmt in ("parquet", "orc", "avro"):
        name = f"tr_{fmt}"
        try:
            q(f"CREATE TABLE iceberg.qp.{name} (id INTEGER, b VARCHAR) WITH (format = '{fmt.upper()}', format_version = 3)")
            q(f"INSERT INTO iceberg.qp.{name} VALUES (1, 'a'), (2, 'a')")
            for c, spec in COLS.items():
                q(f"ALTER TABLE iceberg.qp.{name} ADD COLUMN {c} {spec[1]} DEFAULT {spec[5](spec[2])}")
            vals = []
            for r in ROWS[2:]:
                v = [str(r["id"]), "'b'"] + [f"CAST(NULL AS {COLS[c][1]})" if r[c] is None else COLS[c][5](r[c]) for c in COLS]
                vals.append("(" + ", ".join(v) + ")")
            q(f"INSERT INTO iceberg.qp.{name} (id, b, {', '.join(COLS)}) VALUES " + ", ".join(vals))
            tables[name] = f"trino-{fmt}"
        except Exception as e:
            print("FINDING trino write", fmt, "error", emsg(e), flush=True)
    for name, writer in tables.items():
        tag = f"trino_{writer}"
        try:
            full = sorted(tuple([x[0]] + [norm(v) for v in x[1:]]) for x in q(f"SELECT {SEL} FROM iceberg.qp.{name}"))
        except Exception as e:
            print("FINDING", tag, "full_scan error", emsg(e), flush=True); continue
        check(tag, "full_scan", full, EXPECT_FULL)
        for c in COLS:
            d, o, tl = COLS[c][2], COLS[c][3], COLS[c][5]
            for pname, tmpl, pred, _ in preds(c):
                sql = tmpl.format(c=c, d=tl(d), o=tl(o))
                try:
                    got = sorted(r[0] for r in q(f"SELECT id FROM iceberg.qp.{name} WHERE {sql}"))
                except Exception as e:
                    print("FINDING", tag, f"{c}.{pname}", "error", emsg(e), flush=True); continue
                check(tag, f"{c}.{pname}", got, expect(c, pred))
except Exception:
    print("jvm trino block crashed", traceback.format_exc().splitlines()[-1][:300], flush=True)

print("SUMMARY checks", total, "wrong", wrong, flush=True)
for f in sorted(set(findings)):
    print("SUMMARY finding", *f, flush=True)
print("done", flush=True)
