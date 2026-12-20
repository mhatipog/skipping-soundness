"""Skip-model cell for Iceberg Java (manifest, partition and row-group pruning) under Spark semantics.

Spark semantics: NaN = NaN, NaN sorts above +Infinity (so `v > 998` holds for NaN), -0.0 = +0.0.
Iceberg expressions compare with IEEE-ish rules for NaN and Double.compare-style ordering for bounds, and
Iceberg metrics come from different places (Java writer with NaN counts; add_files from Parquet footers,
which have no NaN counts and may carry a non-canonical -0.0 max from DuckDB; pyiceberg). A mismatch
between Spark's predicate and Iceberg's pruning rule skips files, partitions or row groups that hold
matching rows.

Tables (one file per "unit"):
  sp        Spark (Iceberg Java writer), one append per unit
  sp_part   same, partitioned by identity(d)
  sp_duck   Spark CALL add_files over DuckDB-written files (max = -0.0 kept, no min/max when NaN present)
  sp_pa     Spark CALL add_files over pyarrow files (dictionary + bloom filters)
  py        pyiceberg append per unit (read by Spark through the metadata file)
  py_part   pyiceberg, partitioned by identity(d)
  py_duck   pyiceberg add_files over DuckDB files
Truth: Spark's answer computed in Python from the same values.
"""
import glob, math, os, shutil, sys, time
ICE = os.environ.get("QP_ICEBERG", "1.12.0")
SPV = os.environ.get("QP_PYSPARK", "4.0.1")
ONLY = os.environ.get("QP_ONLY", "")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpice"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
import pyarrow as pa, pyarrow.parquet as pq, duckdb
from pyspark.sql import SparkSession
sv = ".".join(SPV.split(".")[:2])
spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false").config("spark.sql.session.timeZone", "UTC")
         .config("spark.jars.packages", f"org.apache.iceberg:iceberg-spark-runtime-{sv}_2.13:{ICE}")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.hc.type", "hadoop").config("spark.sql.catalog.hc.warehouse", f"{ROOT}/hwh")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print("spark", spark.version, "iceberg", ICE, flush=True)
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, LongType, DoubleType, FloatType
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import IdentityTransform
cat = SqlCatalog("py", uri=f"sqlite:///{ROOT}/py.db", warehouse=f"file://{ROOT}/pwh")
cat.create_namespace("db")
spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
SCHEMA = Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "d", DoubleType(), required=False),
                NestedField(3, "f", FloatType(), required=False))
PSPEC = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="d_p"))

nan = float("nan")
SETS = {
    "L_nan": [[998.0] * 40 + [nan] * 10, [float(i) for i in range(50)], [nan] * 50],
    "tail": [[float(i) for i in range(40)] + [nan] * 10, [float(i) for i in range(100, 150)]],
    "negzero": [[-0.0] * 50, [5.0] * 50],
    "poszero": [[0.0] * 50, [-5.0] * 50],
    "mixzero": [[-0.0] * 25 + [0.0] * 25, [5.0] * 50],
}
def unit_tables(units):
    out, start = [], 0
    for vals in units:
        out.append(pa.table({"id": pa.array(range(start, start + len(vals)), pa.int64()),
                             "d": pa.array(vals, pa.float64()), "f": pa.array(vals, pa.float32())})); start += len(vals)
    return out
def files_of(writer, tabs, d):
    os.makedirs(d); paths = []
    for i, t in enumerate(tabs):
        p = f"{d}/u{i}.parquet"
        if writer == "duck":
            duckdb.sql(f"COPY (SELECT * FROM t) TO '{p}' (FORMAT parquet)")
        else:
            pq.write_table(t, p, write_page_index=True, bloom_filter_options={"d": {"ndv": 64, "fpp": 0.05}, "f": {"ndv": 64, "fpp": 0.05}})
        paths.append(p)
    return paths

def make(kind, sname, units):
    tabs = unit_tables(units)
    name = f"{kind}_{sname}"
    if kind.startswith("sp"):
        part = " PARTITIONED BY (d)" if kind == "sp_part" else ""
        spark.sql(f"CREATE TABLE hc.db.{name} (id BIGINT, d DOUBLE, f FLOAT) USING iceberg{part}")
        if kind in ("sp", "sp_part"):
            for t in tabs:
                spark.createDataFrame([(r["id"], r["d"], r["f"]) for r in t.to_pylist()], "id BIGINT, d DOUBLE, f FLOAT").writeTo(f"hc.db.{name}").append()
        else:
            src = f"{ROOT}/src/{name}"; files_of("duck" if kind == "sp_duck" else "pa", tabs, src)
            spark.sql(f"CALL hc.system.add_files(table => 'db.{name}', source_table => '`parquet`.`{src}`')")
        return f"hc.db.{name}", lambda: spark.table(f"hc.db.{name}")
    tbl = cat.create_table(f"db.{name}", schema=SCHEMA, partition_spec=PSPEC if kind == "py_part" else PartitionSpec())
    if kind in ("py", "py_part"):
        for t in tabs: tbl.append(t)
    else:
        src = f"{ROOT}/src/{name}"; tbl.add_files(files_of("duck", tabs, src))
    loc = cat.load_table(f"db.{name}").metadata_location
    return loc, lambda: spark.read.format("iceberg").load(loc)

def metrics(loader_name, is_path):
    try:
        ftab = (spark.read.format("iceberg").load(loader_name + "#files") if is_path else spark.table(loader_name + ".files"))
        rows = ftab.selectExpr("record_count", "readable_metrics.d.lower_bound", "readable_metrics.d.upper_bound",
                               "readable_metrics.d.nan_value_count").collect()
        return " ".join(f"[{r[1]},{r[2]} n={r[0]} nan={r[3]}]" for r in rows)
    except Exception as e:  # noqa: BLE001
        return "metrics? " + str(e).split("\n")[0][:120]

# Spark semantics truth
def K(v): return (1, 0.0) if math.isnan(v) else (0, v)
def eq(a, b): return K(a) == K(b)
def lt(a, b): return K(a) < K(b)
L, L1, NAN, INF = 998.0, 999.0, nan, float("inf")
NAN_PREDS = [
    ("{c} <> {L}", lambda v: not eq(v, L)), ("NOT ({c} IN ({L}, {L1}))", lambda v: not (eq(v, L) or eq(v, L1))),
    ("NOT ({c} <=> {L})", lambda v: not eq(v, L)), ("{c} > {L}", lambda v: lt(L, v)), ("{c} >= {L}", lambda v: not lt(v, L)),
    ("NOT ({c} < {L})", lambda v: not lt(v, L)), ("NOT ({c} <= {L})", lambda v: lt(L, v)),
    ("{c} < {L}", lambda v: lt(v, L)), ("{c} <= {L}", lambda v: not lt(L, v)),
    ("{c} = {N}", lambda v: eq(v, NAN)), ("{c} <=> {N}", lambda v: eq(v, NAN)), ("{c} IN ({N}, {L1})", lambda v: eq(v, NAN) or eq(v, L1)),
    ("{c} >= {N}", lambda v: not lt(v, NAN)), ("{c} > {I}", lambda v: lt(INF, v)), ("{c} <> {N}", lambda v: not eq(v, NAN)),
    ("{c} < {N}", lambda v: lt(v, NAN)), ("NOT ({c} BETWEEN {Z} AND {L})", lambda v: not (not lt(v, 0.0) and not lt(L, v))),
    ("isnan({c})", lambda v: math.isnan(v)),
]
ZERO_PREDS = [
    ("{c} = {Z}", lambda v: v == 0), ("{c} = {NZ}", lambda v: v == 0), ("{c} >= {Z}", lambda v: v >= 0), ("{c} >= {NZ}", lambda v: v >= 0),
    ("{c} <= {Z}", lambda v: v <= 0), ("{c} <= {NZ}", lambda v: v <= 0), ("{c} IN ({Z}, {S})", lambda v: v == 0 or v == 7),
    ("{c} IN ({NZ}, {S})", lambda v: v == 0 or v == 7), ("{c} <=> {Z}", lambda v: v == 0), ("{c} <=> {NZ}", lambda v: v == 0),
    ("{c} <> {Z}", lambda v: v != 0), ("{c} > {NZ}", lambda v: v > 0), ("{c} < {Z}", lambda v: v < 0),
    ("{c} BETWEEN {NZ} AND {NZ}", lambda v: v == 0), ("{c} BETWEEN {Z} AND {Z}", lambda v: v == 0),
    ("NOT ({c} <> {NZ})", lambda v: v == 0),
]
KINDS = os.environ.get("QP_KINDS", "sp,sp_part,sp_duck,sp_pa,py,py_part,py_duck").split(",")
total = wrong = 0
for kind in KINDS:
    for sname, units in SETS.items():
        if ONLY and ONLY not in f"{kind}_{sname}": continue
        try:
            ident, load = make(kind, sname, units)
        except Exception as e:  # noqa: BLE001
            print("table", kind, sname, "create failed", str(e).split("\n")[0][:240], flush=True); continue
        vals = [v for u in units for v in u]
        print("table", kind, sname, metrics(ident, not ident.startswith("hc.")), flush=True)
        preds = ZERO_PREDS if "zero" in sname else NAN_PREDS
        for c, T in (("d", "DOUBLE"), ("f", "FLOAT")):
            Z = lambda x: f"CAST('{x}' AS {T})"
            sub = dict(c=c, L=Z(998), L1=Z(999), N=Z("NaN"), I=Z("Infinity"), Z=Z("0.0"), NZ=Z("-0.0"), S=Z(7))
            for tmpl, fn in preds:
                pred = tmpl.format(**sub)
                keep = [i for i, v in enumerate(vals) if fn(v)]
                truth = (len(keep), sum(keep))
                got = {}
                for vec in ("true", "false"):
                    spark.conf.set("spark.sql.iceberg.vectorization.enabled", vec)
                    try:
                        r = load().where(pred).selectExpr("count(*)", "coalesce(sum(id), 0)").collect()[0]
                        got[vec] = (r[0], r[1])
                    except Exception as e:  # noqa: BLE001
                        got[vec] = ("error", str(e).split("\n")[0][:160])
                total += 1
                bad = {("vec" if k == "true" else "row"): g for k, g in got.items() if g != truth}
                if bad:
                    wrong += 1
                    print("FINDING", kind, sname, "|", pred, "| want", truth, "| got", bad, flush=True)
print("SUMMARY checks", total, "wrong", wrong, flush=True)
print("done", flush=True)
