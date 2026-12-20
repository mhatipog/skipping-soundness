"""Skip-model float cell: Iceberg tables (Spark writer, pyiceberg writer; plain and identity(d)) read by
DuckDB iceberg extension, pyiceberg scan, and Polars scan_iceberg.

Reference per reader: the same predicate in the same engine over the table's rows held in memory (DuckDB SQL,
pyarrow compute for pyiceberg, Polars SQL). A difference means manifest/partition/row-group pruning or
partition decoding changed the answer under that engine's own semantics.
"""
import glob, math, os, shutil, sys
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
ICE = os.environ.get("QP_ICEBERG", "1.12.0")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpiread"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
import pyarrow as pa, pyarrow.compute as pc, duckdb, polars as pl
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.table import StaticTable
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, LongType, DoubleType
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import IdentityTransform
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
         .config("spark.jars.packages", f"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{ICE}")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.hc.type", "hadoop").config("spark.sql.catalog.hc.warehouse", f"{ROOT}/hwh").getOrCreate())
spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
con = duckdb.connect()
try: con.execute("INSTALL iceberg; LOAD iceberg;"); HAVE_DUCK = True
except Exception as e:  # noqa: BLE001
    HAVE_DUCK = False; print("spark duckdb iceberg unavailable", str(e)[:200], flush=True)
import pyiceberg
print("spark", spark.version, "iceberg", ICE, "pyiceberg", pyiceberg.__version__, "duckdb", duckdb.__version__, "polars", pl.__version__, flush=True)
cat = SqlCatalog("py", uri=f"sqlite:///{ROOT}/py.db", warehouse=f"file://{ROOT}/pwh"); cat.create_namespace("db")
SCHEMA = Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "d", DoubleType(), required=False))
PSPEC = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="d_p"))

nan = float("nan")
SETS = {
    "L_nan": [[998.0] * 40 + [nan] * 10, [float(i) for i in range(1, 50)], [nan] * 50],
    "tail": [[float(i) for i in range(1, 40)] + [nan] * 10, [float(i) for i in range(100, 150)]],
    "negzero": [[-0.0] * 50, [5.0] * 50],
    "poszero": [[0.0] * 50, [-5.0] * 50],
    "mixzero": [[-0.0] * 25 + [0.0] * 25, [5.0] * 50],
}
def unit_tables(units):
    out, start = [], 0
    for vals in units:
        out.append(pa.table({"id": pa.array(range(start, start + len(vals)), pa.int64()), "d": pa.array(vals, pa.float64())})); start += len(vals)
    return out
def make(kind, sname, units):
    tabs = unit_tables(units); name = f"{kind}_{sname}"
    if kind.startswith("sp"):
        spark.sql(f"CREATE TABLE hc.db.{name} (id BIGINT, d DOUBLE) USING iceberg" + (" PARTITIONED BY (d)" if kind == "sp_part" else ""))
        for t in tabs:
            spark.createDataFrame([(r["id"], r["d"]) for r in t.to_pylist()], "id BIGINT, d DOUBLE").writeTo(f"hc.db.{name}").append()
        return sorted(glob.glob(f"{ROOT}/hwh/db/{name}/metadata/v*.metadata.json"), key=lambda p: int(p.rsplit("/v", 1)[1].split(".")[0]))[-1]
    tbl = cat.create_table(f"db.{name}", schema=SCHEMA, partition_spec=PSPEC if kind == "py_part" else PartitionSpec())
    for t in tabs: tbl.append(t)
    return cat.load_table(f"db.{name}").metadata_location.replace("file://", "")

N = "CAST('NaN' AS DOUBLE)"
SQL_PREDS = ["d <> 998.0", "d > 998.0", "d >= 998.0", "d < 998.0", "NOT (d <= 998.0)", "NOT (d < 998.0)", f"d = {N}", f"d <> {N}",
             f"d IN ({N}, 999.0)", "d NOT IN (998.0, 999.0)", "NOT (d BETWEEN 1.0 AND 998.0)", "isnan(d)",
             "d = 0.0", "d = -0.0", "d >= 0.0", "d <= -0.0", "d < 0.0", "d > -0.0", "d <> 0.0", "d IN (0.0, 7.0)", "d IN (-0.0, 7.0)",
             "d BETWEEN 0.0 AND 0.0", "d BETWEEN -0.0 AND -0.0"]
PY_PREDS = [  # (pyiceberg row_filter, pyarrow expression)
    ("d != 998.0", lambda f: pc.not_equal(f, 998.0)), ("d > 998.0", lambda f: pc.greater(f, 998.0)),
    ("d >= 998.0", lambda f: pc.greater_equal(f, 998.0)), ("d < 998.0", lambda f: pc.less(f, 998.0)),
    ("not d <= 998.0", lambda f: pc.invert(pc.less_equal(f, 998.0))), ("d not in (998.0, 999.0)", lambda f: pc.invert(pc.is_in(f, pa.array([998.0, 999.0])))),
    ("is_nan(d)", lambda f: pc.is_nan(f)), ("not_nan(d)", lambda f: pc.invert(pc.is_nan(f))),
    ("d = 0.0", lambda f: pc.equal(f, 0.0)), ("d = -0.0", lambda f: pc.equal(f, -0.0)), ("d >= 0.0", lambda f: pc.greater_equal(f, 0.0)),
    ("d <= -0.0", lambda f: pc.less_equal(f, -0.0)), ("d < 0.0", lambda f: pc.less(f, 0.0)), ("d > -0.0", lambda f: pc.greater(f, -0.0)),
    ("d != 0.0", lambda f: pc.not_equal(f, 0.0)), ("d in (0.0, 7.0)", lambda f: pc.is_in(f, pa.array([0.0, 7.0]))),
    ("d in (-0.0, 7.0)", lambda f: pc.is_in(f, pa.array([-0.0, 7.0]))),
]
Q = "SELECT count(*) AS n, coalesce(sum(id), 0) AS s FROM t WHERE {p}"
def agg(t):
    ids = t.column("id").to_pylist(); return (len(ids), sum(ids))

total = wrong = 0
def check(rname, kind, sname, p, want, got):
    global total, wrong
    total += 1
    if tuple(got) != tuple(want):
        wrong += 1; print("FINDING", rname, kind, sname, "|", p, "| want", want, "| got", got, flush=True)
for kind in os.environ.get("QP_KINDS", "sp,sp_part,py,py_part").split(","):
    for sname, units in SETS.items():
        try: meta = make(kind, sname, units)
        except Exception as e:  # noqa: BLE001
            print("table", kind, sname, "create failed", str(e).split("\n")[0][:200], flush=True); continue
        mem = pa.concat_tables(unit_tables(units))
        print("table", kind, sname, os.path.basename(meta), flush=True)
        if HAVE_DUCK:
            ref = duckdb.connect(); ref.register("t", mem)
            for p in SQL_PREDS:
                want = tuple(ref.execute(Q.format(p=p)).fetchall()[0])
                try: got = tuple(con.execute(Q.format(p=p).replace(" FROM t", f" FROM iceberg_scan('{meta}')")).fetchall()[0])
                except Exception as e:  # noqa: BLE001
                    got = ("error", str(e).split("\n")[0][:160])
                check("duckdb", kind, sname, p, want, got)
        st = StaticTable.from_metadata(meta)
        for rf, fn in PY_PREDS:
            want = agg(mem.filter(fn(mem.column("d"))))
            try: got = agg(st.scan(row_filter=rf, selected_fields=("id", "d")).to_arrow())
            except Exception as e:  # noqa: BLE001
                got = ("error", str(e).split("\n")[0][:160])
            check("pyiceberg", kind, sname, rf, want, got)
        plref = pl.SQLContext(t=pl.from_arrow(mem))
        for p in SQL_PREDS:
            if "isnan" in p: continue
            want = plref.execute(Q.format(p=p), eager=True).row(0)
            try: got = pl.SQLContext(t=pl.scan_iceberg(meta)).execute(Q.format(p=p), eager=True).row(0)
            except Exception as e:  # noqa: BLE001
                got = ("error", str(e).split("\n")[0][:160])
            check("polars", kind, sname, p, want, got)
print("SUMMARY checks", total, "wrong", wrong, flush=True)
print("done", flush=True)
