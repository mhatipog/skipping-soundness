"""Skip-model float cell for Trino's Delta Lake and Iceberg connectors on tables from other writers.

Trino semantics are IEEE (NaN <> x is true, NaN > x is false, -0.0 = 0.0). delta-rs writes float stats that
leave NaN out (a file [998, NaN] gets min = max = 998); pyiceberg writes bounds without NaN plus (sometimes)
NaN counts. A connector that prunes `<>`, NOT IN, IS DISTINCT FROM or NOT BETWEEN on those bounds drops NaN
rows; one that compares bounds in total order drops signed zeros. Truth: IEEE answer computed in Python.
"""
import math, os, shutil, subprocess, sys
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qptlake"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "trino==0.340.0"], check=False)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pyarrow as pa, deltalake, trino_server
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, LongType, DoubleType, FloatType
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import IdentityTransform
FS = {"fs.hadoop.enabled": "true"}
sql = trino_server.start(ROOT, plugins=("delta-lake", "iceberg"), catalogs={
    "delta": {"connector.name": "delta_lake", "hive.metastore": "file", "hive.metastore.catalog.dir": f"file://{ROOT}/dmeta",
              "delta.register-table-procedure.enabled": "true", **FS},
    # Trino's Iceberg connector has no file metastore (hive_metastore needs a Thrift URI), so Iceberg is not
    # covered here; the pyi kinds are kept for a later run with a REST or JDBC catalog.
})
for cat_ in ("delta",):
    sql(f"CREATE SCHEMA IF NOT EXISTS {cat_}.qp WITH (location = 'file://{ROOT}/{cat_}_schema')", catalog=cat_)
print("deltalake", deltalake.__version__, flush=True)
pyc = SqlCatalog("py", uri=f"sqlite:///{ROOT}/py.db", warehouse=f"file://{ROOT}/pwh"); pyc.create_namespace("db")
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
n = 0
def make(kind, sname, units):
    global n
    n += 1; name = f"t{n}"
    tabs = unit_tables(units)
    if kind.startswith("drs"):
        path = f"{ROOT}/delta/{kind}_{sname}"
        for t in tabs: deltalake.write_deltalake(path, t, mode="append", partition_by=["d"] if kind == "drs_part" else None)
        sql(f"CALL delta.system.register_table(schema_name => 'qp', table_name => '{name}', table_location => 'file://{path}')", catalog="delta")
        return f"delta.qp.{name}", "delta"
    tbl = pyc.create_table(f"db.{kind}_{sname}", schema=SCHEMA, partition_spec=PSPEC if kind == "pyi_part" else PartitionSpec())
    for t in tabs: tbl.append(t)
    loc = pyc.load_table(f"db.{kind}_{sname}").metadata_location
    tloc, mfile = loc.rsplit("/metadata/", 1)
    sql(f"CALL iceberg.system.register_table(schema_name => 'qp', table_name => '{name}', table_location => '{tloc}', "
        f"metadata_file_name => '{mfile}')", catalog="iceberg")
    return f"iceberg.qp.{name}", "iceberg"

def lit(T, x): return f"{T} '{x}'"
NAN_PREDS = [
    ("{c} <> {L}", lambda v, L: v != L), ("NOT ({c} = {L})", lambda v, L: v != L),
    ("{c} NOT IN ({L}, {L1})", lambda v, L: not (v == L or v == L + 1)),
    ("{c} IS DISTINCT FROM {L}", lambda v, L: v != L), ("NOT ({c} BETWEEN {L} AND {L})", lambda v, L: not (L <= v <= L)),
    ("NOT ({c} < {L})", lambda v, L: not v < L), ("NOT ({c} <= {L})", lambda v, L: not v <= L),
    ("NOT ({c} > {L})", lambda v, L: not v > L), ("NOT ({c} >= {L})", lambda v, L: not v >= L),
    ("NOT ({c} BETWEEN {Z} AND {L})", lambda v, L: not (0 <= v <= L)),
    ("{c} > {L}", lambda v, L: v > L), ("{c} >= {L}", lambda v, L: v >= L), ("{c} < {L}", lambda v, L: v < L),
    ("is_nan({c})", lambda v, L: math.isnan(v)), ("NOT is_nan({c})", lambda v, L: not math.isnan(v)),
]
ZERO_PREDS = [
    ("{c} = {Z}", lambda v: v == 0), ("{c} = {NZ}", lambda v: v == 0), ("{c} >= {Z}", lambda v: v >= 0),
    ("{c} >= {NZ}", lambda v: v >= 0), ("{c} <= {Z}", lambda v: v <= 0), ("{c} <= {NZ}", lambda v: v <= 0),
    ("{c} IN ({Z}, {S})", lambda v: v == 0 or v == 7), ("{c} IN ({NZ}, {S})", lambda v: v == 0 or v == 7),
    ("{c} BETWEEN {Z} AND {Z}", lambda v: v == 0), ("{c} BETWEEN {NZ} AND {NZ}", lambda v: v == 0),
    ("NOT ({c} <> {Z})", lambda v: v == 0), ("{c} < {Z}", lambda v: v < 0), ("{c} > {NZ}", lambda v: v > 0),
    ("{c} <> {Z}", lambda v: v != 0), ("{c} <> {NZ}", lambda v: v != 0),
]
total = wrong = 0
for kind in os.environ.get("QP_KINDS", "drs,drs_part").split(","):
    for sname, units in SETS.items():
        try: ident, catalog = make(kind, sname, units)
        except Exception as e:  # noqa: BLE001
            print("table", kind, sname, "create failed", str(e).split("\n")[0][:240], flush=True); continue
        vals = [v for u in units for v in u]
        try:
            _, st = sql(f"SELECT count(*) FROM {ident} WHERE d = DOUBLE '5'", catalog=catalog)
            print("table", kind, sname, f"processed={st.get('processedRows')}/{len(vals)}", flush=True)
        except Exception as e:  # noqa: BLE001
            print("table", kind, sname, "read failed", str(e).split("\n")[0][:240], flush=True); continue
        preds = ZERO_PREDS if "zero" in sname else NAN_PREDS
        for c, T in (("d", "DOUBLE"), ("f", "REAL")):
            sub = dict(c=c, L=lit(T, 998), L1=lit(T, 999), Z=lit(T, "0.0"), NZ=lit(T, "-0.0"), S=lit(T, 7))
            for tmpl, fn in preds:
                pred = tmpl.format(**sub)
                keep = [i for i, v in enumerate(vals) if (fn(v, 998.0) if preds is NAN_PREDS else fn(v))]
                truth = (len(keep), sum(keep))
                try:
                    rows, _ = sql(f"SELECT count(*), coalesce(sum(id), 0) FROM {ident} WHERE {pred}", catalog=catalog)
                    got = tuple(rows[0])
                except Exception as e:  # noqa: BLE001
                    got = ("error", str(e).split("\n")[0][:160])
                total += 1
                if got != truth:
                    wrong += 1
                    print("FINDING", kind, sname, "|", pred, "| want", truth, "| got", got, flush=True)
print("SUMMARY checks", total, "wrong", wrong, flush=True)
print("done", flush=True)
