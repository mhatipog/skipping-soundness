"""Skip-model cell for Delta Lake data skipping under Spark semantics (NaN, signed zero).

Delta keeps per-file min/max in JSON stats (Spark writer: from Spark's own aggregation; delta-rs: from
Parquet statistics) and skips files with a rewritten predicate over those stats. Spark semantics:
NaN = NaN, NaN above +Infinity, -0.0 = +0.0. Tables (one file per unit):
  sp       delta-spark append per unit           sp_part  same, partitioned by d
  rs       delta-rs (deltalake) append per unit  rs_part  same, partitioned by d
Reader: Spark with delta-spark, data skipping on (default) and off (spark.databricks.delta.stats.skipping=false).
Truth: Spark's answer computed in Python from the same values.
"""
import glob, json, math, os, shutil
DELTA = os.environ.get("QP_DELTA", "4.4.1")
ONLY = os.environ.get("QP_ONLY", "")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpdelta"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
import pyarrow as pa
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false").config("spark.sql.session.timeZone", "UTC")
         .config("spark.jars.packages", f"io.delta:delta-spark_2.13:{DELTA}")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print("spark", spark.version, "delta", DELTA, flush=True)
if os.environ.get("QP_PQ_PUSHDOWN") == "false":  # isolate Delta data skipping from Spark's Parquet filter pushdown
    spark.conf.set("spark.sql.parquet.filterPushdown", "false"); print("spark parquet pushdown off", flush=True)
try:
    import deltalake
    print("spark deltalake", deltalake.__version__, flush=True)
except Exception as e:  # noqa: BLE001
    deltalake = None; print("spark deltalake unavailable", repr(e)[:160], flush=True)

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
def make(kind, sname, units):
    path = f"{ROOT}/{kind}_{sname}"
    part = ["d"] if kind.endswith("_part") else []
    for t in unit_tables(units):
        if kind.startswith("sp"):
            w = spark.createDataFrame([(r["id"], r["d"], r["f"]) for r in t.to_pylist()], "id BIGINT, d DOUBLE, f FLOAT").write.format("delta").mode("append")
            (w.partitionBy(*part) if part else w).save(path)
        else:
            deltalake.write_deltalake(path, t, mode="append", partition_by=part or None)
    return path
def stats(path):
    out = []
    for f in sorted(glob.glob(f"{path}/_delta_log/*.json")):
        for line in open(f):
            a = json.loads(line).get("add")
            if a:
                s = json.loads(a.get("stats") or "{}")
                out.append(f"[{s.get('minValues', {}).get('d')},{s.get('maxValues', {}).get('d')} n={s.get('numRecords')} pv={a.get('partitionValues', {}).get('d')}]")
    return " ".join(out)[:600]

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
KINDS = os.environ.get("QP_KINDS", "sp,sp_part,rs,rs_part").split(",")
if deltalake is None: KINDS = [k for k in KINDS if not k.startswith("rs")]
total = wrong = 0
for kind in KINDS:
    for sname, units in SETS.items():
        if ONLY and ONLY not in f"{kind}_{sname}": continue
        try: path = make(kind, sname, units)
        except Exception as e:  # noqa: BLE001
            print("table", kind, sname, "create failed", str(e).split("\n")[0][:240], flush=True); continue
        vals = [v for u in units for v in u]
        print("table", kind, sname, stats(path), flush=True)
        preds = ZERO_PREDS if "zero" in sname else NAN_PREDS
        for c, T in (("d", "DOUBLE"), ("f", "FLOAT")):
            Z = lambda x: f"CAST('{x}' AS {T})"
            sub = dict(c=c, L=Z(998), L1=Z(999), N=Z("NaN"), I=Z("Infinity"), Z=Z("0.0"), NZ=Z("-0.0"), S=Z(7))
            for tmpl, fn in preds:
                pred = tmpl.format(**sub)
                keep = [i for i, v in enumerate(vals) if fn(v)]
                truth = (len(keep), sum(keep))
                got = {}
                for skip in ("true", "false"):
                    spark.conf.set("spark.databricks.delta.stats.skipping", skip)
                    try:
                        r = spark.read.format("delta").load(path).where(pred).selectExpr("count(*)", "coalesce(sum(id), 0)").collect()[0]
                        got[skip] = (r[0], r[1])
                    except Exception as e:  # noqa: BLE001
                        got[skip] = ("error", str(e).split("\n")[0][:160])
                total += 1
                bad = {("skip" if k == "true" else "noskip"): g for k, g in got.items() if g != truth}
                if bad:
                    wrong += 1
                    print("FINDING", kind, sname, "|", pred, "| want", truth, "| got", bad, flush=True)
print("SUMMARY checks", total, "wrong", wrong, flush=True)
print("done", flush=True)
