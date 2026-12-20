"""Follow-up to iceberg#19110: partition-transform functions (system.years/days/bucket) compared with < / <= / !=.

Spark infers no IS NOT NULL for ApplyFunctionExpression, and Iceberg literal comparators order NULL first, so on a
partitioned table a filter that selects whole partitions may keep the NULL partition and drop the post-scan filter.
Reference: the same query on an unpartitioned Iceberg table (no partition selection, post-scan filter always kept).
Also checks DELETE: rows with NULL ts/id must survive a DELETE whose predicate is NULL for them.
"""
import os, shutil, sys
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import qp_common as K

ICE = os.environ.get("QP_ICE", "1.12.0")
METRICS = os.environ.get("QP_METRICS")  # e.g. none: no column metrics, so only partition values decide
PROPS = "'format-version'='2'" + (f", 'write.metadata.metrics.default'='{METRICS}'" if METRICS else "")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpfuncnull"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
spark = K.spark_iceberg(ROOT, ice=ICE, extra={"spark.sql.shuffle.partitions": "2"})
spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
print("spark", spark.version, "iceberg", ICE, "metrics", METRICS, flush=True)

ROWS = ("(1, 1, TIMESTAMP'1975-01-01 06:00:00'), (2, 2, TIMESTAMP'2020-01-01 10:00:00'), "
        "(3, NULL, CAST(NULL AS TIMESTAMP)), (4, 7, TIMESTAMP'2024-06-01 00:00:00')")
CASES = {  # partition transform -> predicates (ids with NULL ts / id must never match)
    "years(ts)": ["hc.system.years(ts) <= 30", "hc.system.years(ts) < 51", "hc.system.years(ts) > 30",
                  "hc.system.years(ts) != 5", "hc.system.years(ts) >= 50"],
    "days(ts)": ["hc.system.days(ts) < date('2021-01-01')", "hc.system.days(ts) <= date('2021-01-01')",
                 "hc.system.days(ts) > date('2021-01-01')"],
    "bucket(4, id)": ["hc.system.bucket(4, id) <= 1", "hc.system.bucket(4, id) < 3", "hc.system.bucket(4, id) != 0",
                      "hc.system.bucket(4, id) >= 0"],
}
ids = lambda q: sorted(r[0] for r in spark.sql(q).collect())
n = 0
for part, preds in CASES.items():
    for pred in preds:
        n += 1
        tp, tu = f"hc.db.p{n}", f"hc.db.u{n}"
        for t, pb in ((tp, f"PARTITIONED BY ({part})"), (tu, "")):
            spark.sql(f"CREATE TABLE {t} (k INT, id INT, ts TIMESTAMP) USING iceberg {pb} TBLPROPERTIES ({PROPS})")
            spark.sql(f"INSERT INTO {t} VALUES {ROWS}")
        want = ids(f"SELECT k FROM {tu} WHERE {pred}")
        got = ids(f"SELECT k FROM {tp} WHERE {pred}")
        if not K.check("select", part, pred, got, want):
            plan = spark.sql(f"EXPLAIN SELECT k FROM {tp} WHERE {pred}").collect()[0][0]
            for line in plan.splitlines():
                if "Filter" in line or "BatchScan" in line:
                    print("table PLAN", part, line.strip()[:400], flush=True)
        spark.sql(f"DELETE FROM {tp} WHERE {pred}")
        spark.sql(f"DELETE FROM {tu} WHERE {pred}")
        K.check("delete", part, pred, ids(f"SELECT k FROM {tp}"), ids(f"SELECT k FROM {tu}"))
K.summary()
