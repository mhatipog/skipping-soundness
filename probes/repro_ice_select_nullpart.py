"""SELECT on Iceberg tables returns rows of the NULL partition for partition-only predicates
whose SQL value is NULL there (OR of comparisons, negated AND). Reference: same rows as a Spark temp view.
Also prints the scan's pushed / post-scan filters (EXPLAIN) for the first failing query per table.
"""
import os, shutil, sys
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import qp_common as K

ICE = os.environ.get("QP_ICE", "1.12.0")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpselnull"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
spark = K.spark_iceberg(ROOT, ice=ICE, extra={"spark.sql.shuffle.partitions": "2"})
spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
print("spark", spark.version, "iceberg", ICE, flush=True)
spark.sql("""CREATE OR REPLACE TEMP VIEW ref AS SELECT * FROM VALUES
  (1, 1, DATE'2026-01-10', TIMESTAMP'2026-01-10 08:00:00', 'eu'),
  (2, 2, DATE'2026-03-01', TIMESTAMP'2026-03-01 08:00:00', 'us'),
  (3, CAST(NULL AS INT), CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP), CAST(NULL AS STRING)),
  (4, 3, DATE'2026-07-01', TIMESTAMP'2026-07-01 08:00:00', 'apac')
  AS t(id, p, d, ts, region)""")
QUERIES = {
    "p": ["p < 2 OR p > 2", "p = 3 OR p <> 1", "p <> 1 OR p <> 2", "NOT (p = 1 AND p IS NULL)", "p < 2 OR p = 3", "p >= 2 OR p <= 1"],
    "d": ["d < DATE'2026-02-01' OR d > DATE'2026-06-01'", "d <> DATE'2026-03-01' OR d = DATE'2026-07-01'"],
    "days(ts)": ["ts < TIMESTAMP'2026-02-01 00:00:00' OR ts >= TIMESTAMP'2026-06-01 00:00:00'"],
    "region": ["region < 'f' OR region > 'u'", "region <> 'eu' OR region <> 'us'", "region = 'eu' OR region <> 'us'"],
}
ids = lambda q: sorted(r[0] for r in spark.sql(q).collect())
for part, qs in QUERIES.items():
    for mode in ("partitioned", "unpartitioned"):
        name = "t_" + "".join(ch for ch in part if ch.isalnum()) + "_" + mode[:2]
        pb = f"PARTITIONED BY ({part})" if mode == "partitioned" else ""
        spark.sql(f"CREATE TABLE hc.db.{name} (id INT, p INT, d DATE, ts TIMESTAMP, region STRING) USING iceberg {pb} "
                  "TBLPROPERTIES ('format-version'='2')")
        spark.sql(f"INSERT INTO hc.db.{name} SELECT * FROM ref")
        shown = False
        for q in qs:
            want = ids(f"SELECT id FROM ref WHERE {q}")
            got = ids(f"SELECT id FROM hc.db.{name} WHERE {q}")
            if not K.check("select", f"{part}/{mode}", q, got, want) and not shown:
                shown = True
                plan = spark.sql(f"EXPLAIN SELECT id FROM hc.db.{name} WHERE {q}").collect()[0][0]
                for line in plan.splitlines():
                    if "Filter" in line or "BatchScan" in line or "filters=" in line:
                        print("table PLAN", name, line.strip()[:500], flush=True)
            if mode == "partitioned":
                cnt = spark.sql(f"SELECT count(*) FROM hc.db.{name} WHERE {q}").collect()[0][0]
                K.check("count", f"{part}/{mode}", q, cnt, len(want))
K.summary()
