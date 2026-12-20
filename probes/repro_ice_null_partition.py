"""Iceberg tables partitioned on a column with NULL partition values.
Reference: the same rows as a Spark in-memory view (plain Spark semantics, no Iceberg).
Tables: identity(p), bucket(4, k), truncate(2, s); v2 MoR and v3 CoW. Each predicate as SELECT and as DELETE
(on a fresh copy), with the rows left compared with the reference.
"""
import os, shutil, sys
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import qp_common as K

ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpnullpart"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
spark = K.spark_iceberg(ROOT, extra={"spark.sql.shuffle.partitions": "2"})
spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
print("spark", spark.version, flush=True)
ROWS = [(1, 1, 1, 10, "aa"), (2, 2, 2, 20, "bb"), (3, None, None, 30, None), (4, 1, None, 40, "aa"), (5, None, 2, None, "cc"),
        (6, 3, 1, -5, None)]
spark.createDataFrame(ROWS, "uid BIGINT, k BIGINT, p INT, v INT, s STRING").createOrReplaceTempView("ref")
PREDS = {
    "p": ["p <> 1", "NOT (p = 1)", "p <> 1 AND p IS NULL", "p <> 1 OR v > 100", "NOT (p = 1 OR v > 100)", "p NOT IN (1, 2)",
          "p NOT IN (1, 2) OR v > 100", "NOT (p IN (1) AND v > 100)", "(p <> 1 OR k = 99) AND v IS NOT NULL", "p > 1 OR p < 1",
          "NOT (p <= 1)", "p <> 1 OR p = 1"],
    "k": ["k <> 1 AND k IS NULL", "k <> 1 OR v > 100", "NOT (k = 1)", "k NOT IN (1, 2) OR v > 100", "k <> 1 OR k = 1"],
    "s": ["s <> 'aa' AND s IS NULL", "s <> 'aa' OR v > 100", "s NOT IN ('aa') OR v > 100", "s <> 'aa' OR s = 'aa'"],
}
TABLES = {"ident_p": ("p", "p"), "bucket_k": ("bucket(4, k)", "k"), "trunc_s": ("truncate(2, s)", "s"), "unpart": (None, None)}
MODES = {"v2mor": ("2", "merge-on-read"), "v3cow": ("3", "copy-on-write")}
n = 0


def make(name, part, fv, m):
    spark.sql(f"DROP TABLE IF EXISTS hc.db.{name}")
    pb = f"PARTITIONED BY ({part})" if part else ""
    spark.sql(f"CREATE TABLE hc.db.{name} (uid BIGINT, k BIGINT, p INT, v INT, s STRING) USING iceberg {pb} TBLPROPERTIES "
              f"('format-version'='{fv}','write.delete.mode'='{m}','write.update.mode'='{m}','write.merge.mode'='{m}')")
    spark.sql(f"INSERT INTO hc.db.{name} SELECT * FROM ref")


ids = lambda q: sorted(r[0] for r in spark.sql(q).collect())
for tname, (part, col) in TABLES.items():
    for mname, (fv, m) in MODES.items():
        preds = [p for c, ps in PREDS.items() for p in ps] if col is None else PREDS[col] + PREDS["p"][:3]
        for i, pr in enumerate(preds):
            name = f"{tname}_{mname}_{i}"
            make(name, part, fv, m)
            want_sel = ids(f"SELECT uid FROM ref WHERE {pr}")
            K.check("select", f"{tname}/{mname}", pr, ids(f"SELECT uid FROM hc.db.{name} WHERE {pr}"), want_sel)
            want_left = ids(f"SELECT uid FROM ref WHERE NOT ({pr}) OR ({pr}) IS NULL")
            try:
                spark.sql(f"DELETE FROM hc.db.{name} WHERE {pr}").collect()
                K.check("delete", f"{tname}/{mname}", pr, ids(f"SELECT uid FROM hc.db.{name}"), want_left)
            except Exception as e:
                K.error("delete", f"{tname}/{mname}", pr, e)
            spark.sql(f"DROP TABLE hc.db.{name}")
K.summary()
