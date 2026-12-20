"""Spark datetime filter pushdown across JVM / session time zones.

For each JVM default time zone (a fresh Spark JVM per zone), and each session time zone, rebase
mode, file format and timestamp encoding, write one file per value and compare every predicate
with pushdown on against pushdown off (same session, same files). Batched as UNION ALL queries.
"""
import json, os, subprocess, sys, itertools, traceback
from collections import Counter, defaultdict

JVM_ZONES = os.environ.get("QP_JVM_ZONES", "America/Los_Angeles").split(",")
WRITE_ZONES = ["UTC", "America/Los_Angeles"]
READ_ZONES = ["UTC", "America/Los_Angeles", "Asia/Kolkata"]
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qphh")

TS = ["0001-01-01 00:00:00", "1000-06-15 12:00:00", "1582-10-04 23:59:59", "1582-10-05 00:00:00", "1582-10-10 12:00:00",
      "1582-10-15 00:00:00", "1582-10-15 00:00:00.000001", "1850-01-01 00:00:00", "1883-11-18 12:00:00", "1883-11-18 12:07:02",
      "1899-12-31 23:59:59.999999", "1900-01-01 00:00:00", "1918-03-31 02:30:00", "1937-07-01 00:00:00", "1940-05-16 00:00:00",
      "1969-12-31 23:59:59.999", "1970-01-01 00:00:00", "2020-03-08 02:30:00", "2020-03-29 02:30:00", "2020-10-25 02:30:00",
      "2020-11-01 01:30:00", "2038-01-19 03:14:08"]
DATES = ["0001-01-01", "1000-03-01", "1582-10-04", "1582-10-10", "1582-10-15", "1850-01-01", "1900-02-28", "1969-12-31", "1970-01-01"]

def child(jvm_zone):
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
             .config("spark.driver.extraJavaOptions", f"-Duser.timezone={jvm_zone}").config("spark.executor.extraJavaOptions", f"-Duser.timezone={jvm_zone}")
             .config("spark.sql.shuffle.partitions", "1").config("spark.driver.memory", "2g").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    jz = spark.sparkContext._jvm.java.util.TimeZone.getDefault().getID()
    print("jvm", jvm_zone, "->", jz, spark.version, flush=True)
    findings = []
    def rec(**k):
        k["jvm"] = jvm_zone; findings.append(k); print("FINDING", json.dumps(k, default=str)[:700], flush=True)
    # the written values depend on the session zone at write time: write per (write zone)
    combos = []
    for wz in WRITE_ZONES:
        for fmt, enc, rb in itertools.product(("parquet", "orc"), ("TIMESTAMP_MICROS", "TIMESTAMP_MILLIS"), ("CORRECTED", "LEGACY")):
            if fmt == "orc" and (enc != "TIMESTAMP_MICROS" or rb == "LEGACY"): continue
            combos.append((wz, fmt, enc, rb))
    for wz, fmt, enc, rb in combos:
        path = f"{ROOT}/{jvm_zone.replace('/', '_')}/{wz.replace('/', '_')}_{fmt}_{enc}_{rb}"
        spark.conf.set("spark.sql.session.timeZone", wz)
        spark.conf.set("spark.sql.parquet.outputTimestampType", enc)
        spark.conf.set("spark.sql.parquet.datetimeRebaseModeInWrite", rb); spark.conf.set("spark.sql.parquet.int96RebaseModeInWrite", rb)
        try:
            for i, t in enumerate(TS):
                d = DATES[i % len(DATES)]
                spark.sql(f"SELECT {i} AS id, TIMESTAMP'{t}' AS t, TIMESTAMP_NTZ'{t}' AS n, DATE'{d}' AS d").coalesce(1).write.mode("append").format(fmt).save(path)
        except Exception as e:
            rec(kind="write_error", fmt=fmt, enc=enc, rebase=rb, write_zone=wz, err=" | ".join(l for l in str(e).splitlines() if l.strip())[:300]); continue
        for rz, j8, vec in itertools.product(READ_ZONES, ("false", "true"), ("true",)):
            rbr = rb
            spark.conf.set("spark.sql.session.timeZone", rz)
            spark.conf.set("spark.sql.datetime.java8API.enabled", j8)
            spark.conf.set("spark.sql.parquet.enableVectorizedReader", vec); spark.conf.set("spark.sql.orc.enableVectorizedReader", vec)
            spark.conf.set("spark.sql.parquet.datetimeRebaseModeInRead", rbr); spark.conf.set("spark.sql.parquet.int96RebaseModeInRead", rbr)
            ctx = dict(fmt=fmt, enc=enc, write_rebase=rb, write_zone=wz, read_zone=rz, java8=j8, vectorized=vec, read_rebase=rbr)
            preds = []
            for t in TS:
                for op in ("=", "<", "<=", ">", ">=", "<>"):
                    preds.append(f"t {op} TIMESTAMP'{t}'")
                    preds.append(f"n {op} TIMESTAMP_NTZ'{t}'")
            for d in DATES:
                for op in ("=", "<", ">", "<>"):
                    preds.append(f"d {op} DATE'{d}'")
            preds += [f"t IN (TIMESTAMP'{TS[i]}', TIMESTAMP'{TS[(i * 5 + 3) % len(TS)]}')" for i in range(len(TS))]
            def run(pushdown, chunk):
                spark.conf.set(f"spark.sql.{fmt}.filterPushdown", pushdown)
                df = spark.read.format(fmt).load(path)
                df.createOrReplaceTempView("x")
                q = " UNION ALL ".join(f"SELECT {i} AS pid, id FROM x WHERE {p}" for i, p in chunk)
                out = defaultdict(list)
                for r in spark.sql(q).collect(): out[r[0]].append(r[1])
                return out
            idx = list(enumerate(preds))
            for c0 in range(0, len(idx), 400):
                chunk = idx[c0:c0 + 400]
                try:
                    want = run("false", chunk); got = run("true", chunk)
                except Exception as e:
                    rec(kind="query_error", **ctx, err=" | ".join(l for l in str(e).splitlines() if l.strip())[:300]); continue
                for i, p in chunk:
                    g, w = sorted(got.get(i, [])), sorted(want.get(i, []))
                    if g != w: rec(kind="wrong_rows", **ctx, pred=p, got=g, want=w)
        print("done", jvm_zone, wz, fmt, enc, rb, len(findings), flush=True)
    print("CHILD_SUMMARY", jvm_zone, len(findings), Counter((f["kind"], f.get("fmt"), f.get("enc")) for f in findings), flush=True)

if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--child":
        child(sys.argv[2]); sys.exit(0)
    status = 0
    for z in JVM_ZONES:
        r = subprocess.run([sys.executable, __file__, "--child", z])
        status = status or r.returncode
    print("SUMMARY done", JVM_ZONES)
    sys.exit(status)
