"""Probe: ORC pushdown on stored TIMESTAMPs before 1970 with sub-millisecond digits, per JVM zone."""
import json, os, shutil, subprocess, sys

VALUES = ["1899-12-31 23:59:59.999999", "1899-12-31 23:59:59.999", "1899-12-31 23:59:59.5", "1950-06-01 12:00:00.000001",
          "1950-06-01 12:00:00.000999", "1950-06-01 12:00:00.001", "1969-12-31 23:59:59.999999", "1969-12-31 23:59:59.999001",
          "1969-12-31 23:59:59.000001", "1600-01-01 00:00:00.000001", "1970-01-01 00:00:00.000001", "2020-01-01 00:00:00.000001",
          "2020-01-01 00:00:00.999999", "1950-06-01 12:00:00"]

def child(jvm):
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[1]").config("spark.ui.showConsoleProgress", "false")
             .config("spark.driver.extraJavaOptions", f"-Duser.timezone={jvm}").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    root = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpneg", jvm.replace("/", "_"))
    shutil.rmtree(root, ignore_errors=True)
    for fmt in ("orc", "parquet"):
        p = f"{root}/{fmt}"
        for i, v in enumerate(VALUES):
            spark.sql(f"SELECT {i} AS id, TIMESTAMP'{v}' AS t").coalesce(1).write.mode("append").format(fmt).save(p)
        for i, v in enumerate(VALUES):
            row = {}
            for op in ("=", "<=", ">=", "<", ">"):
                res = {}
                for pd in ("false", "true"):
                    spark.conf.set(f"spark.sql.{fmt}.filterPushdown", pd)
                    res[pd] = sorted(r[0] for r in spark.read.format(fmt).load(p).where(f"t {op} TIMESTAMP'{v}'").select("id").collect())
                if res["true"] != res["false"]: row[op] = {"on": res["true"], "off": res["false"]}
            print(("FINDING " if row else "done ") + json.dumps({"jvm": jvm, "fmt": fmt, "value": v, "id": i, "diff": row}), flush=True)

if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "--child":
        child(sys.argv[2]); sys.exit(0)
    for z in ("UTC", "America/Los_Angeles"):
        subprocess.run([sys.executable, __file__, "--child", z])
    print("SUMMARY probe_orc_negfrac")
