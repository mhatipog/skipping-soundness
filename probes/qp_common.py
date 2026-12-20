"""Shared kit for the probes.

Rules it enforces:
  * require(): preconditions are asserted before any check runs. A probe whose setup did not do what it
    claims prints SETUP_FAIL and its checks are skipped,
    so a setup error can never show up as a FINDING.
  * Every fixture is decoded in full by a reference reader and compared with the logical rows first
    (this separates writer bugs from reader bugs). decode_gate() does this.
  * Findings carry the engine, the table and the predicate, and the summary groups them by
    (engine, table) so one root cause shows as one line.
  * err(): a Java/py4j error is reduced to its first line plus the deepest "Caused by".
Only lines starting with spark|jvm|polars|table|FINDING|SETUP_FAIL|SUMMARY|done reach the job log.
"""
import collections, os, subprocess, sys

# The Trino Python client is not in the workflow's base install; every probe that imports qp_common gets it.
try:
    import trino  # noqa: F401
except ImportError:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "trino==0.340.0"], check=False)

_total = 0
_wrong = 0
_errors = 0
_find = collections.defaultdict(list)
_skipped = []


def use_java(v):
    for k, val in os.environ.items():
        if k.startswith(f"JAVA_HOME_{v}_"):
            os.environ["JAVA_HOME"] = val
            os.environ["PATH"] = os.path.join(val, "bin") + os.pathsep + os.environ["PATH"]
            return val
    return None


def err(e):
    lines = [l.strip() for l in str(e).splitlines() if l.strip()]
    if not lines:
        return repr(e)[:300]
    cause = [l for l in lines if l.startswith("Caused by")]
    tail = (" | " + cause[-1][:300]) if cause else ""
    head = lines[0]
    if head.startswith("An error occurred while calling") and len(lines) > 1:
        head = lines[1].lstrip(": ")  # py4j: the Java exception is on the next line
    return head[:300] + tail


def require(cond, what):
    """Assert a setup precondition. Returns cond; on failure prints SETUP_FAIL (never a FINDING)."""
    if not cond:
        _skipped.append(what)
        print("SETUP_FAIL", what, flush=True)
    return bool(cond)


def check(engine, table, name, got, want):
    global _total, _wrong
    _total += 1
    if got != want:
        _wrong += 1
        _find[(engine, table)].append(name)
        print("FINDING", engine, table, name, "got", got, "want", want, flush=True)
        return False
    return True


def error(engine, table, name, e):
    """An engine error on a valid query. Counted apart from wrong answers."""
    global _errors
    _errors += 1
    _find[(engine, table)].append(name + "!err")
    print("FINDING", engine, table, name, "error", err(e), flush=True)


def run_checks(engine, table, preds, runner):
    """preds: list of (name, query_text_for_this_engine, expected_sorted_ids). runner(text) -> iterable of ids."""
    for name, text, want in preds:
        try:
            got = sorted(runner(text))
        except Exception as e:  # noqa: BLE001
            error(engine, table, name, e)
            continue
        check(engine, table, name, got, want)


def decode_gate(engine, table, got_rows, want_rows):
    """Full decode must equal the logical rows before filtered checks are trusted for this (engine, table)."""
    ok = sorted(got_rows) == sorted(want_rows)
    if not ok:
        print("FINDING", engine, table, "full_decode", "got", sorted(got_rows)[:12], "want", sorted(want_rows)[:12], flush=True)
        global _wrong, _total
        _total += 1; _wrong += 1
        _find[(engine, table)].append("full_decode")
    else:
        _bump()
    return ok


def _bump():
    global _total
    _total += 1


def summary():
    print("SUMMARY checks", _total, "wrong", _wrong, "errors", _errors, "setup_fail", len(_skipped), flush=True)
    for (eng, tbl), names in sorted(_find.items()):
        print("SUMMARY group", eng, tbl, len(names), ",".join(names)[:600], flush=True)
    for s in _skipped:
        print("SUMMARY setup_fail", s, flush=True)
    print("done", flush=True)


def spark_iceberg(root, ice=None, extra=None):
    """QP_ICEBERG / QP_SPARK_RT select the Iceberg release and Spark runtime (replays of older versions)."""
    from pyspark.sql import SparkSession
    ice = ice or os.environ.get("QP_ICEBERG", "1.12.0")
    rt = os.environ.get("QP_SPARK_RT", "4.0_2.13")
    b = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
         .config("spark.jars.packages", f"org.apache.iceberg:iceberg-spark-runtime-{rt}:{ice}")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog").config("spark.sql.catalog.hc.type", "hadoop")
         .config("spark.sql.catalog.hc.cache-enabled", "false")
         .config("spark.sql.catalog.hc.warehouse", f"file://{root}/hwh").config("spark.sql.session.timeZone", "UTC"))
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    return s


def latest_metadata(table_dir):
    import glob, json
    m = max(glob.glob(f"{table_dir}/metadata/v*.metadata.json"), key=lambda p: int(os.path.basename(p)[1:].split(".")[0]))
    return m, json.load(open(m))


def trino_iceberg(root):
    import trino, trino_server
    cfg = {"connector.name": "iceberg", "iceberg.catalog.type": "TESTING_FILE_METASTORE",
           "hive.metastore.catalog.dir": f"file://{root}/imeta", "fs.hadoop.enabled": "true",
           "iceberg.register-table-procedure.enabled": "true"}
    trino_server.start(f"{root}/trino", plugins=("iceberg", "memory"), catalogs={"iceberg": cfg, "memory": {"connector.name": "memory"}})
    conn = trino.dbapi.connect(host="localhost", port=18080, user="qp", catalog="iceberg", schema="qp")

    def q(sql):
        cur = conn.cursor(); cur.execute(sql); return cur.fetchall()
    q(f"CREATE SCHEMA IF NOT EXISTS iceberg.qp WITH (location = 'file://{root}/ischema')")
    return q
