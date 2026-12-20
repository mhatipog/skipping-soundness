"""ClickHouse (chDB) Iceberg reader on Spark-written tables.

ClickHouse implements Iceberg itself (C++): transforms for partition pruning, manifest min/max pruning, schema
evolution by field id, position deletes and v3 deletion vectors where supported.
Three-way differential: oracle = Spark + Iceberg 1.12 full scan evaluated in Python; control = chDB with every
pruning / pushdown / cache off; configs = chDB default and all-on. FINDING = config != control.
CONTROL lines = control != oracle (reader semantics: deletes, evolution, defaults).
"""
import datetime as dt, os, shutil, subprocess, sys, time, traceback
from decimal import Decimal as D
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "chdb"], check=False)
import qp_common as K
os.environ['TZ'] = 'UTC'; time.tzset()

ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpchi"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
UTC = dt.timezone.utc
T = lambda s: dt.datetime.fromisoformat(s).replace(tzinfo=UTC)

# 32 rows of edge values, written in two inserts (16 + 16) so every table has several files
I = [-2147483647, -101, -100, -99, -1, 0, 1, 9, 10, 99, 100, 101, 2147483647, None, 7, -7]
S = ["", "a", "ab", "abc", "é", "éa", "日本語", "日本", "😀x", "😀", "a😀b", "zz", None, "Ab", "aB", "ß"]
TS = [T("1969-12-31 23:59:59.999999"), T("1970-01-01 00:00:00"), T("1970-01-01 00:00:00.000001"), T("1969-12-31 00:00:00"),
      T("1969-12-30 23:59:59.999999"), T("2020-02-29 23:59:59.999999"), T("2020-03-01 00:00:00"), T("1900-01-01 00:00:00"),
      T("2038-01-19 03:14:08"), T("2000-12-31 23:59:59.999999"), T("2001-01-01 00:00:00"), None,
      T("1969-12-01 00:00:00"), T("1969-11-30 23:59:59.999999"), T("2024-06-30 12:00:00"), T("1999-12-31 23:00:00")]
DT = [dt.date(1969, 12, 31), dt.date(1970, 1, 1), dt.date(1969, 1, 1), dt.date(1968, 12, 31), dt.date(2000, 2, 29), dt.date(1900, 1, 1),
      dt.date(2099, 12, 31), None, dt.date(1970, 12, 31), dt.date(1971, 1, 1), dt.date(1969, 12, 1), dt.date(1969, 11, 30),
      dt.date(2024, 1, 31), dt.date(2024, 2, 1), dt.date(1950, 6, 15), dt.date(1999, 12, 31)]
DEC = [D("-0.01"), D("0.00"), D("0.05"), D("-9.99"), D("12.34"), D("-10.00"), D("9.99"), D("10.00"), None, D("99999999.99"),
       D("-99999999.99"), D("0.10"), D("-0.10"), D("1.00"), D("-1.00"), D("5.55")]
L = [-1, -101, 100, 101, 9223372036854775807, -9223372036854775807, 0, None, 1000, -1000, 99, -99, 12345678901, -12345678901, 5, -5]
ROWS = []
for k in range(32):
    j = k % 16 if k < 16 else (k * 5 + 3) % 16
    ROWS.append(dict(id=k, i=I[j], l=L[(j + k) % 16], s=S[(j + 3 * (k // 16)) % 16], ts=TS[(j + k // 16) % 16], d=DT[(j * 3 + k) % 16],
                     dec=DEC[(j + 7 * (k // 16)) % 16]))
COLS = ["i", "l", "s", "ts", "d", "dec"]
DDL = "id INT, i INT, l BIGINT, s STRING, ts TIMESTAMP, d DATE, dec DECIMAL(10,2)"
SPECS = {
    "p_bucket_i": "bucket(8, i)", "p_trunc_i": "truncate(10, i)", "p_trunc_l": "truncate(100, l)", "p_trunc_s": "truncate(2, s)",
    "p_bucket_s": "bucket(4, s)", "p_day_ts": "days(ts)", "p_hour_ts": "hours(ts)", "p_month_ts": "months(ts)", "p_year_d": "years(d)",
    "p_month_d": "months(d)", "p_day_d": "days(d)", "p_trunc_dec": "truncate(100, dec)", "p_bucket_dec": "bucket(4, dec)",
    "p_identity_s": "s", "p_identity_dec": "dec", "p_identity_d": "d", "p_bucket_ts": "bucket(4, ts)", "p_multi": "bucket(2, i), truncate(1, s), years(ts)",
}


def sql_lit(col, v):
    if v is None:
        return "NULL"
    if col in ("s", "s2"): return "'" + v.replace("'", "''") + "'"
    if col == "ts": return f"TIMESTAMP '{v.strftime('%Y-%m-%d %H:%M:%S.%f')}'"
    if col == "d": return f"DATE '{v.isoformat()}'"
    if col == "dec": return f"CAST('{v}' AS DECIMAL(10,2))"
    return str(v)


def insert_sql(t, rows, cols=None):
    cols = cols or ["id"] + COLS
    return f"INSERT INTO {t} ({', '.join(cols)}) VALUES " + ", ".join(
        "(" + ", ".join(sql_lit(c, r.get(c)) for c in cols) + ")" for r in rows)


print("jvm spark java", K.use_java(21) or K.use_java(17), flush=True)
spark = K.spark_iceberg(ROOT)
spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
TABLES = {}  # name -> (logical rows after all steps, column list)


def build(name, steps, props="'format-version'='2'"):
    t = f"hc.db.{name}"
    try:
        for st in steps:
            spark.sql(st.format(t=t, props=props))
        TABLES[name] = t
    except Exception as e:
        K.require(False, f"{name} build: {K.err(e)}")


for name, spec in SPECS.items():
    build(name, [f"CREATE TABLE {{t}} ({DDL}) USING iceberg PARTITIONED BY ({spec}) TBLPROPERTIES ({{props}})",
                 insert_sql("{t}", ROWS[:16]).replace("{", "{{").replace("}", "}}").replace("{{t}}", "{t}"),
                 insert_sql("{t}", ROWS[16:]).replace("{", "{{").replace("}", "}}").replace("{{t}}", "{t}")])
# evolution: promote i to bigint, rename s -> s2, add column n, change spec, more rows
evo_rows2 = [dict(r, id=r["id"] + 100, i=(r["i"] * 3 if r["i"] is not None and abs(r["i"]) < 10**6 else 3000000000)) for r in ROWS[:16]]
build("evo", [f"CREATE TABLE {{t}} ({DDL}) USING iceberg PARTITIONED BY (truncate(10, i), days(ts)) TBLPROPERTIES ({{props}})",
              insert_sql("{t}", ROWS[:16]).replace("{", "{{").replace("}", "}}").replace("{{t}}", "{t}"),
              "ALTER TABLE {t} ALTER COLUMN i TYPE BIGINT",
              "ALTER TABLE {t} RENAME COLUMN s TO s2",
              "ALTER TABLE {t} ADD COLUMN n INT",
              "ALTER TABLE {t} REPLACE PARTITION FIELD days(ts) WITH hours(ts)",
              "ALTER TABLE {t} ADD PARTITION FIELD bucket(4, s2)",
              insert_sql("{t}", [dict(r, s2=r["s"], n=r["id"]) for r in evo_rows2], ["id", "i", "l", "s2", "ts", "d", "dec", "n"]).replace("{", "{{").replace("}", "}}").replace("{{t}}", "{t}")])
# deletes: v2 merge-on-read position deletes, and v3 deletion vectors
for name, props in (("del_v2_mor", "'format-version'='2', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read'"),
                    ("del_v3_dv", "'format-version'='3', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read'")):
    build(name, [f"CREATE TABLE {{t}} ({DDL}) USING iceberg PARTITIONED BY (bucket(2, i)) TBLPROPERTIES ({{props}})",
                 insert_sql("{t}", ROWS).replace("{", "{{").replace("}", "}}").replace("{{t}}", "{t}"),
                 "DELETE FROM {t} WHERE i < 0",
                 "UPDATE {t} SET dec = CAST('77.77' AS DECIMAL(10,2)) WHERE s = 'a'"], props=props)

ORACLE = {}
for name, t in TABLES.items():
    cols = [f.name for f in spark.table(t).schema.fields]
    rows = [r.asDict() for r in spark.sql(f"SELECT * FROM {t}").collect()]
    nfiles = spark.sql(f"SELECT count(*) FROM {t}.files").collect()[0][0]
    ndel = spark.sql(f"SELECT count(*) FROM {t}.delete_files").collect()[0][0] if "del" in name else 0
    ORACLE[name] = (cols, rows)
    print("table", name, "rows", len(rows), "files", nfiles, "delete_files", ndel, flush=True)
spark.stop()

import chdb


def q(sql, fmt="CSV"):
    return str(chdb.query(sql, fmt))


print("table clickhouse", q("SELECT version()").strip(), flush=True)
have = set(l.strip().strip('"') for l in q("SELECT name FROM system.settings").splitlines())
print("table settings_iceberg", sorted(n for n in have if "iceberg" in n), flush=True)


def Sx(**kw):
    return {k: v for k, v in kw.items() if k in have}


OFF = Sx(use_iceberg_partition_pruning=0, use_iceberg_metadata_files_cache=0, input_format_parquet_filter_push_down=0,
         input_format_parquet_bloom_filter_push_down=0, input_format_parquet_page_filter_push_down=0, optimize_move_to_prewhere=0,
         query_plan_optimize_prewhere=0, use_query_condition_cache=0, use_iceberg_min_max_pruning=0, use_iceberg_stats_pruning=0)
CONFIGS = {"default": {}, "all_on": {k: 1 for k in OFF}}
CONFIGS["all_on"]["use_query_condition_cache"] = 0
print("table control", OFF, flush=True)


def settings_sql(d):
    items = {"session_timezone": "'UTC'", **d}
    return " SETTINGS " + ", ".join(f"{k}={v}" for k, v in items.items())


def to_raw(col, v):
    if v is None: return None
    if isinstance(v, dt.datetime):
        if v.tzinfo is None: v = v.replace(tzinfo=UTC)
        d = v - dt.datetime(1970, 1, 1, tzinfo=UTC); return (d.days * 86400 + d.seconds) * 10**6 + d.microseconds
    if isinstance(v, dt.date): return (v - dt.date(1970, 1, 1)).days
    if isinstance(v, str): return v.encode()
    return v


def lit(chtype, col, v):
    t = chtype.strip()
    while t.startswith(("Nullable(", "LowCardinality(")): t = t[t.index("(") + 1:-1]
    if isinstance(v, bytes): return f"unhex('{v.hex()}')"
    if t.startswith("DateTime64"):
        sec, us = divmod(v, 10**6); s = (dt.datetime(1970, 1, 1) + dt.timedelta(seconds=sec)).strftime("%Y-%m-%d %H:%M:%S") + f".{us:06d}"
    elif t.startswith("Date"):
        s = (dt.date(1970, 1, 1) + dt.timedelta(days=v)).isoformat()
    else:
        s = format(v, "f") if isinstance(v, D) else str(v)
    return f"CAST('{s}' AS {t})"


for name, (cols, rows) in ORACLE.items():
    os.chdir(ROOT)  # chDB only reads under user_files_path, which is the working directory
    loc = f"hwh/db/{name}"
    src = f"icebergLocal('{loc}')"
    try:
        desc = {r.split("\t")[0]: r.split("\t")[1].replace("\\'", "'") for r in q(f"DESCRIBE {src}", "TSV").splitlines() if r}
        ctl_all = sorted(int(x) for x in q(f"SELECT id FROM {src} ORDER BY id{settings_sql(OFF)}").split())
    except Exception as e:
        K.error("chdb", name, "open", e); continue
    want_all = sorted(r["id"] for r in rows)
    if ctl_all != want_all:
        print("table CONTROL", name, "full_scan ids", "missing", sorted(set(want_all) - set(ctl_all))[:12], "extra",
              sorted(set(ctl_all) - set(want_all))[:12], flush=True)
        K.check("chdb-control-vs-spark", name, "full_scan_ids", ctl_all, want_all)
    for c in cols:
        if c == "id" or c not in desc:
            continue
        vals = {r["id"]: to_raw(c, r[c]) for r in rows}
        nn = sorted(set(v for v in vals.values() if v is not None))
        picks = []
        for v in [nn[0], nn[-1]] + nn[1:-1:max(1, len(nn) // 5)] if nn else []:
            if v not in picks: picks.append(v)
        preds = [("isnull", f"{c} IS NULL", lambda x: x is None), ("notnull", f"{c} IS NOT NULL", lambda x: x is not None)]
        for k, v in enumerate(picks[:5]):
            Lt = lit(desc[c], c, v)
            preds += [(f"eq{k}", f"{c} = {Lt}", lambda x, v=v: x is not None and x == v),
                      (f"ne{k}", f"{c} != {Lt}", lambda x, v=v: x is not None and x != v),
                      (f"lt{k}", f"{c} < {Lt}", lambda x, v=v: x is not None and x < v),
                      (f"ge{k}", f"{c} >= {Lt}", lambda x, v=v: x is not None and x >= v),
                      (f"gt{k}", f"{c} > {Lt}", lambda x, v=v: x is not None and x > v),
                      (f"le{k}", f"{c} <= {Lt}", lambda x, v=v: x is not None and x <= v)]
        for pn, where, f in preds:
            want = sorted(i for i, x in vals.items() if f(x))
            try:
                ctl = sorted(int(x) for x in q(f"SELECT id FROM {src} WHERE {where}{settings_sql(OFF)}").split())
            except Exception as e:
                K.error("chdb-control", f"{name}/{c}", pn, e); continue
            if ctl != want:
                K.check("chdb-control-vs-spark", f"{name}/{c}", pn, ctl, want)
                print("table CONTROL", name, c, pn, where[:120], "missing", sorted(set(want) - set(ctl))[:8], "extra", sorted(set(ctl) - set(want))[:8], flush=True)
            for cname, cs in CONFIGS.items():
                try:
                    got = sorted(int(x) for x in q(f"SELECT id FROM {src} WHERE {where}{settings_sql(cs)}").split())
                except Exception as e:
                    K.error(f"chdb-{cname}", f"{name}/{c}", pn, e); continue
                if not K.check(f"chdb-{cname}", f"{name}/{c}", pn, got, ctl):
                    print("FINDING detail", name, c, cname, pn, where[:200], "missing", sorted(set(ctl) - set(got))[:10],
                          "extra", sorted(set(got) - set(ctl))[:10], flush=True)
    print("table", name, "checked", flush=True)
K.summary()
