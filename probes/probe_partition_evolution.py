"""Iceberg partition evolution x schema evolution, across readers.

Predictions written before the run (from how each reader projects filters onto per-spec partition values):
  P1 a reader that casts a BIGINT literal to the INT type of an old spec's partition value will wrap
     3000000000 to -1294967296 and return the old row with k = -1294967296 (wrong extra row), or prune
     everything above INT max (missing rows).
  P2 bucket after int->long promotion must hash identically (spec: ints hash as longs); a reader that hashes
     the literal in the promoted width only differently would drop old files.
  P3 truncate(10) after promotion: old partition values are INT, literal is BIGINT.
  P4 day -> hour -> dropped -> bucket -> identity: each spec projects the timestamp filter differently;
     microsecond boundaries at the end of a day are the risk.
  P5 rename the partition source, then add a NEW column with the old name: a reader resolving partition
     values by NAME instead of source id returns old rows for `region = 'EU'`.
  P6 decimal(9,2) -> decimal(18,2) with identity partition: old partition values are stored as decimal(9,2).
  P7 partition on a nested field, then rename the field.
  P8 v1 table: partition field dropped (void transform); filters on the column must still return rows.
Readers: Spark 4.0.1 + Iceberg 1.12.0 (reference, full-decode gate), Trino 484, DuckDB 2.0 iceberg,
pyiceberg 0.12, Polars 2.1 (through pyiceberg metadata).
"""
import datetime as dt, os, shutil, subprocess, sys, traceback
from decimal import Decimal
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "trino==0.340.0"], check=False)
import qp_common as K

ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qppe"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
TS = lambda s: dt.datetime.fromisoformat(s)
D = Decimal

# ------------------------------------------------------------------ table definitions
# Each table: ddl, steps [("sql", text) | ("rows", [dict...])], column types for literals, predicates.
# Predicate: (name, [(col, op, value)], joined by AND). ops: = <> > >= < <= in isnull notnull
T = {}
T["p1_promote_identity"] = dict(
    ddl="id INT, k INT", part="PARTITIONED BY (k)", types={"k": "int"},
    steps=[("rows", [dict(id=1, k=1), dict(id=2, k=-1294967296), dict(id=3, k=2147483647), dict(id=4, k=-2147483648)]),
           ("sql", "ALTER TABLE {t} ALTER COLUMN k TYPE BIGINT"),
           ("rows", [dict(id=5, k=3000000000), dict(id=6, k=-3000000000), dict(id=7, k=2147483648), dict(id=8, k=1)])],
    preds=[("eq_big", [("k", "=", 3000000000)]), ("eq_wrapped", [("k", "=", -1294967296)]),
           ("gt_intmax", [("k", ">", 2147483647)]), ("ge_intmax", [("k", ">=", 2147483647)]),
           ("lt_intmin", [("k", "<", -2147483648)]), ("in_mix", [("k", "in", [3000000000, 1])]),
           ("ne_1", [("k", "<>", 1)]), ("range", [("k", ">=", 2147483647), ("k", "<=", 3000000000)]),
           ("le_neg_big", [("k", "<=", -3000000000)])])
T["p2_promote_bucket"] = dict(T["p1_promote_identity"], part="PARTITIONED BY (bucket(8, k))")
T["p3_promote_truncate"] = dict(
    T["p1_promote_identity"], part="PARTITIONED BY (truncate(10, k))",
    steps=[("rows", [dict(id=1, k=1), dict(id=2, k=-1294967296), dict(id=3, k=2147483647), dict(id=4, k=-2147483640)]),
           ("sql", "ALTER TABLE {t} ALTER COLUMN k TYPE BIGINT"),
           ("rows", [dict(id=5, k=3000000000), dict(id=6, k=-3000000000), dict(id=7, k=2147483648), dict(id=8, k=1)])])
T["p4_spec_chain"] = dict(
    ddl="id INT, ts TIMESTAMP_NTZ, cat STRING", part="PARTITIONED BY (days(ts))", types={"ts": "ts", "cat": "str", "id": "int"},
    steps=[("rows", [dict(id=1, ts=TS("2020-01-01 23:59:59.999999"), cat="a"), dict(id=2, ts=TS("2020-01-02 00:00:00"), cat="b")]),
           ("sql", "ALTER TABLE {t} REPLACE PARTITION FIELD days(ts) WITH hours(ts)"),
           ("rows", [dict(id=3, ts=TS("2020-01-01 10:30:00"), cat="a"), dict(id=4, ts=TS("2020-01-01 23:59:59.999999"), cat="b")]),
           ("sql", "ALTER TABLE {t} DROP PARTITION FIELD hours(ts)"),
           ("rows", [dict(id=5, ts=TS("2020-01-02 00:00:00.000001"), cat="a")]),
           ("sql", "ALTER TABLE {t} ADD PARTITION FIELD bucket(4, id)"),
           ("rows", [dict(id=6, ts=TS("2020-01-01 11:00:00"), cat="b"), dict(id=7, ts=TS("2019-12-31 23:59:59"), cat="a")]),
           ("sql", "ALTER TABLE {t} ADD PARTITION FIELD cat"),
           ("rows", [dict(id=8, ts=TS("2020-01-01 23:00:00"), cat="b"), dict(id=9, ts=TS("2020-01-02 00:59:59"), cat="c")])],
    preds=[("ge_day2", [("ts", ">=", TS("2020-01-02 00:00:00"))]), ("lt_11", [("ts", "<", TS("2020-01-01 11:00:00"))]),
           ("eq_lastmicro", [("ts", "=", TS("2020-01-01 23:59:59.999999"))]), ("cat_b", [("cat", "=", "b")]),
           ("id_7", [("id", "=", 7)]), ("window", [("ts", ">", TS("2020-01-01 23:00:00")), ("ts", "<", TS("2020-01-02 01:00:00"))]),
           ("le_day1_end", [("ts", "<=", TS("2020-01-01 23:59:59.999999"))]), ("cat_in", [("cat", "in", ["a", "c"])]),
           ("gt_day2_0", [("ts", ">", TS("2020-01-02 00:00:00"))])])
T["p5_rename_readd"] = dict(
    ddl="id INT, region STRING", part="PARTITIONED BY (region)", types={"region": "str", "area": "str"},
    steps=[("rows", [dict(id=1, region="EU"), dict(id=2, region="US")]),
           ("sql", "ALTER TABLE {t} RENAME COLUMN region TO area"),
           ("rows", [dict(id=3, area="EU"), dict(id=4, area="APAC")]),
           ("sql", "ALTER TABLE {t} ADD COLUMN region STRING"),
           ("rows", [dict(id=5, area="US", region="EU"), dict(id=6, area="EU", region=None)])],
    final_cols=["area", "region"],
    preds=[("area_eu", [("area", "=", "EU")]), ("region_eu", [("region", "=", "EU")]), ("region_null", [("region", "isnull", None)]),
           ("area_us", [("area", "=", "US")]), ("region_notnull", [("region", "notnull", None)]), ("area_ne_eu", [("area", "<>", "EU")])])
T["p6_decimal_widen"] = dict(
    ddl="id INT, m DECIMAL(9,2)", part="PARTITIONED BY (m)", types={"m": "dec"},
    steps=[("rows", [dict(id=1, m=D("1.50")), dict(id=2, m=D("-9999999.99")), dict(id=3, m=D("9999999.99"))]),
           ("sql", "ALTER TABLE {t} ALTER COLUMN m TYPE DECIMAL(18,2)"),
           ("rows", [dict(id=4, m=D("12345678901.23")), dict(id=5, m=D("1.50")), dict(id=6, m=D("-10000000.00"))])],
    preds=[("eq_150", [("m", "=", D("1.50"))]), ("gt_old_max", [("m", ">", D("9999999.99"))]), ("eq_big", [("m", "=", D("12345678901.23"))]),
           ("lt_0", [("m", "<", D("0"))]), ("lt_old_min", [("m", "<", D("-9999999.99"))]), ("ge_old_max", [("m", ">=", D("9999999.99"))])])
T["p7_nested_rename"] = dict(
    ddl="id INT, s STRUCT<x: INT, y: STRING>", part="PARTITIONED BY (s.x)", types={"s.x2": "int", "s.y": "str"},
    steps=[("rows", [dict(id=1, s=(1, "a")), dict(id=2, s=(2, "b"))]),
           ("sql", "ALTER TABLE {t} RENAME COLUMN s.x TO x2"),
           ("rows", [dict(id=3, s=(1, "c")), dict(id=4, s=(3, "d"))])],
    final_cols=["s"],
    preds=[("x2_eq1", [("s.x2", "=", 1)]), ("x2_gt1", [("s.x2", ">", 1)]), ("x2_in", [("s.x2", "in", [2, 3])]), ("y_eq_c", [("s.y", "=", "c")])])
T["p8_v1_void"] = dict(
    ddl="id INT, k INT", part="PARTITIONED BY (k)", types={"k": "int"}, props={"format-version": "1"},
    steps=[("rows", [dict(id=1, k=1), dict(id=2, k=2)]),
           ("sql", "ALTER TABLE {t} DROP PARTITION FIELD k"),
           ("rows", [dict(id=3, k=1), dict(id=4, k=3)]),
           ("sql", "ALTER TABLE {t} ADD PARTITION FIELD bucket(2, k)"),
           ("rows", [dict(id=5, k=2)])],
    preds=[("k_eq1", [("k", "=", 1)]), ("k_gt1", [("k", ">", 1)]), ("k_in", [("k", "in", [2, 3])]), ("k_ne2", [("k", "<>", 2)])])


def logical_rows(spec):
    """Final logical rows (id -> {col: value}) after all steps, by the final column names."""
    rows = []
    for kind, payload in spec["steps"]:
        if kind == "rows":
            rows.extend(payload)
    out = []
    for r in rows:
        d = dict(r)
        if "region" in d and spec is T["p5_rename_readd"] and "area" not in d:
            d = {"id": d["id"], "area": d["region"], "region": None}  # renamed: old region values live in area
        if spec is T["p7_nested_rename"]:
            d = {"id": d["id"], "s.x2": d["s"][0], "s.y": d["s"][1]}
        out.append(d)
    return out


def value_of(row, col):
    return row.get(col)


def pred_py(conj):
    def f(row):
        for col, op, v in conj:
            x = value_of(row, col)
            if op == "isnull":
                if x is not None: return False
                continue
            if op == "notnull":
                if x is None: return False
                continue
            if x is None: return False
            ok = {"=": x == v if op == "=" else None}
            if op == "=": ok = x == v
            elif op == "<>": ok = x != v
            elif op == ">": ok = x > v
            elif op == ">=": ok = x >= v
            elif op == "<": ok = x < v
            elif op == "<=": ok = x <= v
            elif op == "in": ok = x in v
            if not ok: return False
        return True
    return f


def lit(engine, typ, v):
    if typ in ("int",):
        return str(v)
    if typ == "str":
        return "'" + v + "'"
    if typ == "dec":
        return f"CAST('{v}' AS DECIMAL(18,2))" if engine != "py" else str(v)
    if typ == "ts":
        s = v.isoformat(sep=" ", timespec="microseconds")
        if engine == "spark": return f"TIMESTAMP_NTZ '{s}'"
        if engine == "py": return "'" + v.isoformat(timespec="microseconds") + "'"
        return f"TIMESTAMP '{s}'"
    raise ValueError(typ)


def render(engine, conj, types):
    parts = []
    for col, op, v in conj:
        typ = types.get(col, "int")
        if op == "isnull": parts.append(f"{col} IS NULL"); continue
        if op == "notnull": parts.append(f"{col} IS NOT NULL"); continue
        if op == "in":
            parts.append(f"{col} IN ({', '.join(lit(engine, typ, x) for x in v)})"); continue
        o = {"=": "==", "<>": "!="}.get(op, op) if engine == "py" else op
        parts.append(f"{col} {o} {lit(engine, typ, v)}")
    return " AND ".join(parts)


def sql_value(typ, v):
    if v is None:
        return "NULL"
    if typ == "ts": return lit("spark", typ, v)
    if typ == "dec": return f"CAST('{v}' AS DECIMAL(18,2))"
    if typ == "str": return "'" + v + "'"
    return str(v)


# ------------------------------------------------------------------ build with Spark + Iceberg
print("jvm spark java", K.use_java(21) or K.use_java(17), flush=True)
spark = K.spark_iceberg(ROOT)
print("spark", spark.version, flush=True)
spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
built = {}
for name, spec in T.items():
    t = f"hc.db.{name}"
    props = {"format-version": "2", **spec.get("props", {})}
    pstr = ", ".join(f"'{k}'='{v}'" for k, v in props.items())
    try:
        spark.sql(f"CREATE TABLE {t} ({spec['ddl']}) USING iceberg {spec['part']} TBLPROPERTIES ({pstr})")
        for kind, payload in spec["steps"]:
            if kind == "sql":
                spark.sql(payload.format(t=t))
                continue
            cols = [c for c in payload[0].keys()]
            vals = []
            for r in payload:
                vv = []
                for c in cols:
                    if c == "s":
                        vv.append(f"named_struct('{ 'x' if 'x2' not in str(spark.table(t).schema) else 'x2'}', {r['s'][0]}, 'y', '{r['s'][1]}')")
                    else:
                        vv.append(sql_value(spec["types"].get(c, "int"), r[c]))
                vals.append("(" + ", ".join(vv) + ")")
            spark.sql(f"INSERT INTO {t} ({', '.join(cols)}) VALUES " + ", ".join(vals))
    except Exception as e:
        K.require(False, f"{name} build: {K.err(e)}"); continue
    specs = sorted({r[0] for r in spark.sql(f"SELECT spec_id FROM {t}.files").collect()})
    nspec = sum(1 for k, _ in spec["steps"] if k == "sql" and "PARTITION FIELD" in _) + 1
    if not K.require(len(specs) >= min(2, nspec), f"{name}: files span specs {specs}"):
        continue
    m, md = K.latest_metadata(f"{ROOT}/hwh/db/{name}")
    print("table", name, "specs_in_files", specs, "spec_count", len(md.get("partition-specs", [])), "format", md["format-version"], flush=True)
    rows = logical_rows(spec)
    sel_cols = [c for c in spec["types"]]
    want_full = sorted(tuple([r["id"]] + [r.get(c) for c in sel_cols]) for r in rows)
    got_full = sorted(tuple(x) for x in spark.sql(f"SELECT id, {', '.join(sel_cols)} FROM {t}").collect())
    if not K.require(got_full == want_full, f"{name}: Spark full decode equals logical rows ({got_full[:4]} vs {want_full[:4]})"):
        continue
    preds = [(pn, conj, sorted(r["id"] for r in rows if pred_py(conj)(r))) for pn, conj in spec["preds"]]
    K.run_checks("spark", name, [(pn, render("spark", c, spec["types"]), w) for pn, c, w in preds],
                 lambda s, t=t: [r[0] for r in spark.sql(f"SELECT id FROM {t} WHERE {s}").collect()])
    built[name] = dict(meta=m, loc=md["location"], preds=preds, types=spec["types"], sel=sel_cols, want_full=want_full)
spark.stop()


def run_reader(engine, runner_full, runner_ids, render_engine):
    for name, b in built.items():
        try:
            got = sorted(tuple(x) for x in runner_full(name, b))
        except Exception as e:
            K.error(engine, name, "full_decode", e); continue
        if not K.decode_gate(engine, name, got, b["want_full"]):
            continue
        K.run_checks(engine, name, [(pn, render(render_engine, c, b["types"]), w) for pn, c, w in b["preds"]],
                     lambda s, name=name, b=b: runner_ids(name, b, s))


# ------------------------------------------------------------------ pyiceberg / Polars / DuckDB
try:
    from pyiceberg.table import StaticTable
    import pyiceberg
    print("polars pyiceberg", pyiceberg.__version__, flush=True)

    def flat(rec, cols):
        out = [rec["id"]]
        for c in cols:
            if c.startswith("s."):
                out.append((rec["s"] or {}).get(c[2:]))
            else:
                out.append(rec[c])
        return tuple(out)
    run_reader("pyiceberg",
               lambda n, b: [flat(r, b["sel"]) for r in StaticTable.from_metadata(b["meta"]).scan().to_arrow().to_pylist()],
               lambda n, b, s: [r["id"] for r in StaticTable.from_metadata(b["meta"]).scan(row_filter=s, selected_fields=("id",)).to_arrow().to_pylist()],
               "py")
except Exception:
    print("polars pyiceberg block crashed", traceback.format_exc().splitlines()[-1][:300], flush=True)

try:
    import duckdb
    con = duckdb.connect(); con.execute("INSTALL iceberg; LOAD iceberg; SET TimeZone='UTC';")
    print("polars duckdb", duckdb.__version__, flush=True)
    run_reader("duckdb",
               lambda n, b: con.execute(f"SELECT id, {', '.join(b['sel'])} FROM iceberg_scan('{b['meta']}')").fetchall(),
               lambda n, b, s: [r[0] for r in con.execute(f"SELECT id FROM iceberg_scan('{b['meta']}') WHERE {s}").fetchall()],
               "sql")
except Exception:
    print("polars duckdb block crashed", traceback.format_exc().splitlines()[-1][:300], flush=True)

try:
    import polars as pl
    print("polars version", pl.__version__, flush=True)

    def pl_full(n, b):
        df = pl.scan_iceberg(b["meta"]).collect()
        out = []
        for r in df.to_dicts():
            out.append(tuple([r["id"]] + [((r["s"] or {}).get(c[2:]) if c.startswith("s.") else r[c]) for c in b["sel"]]))
        return out

    def pl_ids(n, b, s):
        return pl.scan_iceberg(b["meta"]).filter(pl.sql_expr(s)).select("id").collect()["id"].to_list()
    run_reader("polars", pl_full, pl_ids, "sql")
except Exception:
    print("polars polars block crashed", traceback.format_exc().splitlines()[-1][:300], flush=True)

# ------------------------------------------------------------------ Trino 484
try:
    print("jvm trino java", K.use_java(25), flush=True)
    q = K.trino_iceberg(ROOT)
    for name, b in list(built.items()):
        try:
            q(f"CALL iceberg.system.register_table(schema_name => 'qp', table_name => '{name}', table_location => '{b['loc']}', "
              f"metadata_file_name => '{os.path.basename(b['meta'])}')")
        except Exception as e:
            K.error("trino", name, "register", e)
    run_reader("trino",
               lambda n, b: q(f"SELECT id, {', '.join(b['sel'])} FROM iceberg.qp.{n}"),
               lambda n, b, s: [r[0] for r in q(f"SELECT id FROM iceberg.qp.{n} WHERE {s}")],
               "sql")
except Exception:
    print("jvm trino block crashed", traceback.format_exc().splitlines()[-1][:300], flush=True)

K.summary()
