"""ClickHouse (chDB) Parquet reader over the fixtures of probe_parquet_o9.py.

probe_parquet_o9.py checks the fixtures' metadata first, so a wrong answer here is the reader's.
Three-way differential per predicate:
  oracle   Python over pyarrow-decoded values (pyarrow and DuckDB agree on every column)
  control  chDB with all Parquet pushdown / PREWHERE / condition cache off
  configs  chDB default, pushdown variants (bloom, page index, alternate reader) that exist in this version
FINDING  = a config disagrees with the control (pushdown bug).
CONTROL  = control disagrees with the oracle (decode or semantics, e.g. Date32 range).
Literals are CAST('...' AS <described type>) and strings use unhex(), so quoting cannot cause a mismatch.
"""
import datetime as dt, os, subprocess, sys, time, traceback
from decimal import Decimal
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "chdb", "datafusion==55.0.0", "fastparquet"],
               check=False)
import qp_common as K
import probe_parquet_o9 as P
import pyarrow.parquet as pq
import chdb

ROOT = P.ROOT
VALS_PER_COL = int(os.environ.get("QP_VALS", "6"))


def q(sql, fmt="CSV"):
    return str(chdb.query(sql, fmt))


print("table chdb", chdb.__version__, "clickhouse", q("SELECT version()").strip(), flush=True)
have = set(l.strip().strip('"') for l in q("SELECT name FROM system.settings WHERE name ILIKE '%parquet%' OR name IN "
                                          "('optimize_move_to_prewhere','use_query_condition_cache','query_plan_optimize_prewhere',"
                                          "'optimize_use_implicit_projections','use_skip_indexes','session_timezone')").splitlines() if l.strip())
print("table settings_parquet", sorted(n for n in have if "parquet" in n)[:80], flush=True)
default_v3 = q("SELECT value FROM system.settings WHERE name='input_format_parquet_use_native_reader_v3'").strip().strip('"')


def S(**kw):
    return {k: v for k, v in kw.items() if k in have}


OFF = S(input_format_parquet_filter_push_down=0, input_format_parquet_bloom_filter_push_down=0,
        input_format_parquet_page_filter_push_down=0, optimize_move_to_prewhere=0, query_plan_optimize_prewhere=0,
        use_query_condition_cache=0, input_format_parquet_enable_row_group_prefetch=0)
CONFIGS = {"default": {}}
CONFIGS["all_push"] = S(input_format_parquet_filter_push_down=1, input_format_parquet_bloom_filter_push_down=1,
                        input_format_parquet_page_filter_push_down=1, optimize_move_to_prewhere=1, use_query_condition_cache=0)
if "input_format_parquet_use_native_reader_v3" in have:
    CONFIGS["other_reader"] = dict(CONFIGS["all_push"], input_format_parquet_use_native_reader_v3=0 if default_v3 in ("1", "true") else 1)
CONFIGS = {k: v for k, v in CONFIGS.items() if k == "default" or v}
print("table configs", {k: v for k, v in CONFIGS.items()}, "control", OFF, flush=True)


def settings_sql(d):
    base = {"session_timezone": "'UTC'"} if "session_timezone" in have else {}
    items = {**base, **{k: v for k, v in d.items()}}
    return " SETTINGS " + ", ".join(f"{k}={v}" for k, v in items.items()) if items else ""


def inner_type(t):
    t = t.strip()
    while t.startswith(("Nullable(", "LowCardinality(")):
        t = t[t.index("(") + 1:-1]
    return t


def fmt_lit(chtype, col_arrow_type, raw):
    t = inner_type(chtype)
    import pyarrow as pa
    if t.startswith(("String", "FixedString")):
        return f"unhex('{raw.hex()}')"
    if t.startswith("Bool"):
        return "true" if raw else "false"
    if pa.types.is_decimal(col_arrow_type):
        s = format(Decimal(raw).scaleb(-col_arrow_type.scale), "f")
    elif pa.types.is_date(col_arrow_type):
        s = (dt.date(1970, 1, 1) + dt.timedelta(days=raw)).isoformat()
    elif pa.types.is_timestamp(col_arrow_type):
        per = {"s": 1, "ms": 1000, "us": 10**6, "ns": 10**9}[col_arrow_type.unit]
        sec, frac = divmod(raw, per)
        base = dt.datetime(1970, 1, 1) + dt.timedelta(seconds=sec)
        digits = {"s": 0, "ms": 3, "us": 6, "ns": 9}[col_arrow_type.unit]
        s = base.strftime("%Y-%m-%d %H:%M:%S") + (("." + str(frac).rjust(digits, "0")) if digits else "")
    elif isinstance(raw, float):
        s = "inf" if raw == float("inf") else "-inf" if raw == float("-inf") else repr(raw)
    else:
        s = str(raw)
    return f"CAST('{s}' AS {t})"


def pick_values(vals):
    nn = [(i, v) for i, v in enumerate(vals) if v is not None and not P.isnan(v)]
    if not nn:
        return []
    srt = sorted(set(v for _, v in nn))
    chosen = [srt[0], srt[-1]]
    for pos in (0, P.RG - 1, P.RG, 2 * P.RG - 1, 2 * P.RG, len(vals) - 1):
        if pos < len(vals) and vals[pos] is not None and not P.isnan(vals[pos]):
            chosen.append(vals[pos])
    chosen.append(srt[len(srt) // 2])
    out = []
    for v in chosen:
        if v not in out:
            out.append(v)
    return out[:VALS_PER_COL + 2]


def preds_for(name, chtype, atype, vals):
    ids = list(range(len(vals)))
    out = [("isnull", f"{name} IS NULL", [i for i in ids if vals[i] is None]),
           ("notnull", f"{name} IS NOT NULL", [i for i in ids if vals[i] is not None])]
    pv = pick_values(vals)
    for k, v in enumerate(pv):
        L = fmt_lit(chtype, atype, v)
        nn = lambda f: [i for i in ids if vals[i] is not None and not P.isnan(vals[i]) and f(vals[i])]
        nanok = lambda f: [i for i in ids if vals[i] is not None and f(vals[i])]
        out += [(f"eq{k}", f"{name} = {L}", nn(lambda x: x == v)),
                (f"ne{k}", f"{name} != {L}", nanok(lambda x: P.isnan(x) or x != v)),
                (f"lt{k}", f"{name} < {L}", nn(lambda x: x < v)),
                (f"le{k}", f"{name} <= {L}", nn(lambda x: x <= v)),
                (f"gt{k}", f"{name} > {L}", nn(lambda x: x > v)),
                (f"ge{k}", f"{name} >= {L}", nn(lambda x: x >= v))]
    if len(pv) >= 2:
        L0, L1 = fmt_lit(chtype, atype, pv[0]), fmt_lit(chtype, atype, pv[1])
        out += [("in01", f"{name} IN ({L0}, {L1})", [i for i in ids if vals[i] is not None and not P.isnan(vals[i]) and vals[i] in (pv[0], pv[1])]),
                ("notin01", f"{name} NOT IN ({L0}, {L1})", [i for i in ids if vals[i] is not None and (P.isnan(vals[i]) or vals[i] not in (pv[0], pv[1]))])]
    return out


def ids_of(path, where, settings):
    res = q(f"SELECT id FROM file('{path}', Parquet) WHERE {where} ORDER BY id{settings_sql(settings)}")
    return [int(x) for x in res.split()]


t0 = time.time()
writers = [w for w in P.WRITERS if not os.environ.get("QP_WRITERS") or w[0] in os.environ["QP_WRITERS"].split(",")]
control_bad = {}
for wname, fn in writers:
    path = os.path.join(ROOT, wname + ".parquet")
    try:
        fn(path)
    except Exception as e:
        K.require(False, f"{wname} write: {K.err(e)}"); continue
    try:
        back = pq.read_table(path)
    except Exception as e:
        K.require(False, f"{wname}: pyarrow cannot read the fixture ({K.err(e)[:80]})"); continue
    try:
        desc = {r.split("\t")[0]: r.split("\t")[1].replace("\\'", "'") for r in q(f"DESCRIBE file('{path}', Parquet)", "TSV").splitlines() if r}
    except Exception as e:
        K.require(False, f"{wname} describe: {K.err(e)}"); continue
    if not K.require(int(q(f"SELECT count() FROM file('{path}', Parquet)")) == P.N, f"{wname}: chDB row count"):
        continue
    print("table", wname, "types", {k: inner_type(v) for k, v in desc.items()}, flush=True)
    for name in back.column_names:
        if name == "id" or name not in desc or (os.environ.get("QP_COLS") and name not in os.environ["QP_COLS"].split(",")):
            continue
        atype = back.schema.field(name).type
        if "Float16" in str(atype) or str(atype) == "halffloat":
            pass
        vals = P.raw_values(back.column(name).combine_chunks(), None)
        try:
            preds = preds_for(name, desc[name], atype, vals)
        except Exception as e:
            K.error("harness", f"{wname}/{name}", "preds", e); continue
        for pn, where, want in preds:
            try:
                ctl = ids_of(path, where, OFF)
            except Exception as e:
                K.error("chdb-control", f"{wname}/{name}", pn, e); continue
            if ctl != want:
                control_bad.setdefault((wname, name), []).append(pn)
                if len(control_bad[(wname, name)]) <= 2:
                    print("table CONTROL", wname, name, pn, where[:160], "got", ctl[:8], len(ctl), "want", want[:8], len(want), flush=True)
            for cname, cs in CONFIGS.items():
                try:
                    got = ids_of(path, where, cs)
                except Exception as e:
                    K.error(f"chdb-{cname}", f"{wname}/{name}", pn, e); continue
                if not K.check(f"chdb-{cname}", f"{wname}/{name}", pn, got, ctl):
                    print("FINDING detail", wname, name, cname, pn, where[:200], "missing", sorted(set(ctl) - set(got))[:10],
                          "extra", sorted(set(got) - set(ctl))[:10], flush=True)
    print("table", wname, "done in", round(time.time() - t0), "s", flush=True)
for (w, n), pns in sorted(control_bad.items()):
    print("SUMMARY control_vs_oracle", w, n, len(pns), ",".join(pns)[:300], flush=True)
K.summary()
