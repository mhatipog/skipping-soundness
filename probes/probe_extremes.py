"""Type-extreme family (after apache/iceberg#19023): Parquet files whose integer / unsigned / decimal / date columns
hold min, max and sign-bit values, clustered into tiny row groups and pages, read by DataFusion, DuckDB, Polars
and pyarrow.dataset with predicates whose literals sit at, beyond and between the type's extremes.

Two references per check: (1) the same engine over the same rows in memory (isolates pruning / pushdown), and
(2) exact math in Python for integer-vs-integer and integer-vs-half literals (catches rewrites that both paths
share, such as unwrap-cast). Findings print as FINDING <kind> engine writer col | pred | want | got.
"""
import decimal, fractions, math, os, shutil, sys, time
import pyarrow as pa, pyarrow.parquet as pq, pyarrow.dataset as ds, pyarrow.compute as pc
import duckdb, datafusion, polars as pl
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", os.environ.get("TEMP", "/tmp")), "qpext"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
ENGINES = os.environ.get("QP_ENGINES", "duckdb,datafusion,polars,pyarrow").split(",")
print("table versions duckdb", duckdb.__version__, "datafusion", datafusion.__version__, "polars", pl.__version__, "pyarrow", pa.__version__, flush=True)


def sint(k): lo, hi = -2 ** (k - 1), 2 ** (k - 1) - 1; return [lo, lo + 1, -2 ** (k - 2), -2, -1, 0, 1, 2, 2 ** (k - 2), hi - 1, hi]
def uint(k): m = 2 ** k - 1; h = 2 ** (k - 1); return [0, 1, 2, h - 2, h - 1, h, h + 1, m - 1, m]
COLS = {"i8": (pa.int8(), sint(8)), "i16": (pa.int16(), sint(16)), "i32": (pa.int32(), sint(32)), "i64": (pa.int64(), sint(64)),
        "u8": (pa.uint8(), uint(8)), "u16": (pa.uint16(), uint(16)), "u32": (pa.uint32(), uint(32)), "u64": (pa.uint64(), uint(64)),
        "d18": (pa.decimal128(18, 0), [-(10 ** 18 - 1), -1, 0, 1, 2 ** 53 + 1, 10 ** 18 - 1]),
        "d38": (pa.decimal128(38, 0), [-(10 ** 38 - 1), -(2 ** 64), -(2 ** 63) - 1, 0, 2 ** 63, 2 ** 64, 10 ** 38 - 1])}
N, RG = 48, 4


def make_table():
    cols = {"id": pa.array(range(N + 4), pa.int64())}
    for c, (t, vals) in COLS.items():
        v = sorted(vals); col = [v[r * len(v) // N] for r in range(N)] + [None] * 4
        if pa.types.is_decimal(t): col = [None if x is None else decimal.Decimal(x) for x in col]
        cols[c] = pa.array(col, t)
    return pa.table(cols)


MEM = make_table(); ROWS = MEM.to_pylist()
FILES = {}
pq.write_table(MEM, f"{ROOT}/pa.parquet", row_group_size=RG, data_page_size=64, write_page_index=True, write_batch_size=2); FILES["pyarrow"] = f"{ROOT}/pa.parquet"
pq.write_table(MEM, f"{ROOT}/pa_dict.parquet", row_group_size=RG * 3, use_dictionary=True, data_page_version="2.0"); FILES["pyarrow_dict"] = f"{ROOT}/pa_dict.parquet"
dcon = duckdb.connect(); dcon.register("mem", MEM)
dcon.execute(f"COPY mem TO '{ROOT}/duck.parquet' (FORMAT parquet, ROW_GROUP_SIZE {RG})"); FILES["duckdb"] = f"{ROOT}/duck.parquet"
for w, f in FILES.items():
    md = pq.ParquetFile(f).metadata; print("table file", w, "row_groups", md.num_row_groups, "created_by", md.created_by, flush=True)


def lits_for(c):
    t, vals = COLS[c]
    s = set()
    for v in vals: s |= {v - 1, v, v + 1}
    s |= {2 ** 63 - 1, 2 ** 63, 2 ** 64 - 1, 2 ** 64, -(2 ** 63), -(2 ** 63) - 1}
    ints = sorted(x for x in s if abs(x) < 10 ** 38)
    halves = sorted({fractions.Fraction(2 * v + 1, 2) for v in vals} | {fractions.Fraction(-1, 2)})
    return ints, halves


def fmt(x):
    if isinstance(x, fractions.Fraction):
        return str(decimal.Decimal(x.numerator) / decimal.Decimal(x.denominator))
    return str(x)


OPS = [("=", lambda a, b: a == b), ("<>", lambda a, b: a != b), ("<", lambda a, b: a < b), ("<=", lambda a, b: a <= b),
       (">", lambda a, b: a > b), (">=", lambda a, b: a >= b)]


def preds(c):
    ints, halves = lits_for(c)
    out = []
    for kind, ls in (("int", ints), ("half", halves)):
        for k, L in enumerate(ls):
            L2 = ls[(k + 1) % len(ls)]
            for op, fn in OPS: out.append((kind, f"{c} {op} {fmt(L)}", lambda v, L=L, fn=fn: v is not None and fn(v, L)))
            out.append((kind, f"{c} IN ({fmt(L)}, {fmt(L2)})", lambda v, L=L, L2=L2: v is not None and (v == L or v == L2)))
            out.append((kind, f"{c} NOT IN ({fmt(L)}, {fmt(L2)})", lambda v, L=L, L2=L2: v is not None and v != L and v != L2))
            lo, hi = min(L, L2), max(L, L2)
            out.append((kind, f"{c} BETWEEN {fmt(lo)} AND {fmt(hi)}", lambda v, lo=lo, hi=hi: v is not None and lo <= v <= hi))
            out.append((kind, f"NOT ({c} BETWEEN {fmt(lo)} AND {fmt(hi)})", lambda v, lo=lo, hi=hi: v is not None and not lo <= v <= hi))
    return out


def math_truth(c, fn):
    keep = [r["id"] for r in ROWS if fn(None if r[c] is None else int(r[c]))]
    return (len(keep), sum(keep))


# ------------------------------------------------------------------ engines
def eng_duckdb(f):
    con = duckdb.connect(); con.register("m", MEM)
    def run(p, mem):
        src = "m" if mem else f"read_parquet('{f}')"
        r = con.execute(f"SELECT count(*), coalesce(sum(id), 0) FROM {src} WHERE {p}").fetchone(); return (int(r[0]), int(r[1]))
    return run


def eng_datafusion(f):
    cfg = (datafusion.SessionConfig().set("datafusion.execution.parquet.pushdown_filters", "true")
           .set("datafusion.execution.parquet.reorder_filters", "true"))
    ctx = datafusion.SessionContext(cfg); ctx.register_parquet("t", f); ctx.from_arrow(MEM, name="m")
    def run(p, mem):
        r = ctx.sql(f"SELECT count(*) AS n, coalesce(sum(id), 0) AS s FROM {'m' if mem else 't'} WHERE {p}").to_arrow_table().to_pylist()[0]
        return (int(r["n"]), int(r["s"]))
    return run


def eng_polars(f):
    lf, df = pl.scan_parquet(f), pl.from_arrow(MEM)
    def run(p, mem):
        ctx = pl.SQLContext(t=df if mem else lf)
        r = ctx.execute(f"SELECT count(*) AS n, coalesce(sum(id), 0) AS s FROM t WHERE {p}", eager=True).row(0); return (int(r[0]), int(r[1]))
    return run


def eng_pyarrow(f):
    dset = ds.dataset(f)
    def expr(p):  # only simple "col op int" forms; others skipped
        parts = p.split(" ")
        if len(parts) != 3 or parts[1] not in ("=", "<>", "<", "<=", ">", ">=") or "." in parts[2]: return None
        c, op, L = parts[0], parts[1], int(parts[2])
        if not -(2 ** 63) <= L < 2 ** 64: return None
        fld = pc.field(c); s = pa.scalar(L, pa.uint64() if L >= 2 ** 63 else pa.int64())
        return {"=": fld == s, "<>": fld != s, "<": fld < s, "<=": fld <= s, ">": fld > s, ">=": fld >= s}[op]
    def run(p, mem):
        e = expr(p)
        if e is None: raise LookupError("skip")
        t = MEM.filter(e) if mem else dset.to_table(filter=e)
        ids = t.column("id").to_pylist(); return (len(ids), sum(ids))
    return run


ENG = {"duckdb": eng_duckdb, "datafusion": eng_datafusion, "polars": eng_polars, "pyarrow": eng_pyarrow}
total = wrong = 0
counts = {}
T0 = time.time()
for w, f in FILES.items():
    for en in ENGINES:
        run = ENG[en](f)
        for c in COLS:
            for kind, p, fn in preds(c):
                truth = math_truth(c, fn)
                try: ref = run(p, True)
                except LookupError: continue
                except Exception as e:  # noqa: BLE001
                    ref = ("error", type(e).__name__)
                try: got = run(p, False)
                except Exception as e:  # noqa: BLE001
                    got = ("error", str(e).split("\n")[0][:140])
                total += 1
                bad = []
                if not (isinstance(ref, tuple) and ref and ref[0] == "error"):
                    if got != ref: bad.append("scan_vs_mem")
                    elif ref != truth and kind == "int": bad.append("math")
                    elif ref != truth and kind == "half": bad.append("math_half")
                elif not (isinstance(got, tuple) and got and got[0] == "error"):
                    if got != truth: bad.append("scan_vs_math(mem errors)")
                if bad:
                    wrong += 1; key = (en, bad[0], c); counts[key] = counts.get(key, 0) + 1
                    if counts[key] <= 6:
                        print("FINDING", bad[0], en, w, c, "|", p, "| truth", truth, "| mem", ref, "| scan", got, flush=True)
        print("table", w, en, "checks", total, "wrong", wrong, f"t={int(time.time() - T0)}s", flush=True)
print("SUMMARY checks", total, "wrong", wrong, flush=True)
for k, v in sorted(counts.items()): print("SUMMARY", k, v, flush=True)
print("done", flush=True)
