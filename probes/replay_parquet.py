"""Historical replay of the metadata-soundness check (O9) on Parquet and Delta writers from the corpus.

For each corpus writer bug, install the newest release of that writer published before the fix date, write
  (a) the fixed generic edge table (probe_parquet_o9.TABLE, unchanged), and
  (b) the shape from the bug report,
then audit the files with the current decoders: Parquet footer statistics, column index and Bloom filters
(probe_parquet_o9.audit), Delta add.stats (delta_audit), DuckDB RETURN_STATS (returned summary vs data).
Detection = at least one FINDING for that file. Generic detection is the number the paper reports for the check;
targeted detection shows the check sees the bug once the triggering data is present.
QP_CASES selects bug ids (comma list).
"""
import json, os, shutil, subprocess, sys, textwrap, traceback, urllib.request
from decimal import Decimal
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pyarrow as pa, pyarrow.feather as feather, pyarrow.parquet as pq
import probe_parquet_o9 as O
import qp_common as K

ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "replay_pq"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
CASES = [  # bug, package, fix date, targeted shape
    ("polars#7842", "polars", "2023-03-29", "ints_rg"),
    ("polars#15323", "polars", "2024-06-07", "u64"),
    ("polars#25965", "polars", "2026-01-08", "i128"),
    ("polars#29347", "polars", "2026-09-17", "dec24"),
    ("arrow#15042", "pyarrow", "2023-01-11", "dict_chunks"),
    ("delta-rs#1670", "deltalake", "2023-09-27", "date32"),
    ("duckdb#23504", "duckdb", "2026-07-28", "dec38_rs"),
]
EXTRA = {"deltalake": "pyarrow<15 numpy<2", "polars": "", "pyarrow": "numpy<2", "duckdb": ""}


def version_before(pkg, date):
    d = json.load(urllib.request.urlopen(f"https://pypi.org/pypi/{pkg}/json", timeout=60))
    best = None
    for v, files in d["releases"].items():
        if not files or any(x in v for x in ("a", "b", "rc", "dev", "post")):
            continue
        t = min(f["upload_time"] for f in files)
        wheel = any(("aarch64" in f["filename"] or "none-any" in f["filename"]) and
                    ("cp311" in f["filename"] or "abi3" in f["filename"] or "py3-none" in f["filename"]) for f in files)
        if t[:10] < date and wheel and (best is None or t > best[1]):
            best = (v, t[:10])
    return best


def venv(pkg, ver, extra):
    path = f"{ROOT}/venv-{pkg}-{ver}"
    if not os.path.exists(path):
        subprocess.run([sys.executable, "-m", "venv", path], check=True)
        args = [f"{path}/bin/pip", "install", "-q", "--disable-pip-version-check", f"{pkg}=={ver}"] + (extra.split() if extra else [])
        r = subprocess.run(args, capture_output=True, text=True)
        if r.returncode:
            raise RuntimeError("pip: " + r.stderr.strip().splitlines()[-1][:300])
    return f"{path}/bin/python"


WRITER = textwrap.dedent(r'''
import json, os, sys
pkg, mode, shape, src, out = sys.argv[1:6]
dropped = []
if pkg == "polars":
    import polars as pl
    if mode == "generic":
        try:
            df = pl.read_ipc(src)
        except Exception:
            df = pl.read_parquet(src.replace(".arrow", ".parquet"))  # old Polars cannot map newer IPC buffers
        for c in list(df.columns):
            try:
                df.select(c).write_parquet(out + ".probe.parquet")
            except Exception:
                df = df.drop(c); dropped.append(c)
        df.write_parquet(out, row_group_size=2000, statistics=True)
    elif shape == "ints_rg":
        pl.DataFrame({"c": list(range(1, 150001))}).write_parquet(out, statistics=True)
    elif shape == "u64":
        import random
        random.seed(7)
        pl.DataFrame({"c1": list(range(100000)), "c2": [random.randint(0, 2**64 - 1) for _ in range(100000)]},
                     schema=[("c1", pl.UInt64), ("c2", pl.UInt64)]).write_parquet(out, statistics=True, row_group_size=1000)
    elif shape == "i128":
        pl.DataFrame({"x": pl.Series([-1, 1, 5, -7, 2**100, -2**100], dtype=pl.Int128)}).write_parquet(out, statistics=True)
    elif shape == "dec24":
        from decimal import Decimal as D
        step = 2 * 10**12 // 200000
        vals = [D(-10**12 + i * step).scaleb(-4) for i in range(200000)]
        pl.DataFrame({"d": pl.Series(vals, dtype=pl.Decimal(24, 4))}).write_parquet(out, row_group_size=200001)
elif pkg == "pyarrow":
    import pyarrow as pa, pyarrow.parquet as pq, pyarrow.feather as feather
    if mode == "generic":
        t = feather.read_table(src)
        for c in list(t.column_names):
            try:
                pq.write_table(t.select([c]), out + ".probe.parquet")
            except Exception:
                t = t.drop([c]); dropped.append(c)
        pq.write_table(t, out, row_group_size=2000)
    elif shape == "dict_chunks":
        a1 = pa.array(["rusty", "sean", "aa"]).dictionary_encode(); a2 = pa.array(["zzz", "frank"]).dictionary_encode()
        t = pa.Table.from_batches([pa.record_batch([a1], names=["f"]), pa.record_batch([a2], names=["f"])])
        t = t.unify_dictionaries()  # as in the report; without it the bug does not occur
        with pq.ParquetWriter(out, t.schema) as w:
            w.write_table(t)
elif pkg == "deltalake":
    import pyarrow as pa, pyarrow.feather as feather, datetime as dt
    from deltalake import write_deltalake
    if mode == "generic":
        t = feather.read_table(src)
        for c in list(t.column_names):
            try:
                write_deltalake(out + "_probe_" + c, t.select([c]))
            except Exception:
                t = t.drop([c]); dropped.append(c)
        write_deltalake(out, t)
    elif shape == "date32":
        d0 = dt.date(1992, 1, 1)
        write_deltalake(out, pa.table({"d": pa.array([d0 + dt.timedelta(days=i * 7) for i in range(400)], pa.date32()),
                                        "i": pa.array(range(400), pa.int64())}))
elif pkg == "duckdb":
    import duckdb
    con = duckdb.connect()
    if mode == "generic":
        q = f"SELECT * FROM read_parquet('{src}')"
    else:
        q = ("SELECT CASE WHEN i >= 250000 AND i % 1000 = 999 THEN CAST(-123456789.0123456789 AS DECIMAL(38,10)) "
             "ELSE CAST(5 AS DECIMAL(38,10)) END AS d, i FROM range(300000) t(i)")
    try:
        rows = con.execute(f"COPY ({q}) TO '{out}' (FORMAT parquet, ROW_GROUP_SIZE 100000, RETURN_STATS true)").fetchall()
        desc = [d[0] for d in con.description]
        json.dump({"cols": desc, "rows": [[str(x) for x in r] for r in rows]}, open(out + ".return_stats.json", "w"))
    except Exception as e:
        con.execute(f"COPY ({q}) TO '{out}' (FORMAT parquet, ROW_GROUP_SIZE 100000)")
        print("NO_RETURN_STATS", str(e)[:200])
print("WROTE", json.dumps({"dropped": dropped}))
''')


def delta_audit(tag, path):
    import glob
    adds = []
    for f in sorted(glob.glob(f"{path}/_delta_log/*.json")):
        for line in open(f):
            a = json.loads(line).get("add")
            if a and a.get("stats"):
                adds.append(a)
    for a in adds:
        st = json.loads(a["stats"])
        t = pq.read_table(f"{path}/{a['path']}")
        K.check("delta", tag, "numRecords", st.get("numRecords"), t.num_rows)
        for c in t.column_names:
            col = t.column(c).combine_chunks()
            vals = [v for v in col.to_pylist() if v is not None and not (isinstance(v, float) and v != v)]
            if c in st.get("nullCount", {}):
                K.check("delta", tag, f"{c}.nullCount", st["nullCount"][c], col.null_count)
            lo, hi = st.get("minValues", {}).get(c), st.get("maxValues", {}).get(c)
            if not vals or lo is None or hi is None:
                continue
            conv = lambda x: x
            if pa.types.is_date(col.type): conv = lambda x: x.isoformat() if hasattr(x, "isoformat") else x
            if pa.types.is_decimal(col.type): conv = lambda x: Decimal(str(x))
            tl, th = min(vals), max(vals)
            ok_lo = conv(lo) <= conv(tl) if not pa.types.is_timestamp(col.type) else True
            ok_hi = conv(th) <= conv(hi) if not pa.types.is_timestamp(col.type) else True
            if not K.check("delta", tag, f"{c}.min_encloses", ok_lo, True):
                print("FINDING detail", tag, c, "minValues", lo, "true", tl, flush=True)
            if not K.check("delta", tag, f"{c}.max_encloses", ok_hi, True):
                print("FINDING detail", tag, c, "maxValues", hi, "true", th, flush=True)


def i128_audit(tag, out):
    """Int128 stored as FIXED_LEN_BYTE_ARRAY(16): current decoders cannot read the column, so check the footer bounds
    in the declared order (unsigned byte-wise for FLBA) against the big-endian encodings of the values written."""
    import pq_footer as F
    data = open(out, "rb").read(); fmd = F.footer(data)
    vals = [-1, 1, 5, -7, 2**100, -2**100]
    enc = sorted(v.to_bytes(16, "big", signed=True) for v in vals)
    st = fmd[4][0][1][0][3].get(12) or {}
    lo, hi = st.get(6) or st.get(2), st.get(5) or st.get(1)
    print("table", tag, "i128 stats", (lo or b"").hex(), (hi or b"").hex(), flush=True)
    if lo is not None and not K.check("polars", tag, "x.min_encloses_bytewise", bytes(lo) <= enc[0], True):
        print("FINDING detail", tag, "x min", bytes(lo).hex(), "true min encoding", enc[0].hex(), flush=True)
    if hi is not None and not K.check("polars", tag, "x.max_encloses_bytewise", enc[-1] <= bytes(hi), True):
        print("FINDING detail", tag, "x max", bytes(hi).hex(), "true max encoding", enc[-1].hex(), flush=True)


def return_stats_audit(tag, out):
    p = out + ".return_stats.json"
    if not os.path.exists(p):
        return
    rs = json.load(open(p))
    print("table", tag, "return_stats", json.dumps(rs)[:600], flush=True)
    t = pq.read_table(out)
    import ast
    ci = rs["cols"].index("column_statistics")
    stats = {}
    for r in rs["rows"]:
        for k, v in ast.literal_eval(r[ci]).items():
            stats[k.strip('"')] = v
    for c in t.column_names:
        col = t.column(c).combine_chunks()
        if not pa.types.is_decimal(col.type) or c not in stats:
            continue
        vals = [v for v in col.to_pylist() if v is not None]
        tl, th = min(vals), max(vals)
        mn, mx = stats[c].get("min"), stats[c].get("max")
        if mn is not None and not K.check("duckdb", tag, f"{c}.return_stats_min_encloses", Decimal(mn) <= tl, True):
            print("FINDING detail", tag, c, "return_stats_min", mn, "true_min", tl, flush=True)
        if mx is not None and not K.check("duckdb", tag, f"{c}.return_stats_max_encloses", th <= Decimal(mx), True):
            print("FINDING detail", tag, c, "return_stats_max", mx, "true_max", th, flush=True)


def main():
    only = os.environ.get("QP_CASES")
    generic_ipc = f"{ROOT}/generic.arrow"
    feather.write_feather(O.TABLE, generic_ipc, compression="uncompressed")
    generic_pq = f"{ROOT}/generic.parquet"
    pq.write_table(O.TABLE, generic_pq)
    results = []
    for bug, pkg, fix, shape in CASES:
        if only and bug not in only.split(","):
            continue
        vb = version_before(pkg, fix)
        if not K.require(vb is not None, f"{bug}: a {pkg} release before {fix} with an aarch64 cp311 wheel"):
            results.append((bug, pkg, None, "no-wheel", "no-wheel")); continue
        ver = vb[0]
        extra = EXTRA[pkg]
        if "{pa}" in extra:
            pv = version_before("pyarrow", fix); extra = extra.format(pa=pv[0] if pv else "13.0.0")
        print("table", bug, "replaying", pkg, ver, "released", vb[1], "fix", fix, flush=True)
        try:
            py = venv(pkg, ver, extra)
        except Exception as e:
            K.require(False, f"{bug}: install {pkg}=={ver}: {K.err(e)}"); results.append((bug, pkg, ver, "install-fail", "install-fail")); continue
        det = {}
        for mode in ("generic", "targeted"):
            out = f"{ROOT}/{bug.replace('#', '_')}_{mode}" + ("" if pkg == "deltalake" else ".parquet")
            before = K._wrong
            r = subprocess.run([py, "-c", WRITER, pkg, mode, shape, generic_pq if pkg == "duckdb" else generic_ipc, out], capture_output=True, text=True, timeout=1500)
            print("table", bug, mode, "writer", (r.stdout.strip().splitlines() or ["-"])[-1][:300], flush=True)
            if r.returncode:
                K.require(False, f"{bug} {mode} write: " + (r.stderr.strip().splitlines() or ["?"])[-1][:300])
                det[mode] = "write-fail"; continue
            tag = f"{bug}/{mode}"
            try:
                if pkg == "deltalake":
                    delta_audit(tag, out)
                    import glob
                    for i, f in enumerate(sorted(glob.glob(f"{out}/*.parquet"))):
                        O.audit(f"{tag}/file{i}", f)
                elif shape == "i128" and mode == "targeted":
                    i128_audit(tag, out)
                else:
                    O.audit(tag, out)
                    if pkg == "duckdb":
                        return_stats_audit(tag, out)
            except Exception:
                K.require(False, f"{tag} audit: " + " || ".join(traceback.format_exc().splitlines()[-4:])[:600])
            det[mode] = "DETECTED" if K._wrong > before else "clean"
        results.append((bug, pkg, ver, det.get("generic"), det.get("targeted")))
    for row in results:
        print("SUMMARY replay", *row, flush=True)
    K.summary()


if __name__ == "__main__":
    main()
