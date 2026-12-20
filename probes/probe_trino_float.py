"""Skip-model cell for Trino's own readers: IEEE float predicates vs Parquet/ORC metadata.

Model predictions tested (float contract, engine = IEEE):
  * NaN left out of min/max (spec writers): a unit of {L, NaN} has min = max = L, so a reader that turns
    `v <> L` (or NOT (v < L), NOT IN, IS DISTINCT FROM, NOT BETWEEN) into ranges that exclude NaN and
    checks them against min/max skips the unit and loses the NaN rows.
  * Signed zero: a dictionary or raw-bits bloom check of `v = 0` misses a unit of only -0.0; a writer that
    keeps -0.0 as max (DuckDB) breaks a total-order (Double.compare) min/max check of `v >= 0`.

Trino 484 runs from the server tarball (Hive connector, file metastore, local file system). Every table is
one directory; every "unit" is its own file (file / row-group statistics), plus pyarrow variants with
row groups or pages as units (column index). Truth: the IEEE answer computed in Python from the same
values. Each predicate runs with all skipping off, default, and one level at a time.
"""
import atexit, glob, json, math, os, shutil, subprocess, sys, tarfile, time, urllib.request

V = os.environ.get("QP_TRINO", "484")
PORT = int(os.environ.get("QP_TRINO_PORT", "18080"))
ONLY = os.environ.get("QP_ONLY", "")
TMP = os.environ.get("RUNNER_TEMP", "/tmp")
ROOT = os.path.join(TMP, "qptrino"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
DATA = os.path.join(ROOT, "data"); os.makedirs(DATA)
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "trino==0.340.0", "datafusion==55.0.0"], check=False)
import pyarrow as pa, pyarrow.parquet as pq, pyarrow.orc as po, duckdb, trino
try:
    import datafusion
    from datafusion import ParquetWriterOptions
except Exception as e:  # noqa: BLE001
    print("datafusion unavailable", repr(e)[:200], flush=True); datafusion = None

# ---------------------------------------------------------------- Trino server (cached tarball, hive plugin only)
CACHE = os.path.expanduser(f"~/.cache/qp-trino")
HOME = os.path.join(CACHE, f"trino-server-{V}")
if not os.path.exists(os.path.join(HOME, "bin", "launcher")):
    os.makedirs(CACHE, exist_ok=True)
    tgz = os.path.join(CACHE, f"trino-server-{V}.tar.gz")
    url = f"https://repo1.maven.org/maven2/io/trino/trino-server/{V}/trino-server-{V}.tar.gz"
    print("jvm downloading", url, flush=True); urllib.request.urlretrieve(url, tgz)
    with tarfile.open(tgz) as tf: tf.extractall(CACHE)
    os.remove(tgz)
    for p in glob.glob(os.path.join(HOME, "plugin", "*")):
        if os.path.basename(p) != "hive": shutil.rmtree(p)
ETC = os.path.join(ROOT, "etc"); os.makedirs(os.path.join(ETC, "catalog"))
open(os.path.join(ETC, "node.properties"), "w").write(f"node.environment=qp\nnode.id=qp1\nnode.data-dir={ROOT}/node\n")
open(os.path.join(ETC, "config.properties"), "w").write(
    f"coordinator=true\nnode-scheduler.include-coordinator=true\nhttp-server.http.port={PORT}\n"
    f"discovery.uri=http://localhost:{PORT}\nquery.max-memory=1GB\nquery.max-memory-per-node=1GB\n")
open(os.path.join(ETC, "jvm.config"), "w").write("\n".join([
    "-server", "-Xmx3G", "-XX:+UseG1GC", "-XX:+ExplicitGCInvokesConcurrent", "-XX:+ExitOnOutOfMemoryError",
    "-XX:-OmitStackTraceInFastThrow", "-XX:ReservedCodeCacheSize=256M", "-XX:PerMethodRecompilationCutoff=10000",
    "-XX:PerBytecodeRecompilationCutoff=10000", "-Djdk.attach.allowAttachSelf=true", "-Djdk.nio.maxCachedBufferSize=2000000",
    "-Dfile.encoding=UTF-8", "-XX:+EnableDynamicAgentLoading", "--add-opens=java.base/java.nio=ALL-UNNAMED",
    "--enable-native-access=ALL-UNNAMED", "-XX:+UnlockDiagnosticVMOptions", "-XX:G1NumCollectionsKeepPinned=10000000"]) + "\n")
open(os.path.join(ETC, "catalog", "hive.properties"), "w").write(
    f"connector.name=hive\nhive.metastore=file\nhive.metastore.catalog.dir=local://{ROOT}/meta\n"
    "fs.native-local.enabled=true\nlocal.location=/\nhive.orc.use-column-names=true\n")
os.makedirs(os.path.join(ROOT, "meta"))
log = open(os.path.join(ROOT, "server.log"), "w")
srv = subprocess.Popen([os.path.join(HOME, "bin", "launcher"), "run", f"--etc-dir={ETC}", f"--data-dir={ROOT}/node"],
                       stdout=log, stderr=subprocess.STDOUT)
atexit.register(lambda: (srv.terminate(), srv.wait(30)))

def conn(props=None):
    return trino.dbapi.connect(host="localhost", port=PORT, user="qp", catalog="hive", schema="qp",
                               session_properties={f"hive.{k}": v for k, v in (props or {}).items()})
def sql(q, props=None):
    cur = conn(props).cursor(); cur.execute(q); return cur.fetchall(), cur.stats
t0 = time.time()
while True:
    try:
        sql("SELECT 1"); break
    except Exception as e:  # noqa: BLE001
        if srv.poll() is not None or time.time() - t0 > 300:
            log.flush(); print("jvm trino failed to start", repr(e)[:200], flush=True)
            for line in open(os.path.join(ROOT, "server.log")).read().splitlines()[-40:]: print("jvm |", line[:300])
            sys.exit(1)
        time.sleep(3)
print("jvm trino", sql("SELECT node_version FROM system.runtime.nodes")[0][0][0], "started in", int(time.time() - t0), "s", flush=True)
sql("CREATE SCHEMA IF NOT EXISTS hive.qp")

# ---------------------------------------------------------------- data
nan = float("nan")
SETS = {  # each inner list is one unit (file / row group / page)
    "L_nan": [[998.0] * 40 + [nan] * 10, [float(i) for i in range(50)], [nan] * 50],
    "tail": [[float(i) for i in range(40)] + [nan] * 10, [float(i) for i in range(100, 150)]],
    "negzero": [[-0.0] * 50, [5.0] * 50],
    "poszero": [[0.0] * 50, [-5.0] * 50],
    "mixzero": [[-0.0] * 25 + [0.0] * 25, [5.0] * 50],
}
def unit_table(vals, start):
    return pa.table({"id": pa.array(range(start, start + len(vals)), pa.int64()),
                     "d": pa.array(vals, pa.float64()), "f": pa.array(vals, pa.float32())})

def write(writer, units, d):
    os.makedirs(d)
    start = 0; tabs = []
    for vals in units: tabs.append(unit_table(vals, start)); start += len(vals)
    if writer == "pa_rg":
        pq.write_table(pa.concat_tables(tabs), f"{d}/x.parquet", row_group_size=50, write_page_index=True, max_rows_per_page=50,
                       bloom_filter_options={"d": {"ndv": 64, "fpp": 0.05}, "f": {"ndv": 64, "fpp": 0.05}}); return
    if writer == "pa_pages":
        pq.write_table(pa.concat_tables(tabs), f"{d}/x.parquet", row_group_size=10_000, write_page_index=True,
                       max_rows_per_page=50, write_batch_size=50, use_dictionary=False); return
    for i, t in enumerate(tabs):
        p = f"{d}/u{i}"
        if writer in ("pa", "pa_plain"):
            pq.write_table(t, p + ".parquet", write_page_index=True, use_dictionary=writer == "pa",
                           bloom_filter_options={"d": {"ndv": 64, "fpp": 0.05}, "f": {"ndv": 64, "fpp": 0.05}})
        elif writer == "duck":
            duckdb.sql(f"COPY (SELECT * FROM t) TO '{p}.parquet' (FORMAT parquet)")
        elif writer == "df":
            ctx = datafusion.SessionContext()
            opts = ParquetWriterOptions(statistics_enabled="page", bloom_filter_on_write=True, bloom_filter_ndv=64,
                                        bloom_filter_fpp=0.05, allow_single_file_parallelism=False)
            ctx.from_arrow(t).write_parquet_with_options(f"{p}_dir", opts)
            for j, f in enumerate(glob.glob(f"{p}_dir/*.parquet")): shutil.move(f, f"{p}_{j}.parquet")
            shutil.rmtree(f"{p}_dir")
        elif writer == "orc":
            po.write_table(t, p + ".orc", bloom_filter_columns=[1, 2], bloom_filter_fpp=0.05)

def describe(d):
    out = []
    for f in sorted(glob.glob(f"{d}/*")):
        if f.endswith(".parquet"):
            m = pq.ParquetFile(f).metadata
            for r in range(m.num_row_groups):
                c = m.row_group(r).column(1); s = c.statistics
                out.append(f"[{s.min if s and s.has_min_max else '-'},{s.max if s and s.has_min_max else '-'}]"
                           f"{'b' if c.bloom_filter_offset is not None else ''}{'i' if c.has_column_index else ''}")
        else:
            out.append("orc")
    return " ".join(out)

# ---------------------------------------------------------------- predicates: (sql with {c} {T}, python IEEE truth or None)
def lit(T, x): return f"{T} '{x}'"
NAN_PREDS = [
    ("{c} <> {L}", lambda v, L: v != L), ("{c} != {L}", lambda v, L: v != L), ("NOT ({c} = {L})", lambda v, L: v != L),
    ("{c} NOT IN ({L}, {L1})", lambda v, L: not (v == L or v == L + 1)),
    ("{c} IS DISTINCT FROM {L}", lambda v, L: v != L), ("NOT ({c} BETWEEN {L} AND {L})", lambda v, L: not (L <= v <= L)),
    ("NOT ({c} < {L})", lambda v, L: not v < L), ("NOT ({c} <= {L})", lambda v, L: not v <= L),
    ("NOT ({c} > {L})", lambda v, L: not v > L), ("NOT ({c} >= {L})", lambda v, L: not v >= L),
    ("NOT ({c} BETWEEN {Z} AND {L})", lambda v, L: not (0 <= v <= L)),
    ("{c} > {L}", lambda v, L: v > L), ("{c} >= {L}", lambda v, L: v >= L), ("{c} < {L}", lambda v, L: v < L),
    ("{c} = {N}", lambda v, L: False), ("is_nan({c})", lambda v, L: math.isnan(v)),
    ("{c} IS NOT DISTINCT FROM {N}", None), ("{c} IS DISTINCT FROM {N}", None),
    ("NOT ({c} IN ({L}, {N}))", None),
]
ZERO_PREDS = [
    ("{c} = {Z}", lambda v: v == 0), ("{c} = {NZ}", lambda v: v == 0), ("{c} >= {Z}", lambda v: v >= 0),
    ("{c} >= {NZ}", lambda v: v >= 0), ("{c} <= {Z}", lambda v: v <= 0), ("{c} <= {NZ}", lambda v: v <= 0),
    ("{c} IN ({Z}, {S})", lambda v: v == 0 or v == 7), ("{c} IN ({NZ}, {S})", lambda v: v == 0 or v == 7),
    ("{c} BETWEEN {Z} AND {Z}", lambda v: v == 0), ("{c} BETWEEN {NZ} AND {NZ}", lambda v: v == 0),
    ("NOT ({c} <> {Z})", lambda v: v == 0), ("{c} IS NOT DISTINCT FROM {Z}", lambda v: v == 0),
    ("{c} IS NOT DISTINCT FROM {NZ}", lambda v: v == 0),
    ("{c} < {Z}", lambda v: v < 0), ("{c} > {NZ}", lambda v: v > 0), ("{c} <> {Z}", lambda v: v != 0),
]
PARQUET_MODES = {
    "off": {"parquet_ignore_statistics": "true", "parquet_use_column_index": "false", "parquet_use_bloom_filter": "false"},
    "default": {},
    "stats": {"parquet_use_column_index": "false", "parquet_use_bloom_filter": "false"},
    "colidx": {"parquet_use_bloom_filter": "false"},
    "bloom": {"parquet_use_column_index": "false"},
}
ORC_MODES = {"off": {"orc_bloom_filters_enabled": "false"}, "orc_bloom": {"orc_bloom_filters_enabled": "true"}}

WRITERS = os.environ.get("QP_WRITERS", "pa,pa_plain,pa_rg,pa_pages,duck,df,orc").split(",")
if datafusion is None: WRITERS = [w for w in WRITERS if w != "df"]
total = bad_total = 0; n = 0
for writer in WRITERS:
    for sname, units in SETS.items():
        if ONLY and ONLY not in f"{writer}_{sname}": continue
        d = f"{DATA}/{writer}_{sname}"
        try: write(writer, units, d)
        except Exception as e:  # noqa: BLE001
            print("table", writer, sname, "write failed", repr(e)[:200], flush=True); continue
        n += 1; name = f"t{n}"; fmt = "ORC" if writer == "orc" else "PARQUET"
        sql(f"CREATE TABLE {name} (id BIGINT, d DOUBLE, f REAL) WITH (external_location = 'local://{d}', format = '{fmt}')")
        vals = [v for u in units for v in u]
        modes = ORC_MODES if writer == "orc" else PARQUET_MODES
        preds = ZERO_PREDS if "zero" in sname else NAN_PREDS
        L = 998.0
        # skipping actually happens? rows the default reader processes for a selective equality
        sel = "d = DOUBLE '5'" if sname != "L_nan" else "d = DOUBLE '998'"
        _, st = sql(f"SELECT count(*) FROM {name} WHERE {sel}", {})
        print("table", writer, sname, describe(d) if fmt == "PARQUET" else "orc", f"processed={st.get('processedRows')}/{len(vals)}", flush=True)
        for c, T in (("d", "DOUBLE"), ("f", "REAL")):
            sub = dict(c=c, L=lit(T, 998), L1=lit(T, 999), Z=lit(T, "0.0"), NZ=lit(T, "-0.0"), S=lit(T, 7),
                       N="nan()" if T == "DOUBLE" else "CAST(nan() AS REAL)")
            for tmpl, fn in preds:
                pred = tmpl.format(**sub)
                truth = None
                if fn is not None:
                    keep = [i for i, v in enumerate(vals) if (fn(v, L) if preds is NAN_PREDS else fn(v))]
                    truth = (len(keep), sum(keep))
                res = {}
                for mode, props in modes.items():
                    try:
                        rows, _ = sql(f"SELECT count(*), coalesce(sum(id), 0) FROM {name} WHERE {pred}", props)
                        res[mode] = tuple(rows[0])
                    except Exception as e:  # noqa: BLE001
                        res[mode] = ("error", str(e).split("\n")[0][:160])
                total += 1
                ref = truth if truth is not None else res["off"]
                wrong = {m: r for m, r in res.items() if r != ref}
                if wrong:
                    bad_total += 1
                    print("FINDING", writer, sname, "|", pred, "| want", ref, "(ieee)" if truth else "(off)", "| got", wrong, flush=True)
print("SUMMARY", "checks", total, "wrong", bad_total, flush=True)
print("done", flush=True)
