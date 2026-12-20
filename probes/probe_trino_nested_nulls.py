"""Null counts under NULL ancestor structs in table-format metadata written by Trino and delta-rs.

The Iceberg ORC bug (iceberg#19064) comes from turning file statistics into table-level null counts without
counting nulls that come from a NULL parent struct. Here the other writers that do the same conversion:
  Trino 484: Iceberg (Parquet, ORC), Delta Lake (Parquet), Hive (Parquet, ORC; no table metadata, reader check)
  delta-rs (deltalake): Delta nullCount from Parquet footers
For each table: full decode == intended rows, per-file null counts == truth, and Trino answers == truth.
"""
import glob, json, os, shutil, subprocess, sys
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qptnn"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "trino==0.340.0"], check=False)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pyarrow as pa, pyarrow.parquet as pq, deltalake, trino_server

for k, v in os.environ.items():
    if k.startswith("JAVA_HOME_25_"):
        os.environ["JAVA_HOME"] = v; os.environ["PATH"] = v + "/bin:" + os.environ["PATH"]
FS = {"fs.hadoop.enabled": "true"}
sql = trino_server.start(ROOT, plugins=("hive", "iceberg", "delta-lake", "memory"), catalogs={
    "hive": {"connector.name": "hive", "hive.metastore": "file", "hive.metastore.catalog.dir": f"file://{ROOT}/hmeta", **FS},
    "iceberg": {"connector.name": "iceberg", "iceberg.catalog.type": "TESTING_FILE_METASTORE",
                "hive.metastore.catalog.dir": f"file://{ROOT}/imeta", **FS},
    "delta": {"connector.name": "delta_lake", "hive.metastore": "file", "hive.metastore.catalog.dir": f"file://{ROOT}/dmeta",
              "delta.register-table-procedure.enabled": "true", "delta.enable-non-concurrent-writes": "true", **FS},
    "memory": {"connector.name": "memory"},
})
ONLY = os.environ.get("QP_ONLY", "")
os.makedirs(f"{ROOT}/iceberg_schema", exist_ok=True)
sql(f"CREATE SCHEMA IF NOT EXISTS iceberg.qp WITH (location = 'file://{ROOT}/iceberg_schema')", catalog="iceberg")
sql("CREATE SCHEMA IF NOT EXISTS hive.qp", catalog="hive")
sql("CREATE SCHEMA IF NOT EXISTS delta.qp", catalog="delta")

UNITS = {
    "mixed_s_null": [(1, None), (2, (1, (2,)))],
    "all_s_null": [(3, None), (4, None)],
    "mixed_t_null": [(5, (3, None)), (6, (4, (5,)))],
    "all_t_null": [(7, (5, None)), (8, (6, None))],
    "explicit": [(9, (None, (None,))), (10, (7, (8,)))],
    "present": [(11, (9, (10,))), (12, (11, (12,)))],
}
ROWS = [r for u in UNITS.values() for r in u]
TT = "ROW(x INTEGER, t ROW(y INTEGER))"


def L(r):
    s = r[1]; x = None if s is None else s[0]; t = None if s is None else s[1]; y = None if t is None else t[0]
    return {"x": x, "y": y, "t_null": t is None, "s_null": s is None}


def lit(r):
    s = r[1]
    if s is None:
        return f"({r[0]}, CAST(NULL AS {TT}))"
    t = "NULL" if s[1] is None else f"ROW({'NULL' if s[1][0] is None else s[1][0]})"
    return f"({r[0]}, CAST(ROW({'NULL' if s[0] is None else s[0]}, {t}) AS {TT}))"


EXPECT = sorted((r[0], L(r)["s_null"], L(r)["t_null"], L(r)["x"], L(r)["y"]) for r in ROWS)
PREDS = {"x_isnull": ("s.x IS NULL", lambda d: d["x"] is None), "y_isnull": ("s.t.y IS NULL", lambda d: d["y"] is None),
         "t_isnull": ("s.t IS NULL", lambda d: d["t_null"]), "x_notnull": ("s.x IS NOT NULL", lambda d: d["x"] is not None),
         "y_notnull": ("s.t.y IS NOT NULL", lambda d: d["y"] is not None), "x_eq1": ("s.x = 1", lambda d: d["x"] == 1),
         "y_gt0": ("s.t.y > 0", lambda d: d["y"] is not None and d["y"] > 0)}
truth_ids = {k: sorted(r[0] for r in ROWS if p(L(r))) for k, (_, p) in PREDS.items()}
total = wrong = 0


def flag(tag, got, want):
    global total, wrong
    total += 1
    if got != want:
        wrong += 1
        print("FINDING", tag, "got", got, "want", want, flush=True)


tables = []
for cat, fmt in (("hive", "PARQUET"), ("hive", "ORC"), ("iceberg", "PARQUET"), ("iceberg", "ORC"), ("delta", None)):
    if ONLY and cat not in ONLY.split(","):
        continue
    name = f"{cat}.qp.t_{(fmt or 'parquet').lower()}"
    with_ = f" WITH (format = '{fmt}')" if (fmt and cat != "delta") else ""
    try:
        sql(f"CREATE TABLE {name} (id INTEGER, s {TT}){with_}", catalog=cat)
        for unit in UNITS.values():
            sql(f"INSERT INTO {name} VALUES " + ", ".join(lit(r) for r in unit), catalog=cat)
    except Exception as e:  # noqa: BLE001
        print("table", name, "setup failed", str(e).replace(chr(10), " ")[:400], flush=True); continue
    tables.append((cat, name, f"trino-{cat}-{(fmt or 'parquet').lower()}"))

# delta-rs writer, registered in Trino
T = pa.struct([("x", pa.int32()), ("t", pa.struct([("y", pa.int32())]))])
dpath = f"{ROOT}/drs"
for unit in (UNITS.values() if (not ONLY or "drs" in ONLY) else []):
    tab = pa.table({"id": pa.array([r[0] for r in unit], pa.int32()),
                    "s": pa.array([None if r[1] is None else {"x": r[1][0], "t": None if r[1][1] is None else {"y": r[1][1][0]}} for r in unit], T)})
    deltalake.write_deltalake(dpath, tab, mode="append")
if not ONLY or "drs" in ONLY:
  try:
    sql(f"CALL delta.system.register_table(schema_name => 'qp', table_name => 't_drs', table_location => 'file://{dpath}')", catalog="delta")
    tables.append(("delta", "delta.qp.t_drs", "delta-rs"))
  except Exception as e:  # noqa: BLE001
    print("table delta-rs register failed", str(e)[:400], flush=True)
print("table versions deltalake", deltalake.__version__, "pyarrow", pa.__version__, flush=True)

def check_table(cat, name, writer):
    full, _ = sql(f"SELECT id, s IS NULL, s.t IS NULL, s.x, s.t.y FROM {name}", catalog=cat)
    ok = sorted(tuple(r) for r in full) == EXPECT
    print("table", writer, "decode_ok", ok, flush=True)
    if not ok:
        print("table", writer, "DECODE", sorted(tuple(r) for r in full), flush=True); return
    # per-file metadata null counts against the rows in that file
    files, _ = sql(f'SELECT DISTINCT "$path" FROM {name}', catalog=cat)
    ids_by_file = {}
    for f in [r[0] for r in files]:
        rows, _ = sql(f"SELECT id FROM {name} WHERE \"$path\" = '{f}'", catalog=cat)
        ids_by_file[f] = {r[0] for r in rows}
    byid = {r[0]: L(r) for r in ROWS}
    by_base = {os.path.basename(f): v for f, v in ids_by_file.items()}
    if cat == "iceberg":
        tname = name.split(".")[-1]
        mjson = max(glob.glob(f"{ROOT}/iceberg_schema/{tname}*/metadata/*.metadata.json"), key=os.path.getmtime)
        md_ = json.load(open(mjson)); sch = [x for x in md_["schemas"] if x["schema-id"] == md_["current-schema-id"]][0]
        ids_ = {}
        def walk(fields, prefix):
            for f_ in fields:
                ids_[prefix + f_["name"]] = f_["id"]
                if isinstance(f_["type"], dict) and f_["type"].get("type") == "struct":
                    walk(f_["type"]["fields"], prefix + f_["name"] + ".")
        walk(sch["fields"], "")
        meta, _ = sql(f'SELECT file_path, null_value_counts FROM iceberg.qp."{tname}$files"', catalog=cat)
        for path, nvc in meta:
            ids = by_base.get(os.path.basename(path), set())
            for leaf, key in (("x", "s.x"), ("y", "s.t.y")):
                truth = sum(1 for i in ids if byid[i][leaf] is None)
                got = (nvc or {}).get(ids_[key])
                if got is not None:
                    flag(f"{writer} null_value_counts {key} file {os.path.basename(path)[:20]}", got, truth)
    if cat == "delta":
        loc = dpath if writer == "delta-rs" else glob.glob(f"{ROOT}/dmeta/qp/t_parquet*")[0]
        for jf in sorted(glob.glob(f"{loc}/_delta_log/*.json")):
            for line in open(jf):
                a = json.loads(line).get("add")
                if not a or not a.get("stats"):
                    continue
                st = json.loads(a["stats"])
                ids = by_base.get(os.path.basename(a["path"]))
                if ids is None:
                    print("table", writer, "no ids for", a["path"], flush=True); continue
                nc = st.get("nullCount", {}).get("s")
                if isinstance(nc, dict):
                    for leaf, got in (("x", nc.get("x")), ("y", (nc.get("t") or {}).get("y") if isinstance(nc.get("t"), dict) else None)):
                        if got is not None:
                            flag(f"{writer} delta nullCount s.{leaf} {a['path'][-20:]}", got, sum(1 for i in ids if byid[i][leaf] is None))
                else:
                    print("table", writer, "nullCount s =", nc, flush=True)
    for key, (pred, _) in PREDS.items():
        rows, _ = sql(f"SELECT id FROM {name} WHERE {pred}", catalog=cat)
        flag(f"{writer} trino {key}", sorted(r[0] for r in rows), truth_ids[key])
    # parquet data files: leaf null_count vs truth
    if "parquet" in writer or writer == "delta-rs":
        for f, ids in ids_by_file.items():
            p = f.replace("file://", "").replace("local://", "").replace("file:", "")
            try:
                md = pq.ParquetFile(p).metadata
            except Exception as e:  # noqa: BLE001
                print("table", writer, "footer read failed", p[-40:], str(e)[:100], flush=True); continue
            for c in range(md.num_columns):
                col = md.row_group(0).column(c)
                leaf = col.path_in_schema.split(".")[-1]
                if leaf in ("x", "y") and col.statistics is not None and col.statistics.has_null_count:
                    flag(f"{writer} parquet null_count {col.path_in_schema} {os.path.basename(p)[:16]}",
                         col.statistics.null_count, sum(1 for i in ids if byid[i][leaf] is None))
for cat, name, writer in tables:
    try:
        check_table(cat, name, writer)
    except Exception as e:  # noqa: BLE001
        print("table", writer, "check failed", str(e).replace(chr(10), " ")[:400], flush=True)
print("SUMMARY checks", total, "wrong", wrong, flush=True)
print("done", flush=True)
