"""Parquet leaf null_count under NULL ancestor structs, across writers and pruning readers.

Parquet: a leaf is null in a row when its definition level < max, which includes NULL ancestors. A writer
that counts only the leaf's own nulls produces null_count = 0 for a file whose only nulls come from a NULL
parent, and readers that prune `IS NULL` on null_count drop those rows (the Iceberg ORC bug's twin).
Writers: pyarrow, duckdb, polars, datafusion (arrow-rs). Readers: duckdb, datafusion, polars, pyarrow.dataset.
Every file is decoded with pyarrow and checked against the intended rows before any filtered query.
"""
import os, shutil, sys, json, tempfile
import pyarrow as pa, pyarrow.parquet as pq, pyarrow.dataset as ds, pyarrow.compute as pc
import duckdb, polars as pl, datafusion

ROOT = sys.argv[1] if len(sys.argv) > 1 else os.path.join(tempfile.gettempdir(), "qpr7")
shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
T = pa.struct([("x", pa.int32()), ("t", pa.struct([("y", pa.int32())]))])
SCHEMA = pa.schema([("id", pa.int32()), ("s", T)])
UNITS = {
    "mixed_s_null": [(1, None), (2, {"x": 1, "t": {"y": 2}})],
    "all_s_null": [(3, None), (4, None)],
    "mixed_t_null": [(5, {"x": 3, "t": None}), (6, {"x": 4, "t": {"y": 5}})],
    "all_t_null": [(7, {"x": 5, "t": None}), (8, {"x": 6, "t": None})],
    "explicit": [(9, {"x": None, "t": {"y": None}}), (10, {"x": 7, "t": {"y": 8}})],
    "present": [(11, {"x": 9, "t": {"y": 10}}), (12, {"x": 11, "t": {"y": 12}})],
}
ROWS = [r for u in UNITS.values() for r in u]


def tbl(rows):
    return pa.table({"id": pa.array([r[0] for r in rows], pa.int32()), "s": pa.array([r[1] for r in rows], T)}, schema=SCHEMA)


def leafs(r):
    s = r[1]
    x = None if s is None else s["x"]
    t = None if s is None else s["t"]
    y = None if t is None else t["y"]
    return {"x": x, "y": y, "t": t, "s": s}


FULL = sorted(tbl(ROWS).to_pylist(), key=lambda d: d["id"])


def write(writer, rows, path):
    t = tbl(rows)
    if writer == "pyarrow":
        pq.write_table(t, path)
    elif writer == "pyarrow_pageidx":
        pq.write_table(t, path, write_page_index=True)
    elif writer == "duckdb":
        con = duckdb.connect(); con.register("t", t); con.execute(f"COPY (SELECT * FROM t) TO '{path}' (FORMAT parquet)")
    elif writer == "polars":
        pl.from_arrow(t).write_parquet(path, statistics=True)
    elif writer == "datafusion":
        ctx = datafusion.SessionContext(); ctx.from_arrow(t).write_parquet(path)
        if os.path.isdir(path):  # some versions write a directory
            part = [os.path.join(path, f) for f in os.listdir(path) if f.endswith(".parquet")][0]
            tmp = path + ".tmp"; shutil.move(part, tmp); shutil.rmtree(path); shutil.move(tmp, path)


WRITERS = ["pyarrow", "pyarrow_pageidx", "duckdb", "polars", "datafusion"]
PREDS = {
    "x_isnull": ("s.x IS NULL", lambda L: L["x"] is None, lambda: pc.field("s", "x").is_null()),
    "y_isnull": ("s.t.y IS NULL", lambda L: L["y"] is None, lambda: pc.field("s", "t", "y").is_null()),
    "x_notnull": ("s.x IS NOT NULL", lambda L: L["x"] is not None, lambda: pc.field("s", "x").is_valid()),
    "y_notnull": ("s.t.y IS NOT NULL", lambda L: L["y"] is not None, lambda: pc.field("s", "t", "y").is_valid()),
    "x_eq_1": ("s.x = 1", lambda L: L["x"] == 1, lambda: pc.field("s", "x") == 1),
    "y_gt_0": ("s.t.y > 0", lambda L: L["y"] is not None and L["y"] > 0, lambda: pc.field("s", "t", "y") > 0),
}
total = wrong = 0
stat_bad = []
for w in WRITERS:
    d = os.path.join(ROOT, w); os.makedirs(d)
    for name, rows in UNITS.items():
        p = os.path.join(d, f"{name}.parquet")
        write(w, rows, p)
        got = sorted(pq.read_table(p).to_pylist(), key=lambda r: r["id"])
        want = sorted(tbl(rows).to_pylist(), key=lambda r: r["id"])
        if got != want:
            print("DECODE", w, name, got, flush=True)
        md = pq.ParquetFile(p).metadata
        for rg in range(md.num_row_groups):
            for c in range(md.num_columns):
                col = md.row_group(rg).column(c)
                leaf = col.path_in_schema.split(".")[-1]
                if leaf not in ("x", "y"):
                    continue
                truth = sum(1 for r in rows if leafs(r)[leaf] is None)
                st = col.statistics
                nc = st.null_count if (st is not None and st.has_null_count) else None
                if nc is not None and nc != truth:
                    stat_bad.append((w, name, col.path_in_schema, nc, truth))
                    print("FINDING stats", w, name, col.path_in_schema, "null_count", nc, "truth", truth, flush=True)
    # readers on the directory
    glob = os.path.join(d, "*.parquet").replace("\\", "/")
    ctx = datafusion.SessionContext(); ctx.register_parquet("t", d.replace("\\", "/") + "/")
    dset = ds.dataset(d, format="parquet")
    for key, (sql, pred, arrow_expr) in PREDS.items():
        want = sorted(r[0] for r in ROWS if pred(leafs(r)))
        res = {}
        try:
            res["duckdb"] = sorted(r[0] for r in duckdb.sql(f"SELECT id FROM read_parquet('{glob}') WHERE {sql}").fetchall())
        except Exception as e: res["duckdb"] = "ERR " + str(e)[:120]
        try:
            res["datafusion"] = sorted(ctx.sql(f"SELECT id FROM t WHERE {sql.replace('s.t.y', 's.t.y').replace('s.x', 's.x')}").to_pydict()["id"])
        except Exception as e: res["datafusion"] = "ERR " + str(e)[:120]
        try:
            res["polars"] = sorted(pl.scan_parquet(glob).filter(pl.sql_expr(sql)).select("id").collect()["id"].to_list())
        except Exception as e: res["polars"] = "ERR " + str(e)[:120]
        try:
            res["pyarrow_ds"] = sorted(dset.to_table(columns=["id"], filter=arrow_expr())["id"].to_pylist())
        except Exception as e: res["pyarrow_ds"] = "ERR " + str(e)[:120]
        for rd, got in res.items():
            total += 1
            if got != want:
                wrong += 1
                print("FINDING read", w, rd, key, "got", got, "want", want, flush=True)
print("versions pyarrow", pa.__version__, "duckdb", duckdb.__version__, "polars", pl.__version__, "datafusion", datafusion.__version__)
print("SUMMARY reads", total, "wrong", wrong, "stat mismatches", len(stat_bad))
