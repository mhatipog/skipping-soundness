"""Stateful DML / maintenance differential for Spark + Iceberg and Spark + Delta.

A seeded random sequence of INSERT, DELETE, UPDATE, MERGE (incl. NOT MATCHED BY SOURCE), compaction,
delete-file rewrites, partition evolution, OPTIMIZE / ZORDER / REORG PURGE runs against each table mode.
Oracle: a Python model of the table with SQL three-valued logic. After every step:
  state   full contents (uid,k,p,v,s) == model                       (divergence aborts the sequence)
  filter  random WHERE predicates == model                           (pruning on post-DML stats)
  agg     count/min/max/sum, with and without a p filter == model    (metadata-only aggregate paths)
  lineage row ids stable and unique, last-updated seq / row_commit_version moves exactly for touched rows
          (Iceberg v3 row lineage, Delta row tracking)
At the end every retained version is read by time travel and compared with the model of that step.
Env: QP_FMT=iceberg|delta, QP_SEEDS=0,1,2  QP_STEPS=22  QP_MODES=comma list.
"""
import json, os, random, shutil, sys, time
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import qp_common as K

FMT = os.environ.get("QP_FMT", "iceberg")
SEEDS = [int(x) for x in os.environ.get("QP_SEEDS", "0,1").split(",")]
STEPS = int(os.environ.get("QP_STEPS", "22"))
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpdml"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
DELTA = os.environ.get("QP_DELTA", "4.4.1")
COMMON = {"spark.sql.shuffle.partitions": "2", "spark.default.parallelism": "1"}

if FMT == "iceberg":
    spark = K.spark_iceberg(ROOT, extra=COMMON)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
    MODES = {
        "ice2cow": dict(fv=2, mode="copy-on-write"),
        "ice2morp": dict(fv=2, mode="merge-on-read", part="p"),
        "ice3mor": dict(fv=3, mode="merge-on-read"),
        "ice3morb": dict(fv=3, mode="merge-on-read", part="bucket(4, k)", order="v"),
        "ice3cowp": dict(fv=3, mode="copy-on-write", part="p", order="v"),
    }
else:
    from pyspark.sql import SparkSession
    b = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false").config("spark.sql.session.timeZone", "UTC")
         .config("spark.jars.packages", f"io.delta:delta-spark_2.13:{DELTA}")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.databricks.delta.retentionDurationCheck.enabled", "false"))
    for k_, v_ in COMMON.items():
        b = b.config(k_, v_)
    spark = b.getOrCreate(); spark.sparkContext.setLogLevel("ERROR")
    MODES = {
        "dlplain": dict(dv=False),
        "dldv": dict(dv=True),
        "dldvp": dict(dv=True, part="p"),
        "dlclus": dict(dv=True, cluster="v"),
    }
if os.environ.get("QP_MODES"):
    MODES = {k_: v_ for k_, v_ in MODES.items() if k_ in os.environ["QP_MODES"].split(",")}
print("spark", spark.version, "fmt", FMT, "modes", list(MODES), "seeds", SEEDS, "steps", STEPS, flush=True)

COLS = ["k", "p", "v", "s"]
TYPES = {"uid": "BIGINT", "k": "BIGINT", "p": "INT", "v": "INT", "s": "STRING"}
STRS = ["", "a", "b", "mm", "é", "z" * 40, "z" * 40 + "a", "a" * 20, "\U0001F600x", "Z"]
OPS = ["=", "<>", "<", "<=", ">", ">="]


# ------------------------------------------------------------------ predicates with SQL three-valued logic
def gen_val(rng, c):
    return {"k": lambda: rng.randint(0, 45), "p": lambda: rng.randint(0, 3), "v": lambda: rng.randint(-50, 50),
            "s": lambda: rng.choice(STRS)}[c]()


def gen_row_vals(rng):
    return dict(k=None if rng.random() < 0.06 else rng.randint(0, 40), p=None if rng.random() < 0.15 else rng.randint(0, 3),
                v=None if rng.random() < 0.1 else rng.randint(-50, 50), s=None if rng.random() < 0.1 else rng.choice(STRS))


def gen_atom(rng):
    c = rng.choice(COLS); r = rng.random()
    if r < 0.1: return ("isnull", c)
    if r < 0.17: return ("notnull", c)
    if r < 0.32: return ("in", c, tuple(sorted(set(gen_val(rng, c) for _ in range(rng.randint(1, 3))))))
    return ("cmp", c, rng.choice(OPS), gen_val(rng, c))


def gen_pred(rng, d=0):
    r = rng.random()
    if d < 2 and r < 0.2: return ("and", gen_pred(rng, d + 1), gen_pred(rng, d + 1))
    if d < 2 and r < 0.33: return ("or", gen_pred(rng, d + 1), gen_pred(rng, d + 1))
    if d < 2 and r < 0.4: return ("not", gen_pred(rng, d + 1))
    return gen_atom(rng)


def ev(p, r):
    t = p[0]
    if t == "cmp":
        x, lit = r[p[1]], p[3]
        if x is None: return None
        return {"=": x == lit, "<>": x != lit, "<": x < lit, "<=": x <= lit, ">": x > lit, ">=": x >= lit}[p[2]]
    if t == "isnull": return r[p[1]] is None
    if t == "notnull": return r[p[1]] is not None
    if t == "in":
        x = r[p[1]]
        return None if x is None else x in p[2]
    if t == "not":
        a = ev(p[1], r); return None if a is None else not a
    a, b = ev(p[1], r), ev(p[2], r)
    if t == "and":
        if a is False or b is False: return False
        return None if (a is None or b is None) else True
    if a is True or b is True: return True
    return None if (a is None or b is None) else False


def lit(c, v):
    if v is None: return f"CAST(NULL AS {TYPES[c]})"
    if c == "s": return "'" + v.replace("'", "''") + "'"
    return f"CAST({v} AS {TYPES[c]})" if c in ("uid", "k") else str(v)


def sql(p, pre=""):
    t = p[0]
    if t == "cmp": return f"{pre}{p[1]} {p[2]} {lit(p[1], p[3])}"
    if t == "isnull": return f"{pre}{p[1]} IS NULL"
    if t == "notnull": return f"{pre}{p[1]} IS NOT NULL"
    if t == "in": return f"{pre}{p[1]} IN ({', '.join(lit(p[1], x) for x in p[2])})"
    if t == "not": return f"(NOT {sql(p[1], pre)})"
    return f"({sql(p[1], pre)} {t.upper()} {sql(p[2], pre)})"


def skey(t):
    return tuple((x is None, x if x is not None else 0) if not isinstance(x, str) else (False, x) for x in t)


def norm(rows):
    return sorted((tuple(r) for r in rows), key=lambda t: tuple((x is None, "" if x is None else (x if isinstance(x, str) else f"{x:+021d}")) for x in t))


def agg_model(rows):
    def mm(c, f):
        xs = [r[c] for r in rows if r[c] is not None]
        return f(xs) if xs else None
    return (len(rows), sum(1 for r in rows if r["s"] is not None), sum(1 for r in rows if r["v"] is not None),
            mm("v", min), mm("v", max), mm("s", min), mm("s", max), mm("k", min), mm("k", max), mm("v", sum))


AGG_SQL = "count(*), count(s), count(v), min(v), max(v), min(s), max(s), min(k), max(k), sum(v)"


# ------------------------------------------------------------------ one sequence
def run_sequence(mode, cfg, seed):
    name = f"{mode}_s{seed}"
    rng = random.Random(seed)
    lineage = (FMT == "iceberg" and cfg["fv"] >= 3) or FMT == "delta"
    if FMT == "iceberg":
        T = f"hc.db.t_{name}"; tdir = f"{ROOT}/hwh/db/t_{name}"
        part = f"PARTITIONED BY ({cfg['part']})" if cfg.get("part") else ""
        m = cfg["mode"]
        ddl = (f"CREATE TABLE {T} (uid BIGINT, k BIGINT, p INT, v INT, s STRING) USING iceberg {part} TBLPROPERTIES ("
               f"'format-version'='{cfg['fv']}', 'write.delete.mode'='{m}', 'write.update.mode'='{m}', 'write.merge.mode'='{m}')")
    else:
        tdir = f"{ROOT}/d/{name}"; T = f"delta.`{tdir}`"
        layout = f"PARTITIONED BY ({cfg['part']})" if cfg.get("part") else (f"CLUSTER BY ({cfg['cluster']})" if cfg.get("cluster") else "")
        ddl = (f"CREATE TABLE {T} (uid BIGINT, k BIGINT, p INT, v INT, s STRING) USING delta {layout} TBLPROPERTIES ("
               f"'delta.enableDeletionVectors'='{str(cfg['dv']).lower()}', 'delta.enableRowTracking'='true')")
    try:
        spark.sql(ddl)
        if cfg.get("order"):
            spark.sql(f"ALTER TABLE {T} WRITE ORDERED BY {cfg['order']}")
    except Exception as e:
        K.require(False, f"{name} create: {K.err(e)}"); return

    def marker():
        if FMT == "iceberg":
            _, md = K.latest_metadata(tdir)
            sid = md.get("current-snapshot-id")
            seq = next((s_["sequence-number"] for s_ in md.get("snapshots", []) if s_["snapshot-id"] == sid), None)
            return sid, seq
        v_ = spark.sql(f"DESCRIBE HISTORY {T} LIMIT 1").collect()[0]["version"]
        return v_, v_

    model, touched, uid_next = [], {}, [0]
    obs, seen_rids, history, oplog = {}, set(), [], []
    extra_field = [None]
    if lineage:
        try:
            lsql = (f"SELECT uid, _row_id, _last_updated_sequence_number FROM {T}" if FMT == "iceberg"
                    else f"SELECT uid, _metadata.row_id, _metadata.row_commit_version FROM {T}")
            spark.sql(lsql).collect()
        except Exception as e:
            K.require(False, f"{name} lineage columns: {K.err(e)}"); lineage = False

    def new_rows(n):
        out = []
        for _ in range(n):
            r = gen_row_vals(rng); r["uid"] = uid_next[0]; uid_next[0] += 1; out.append(r)
        return out

    def values_sql(rows):
        return ", ".join("(" + ", ".join(lit(c, r[c]) for c in ["uid", "k", "p", "v", "s"]) + ")" for r in rows)

    for step in range(STEPS):
        r = rng.random() if step else 0.0
        stmts, kind = [], None
        if r < 0.24:
            kind = "insert"; rows = new_rows(rng.randint(5, 25))
            stmts.append(f"INSERT INTO {T} VALUES {values_sql(rows)}")
            for x in rows: model.append(x); touched[x["uid"]] = step
        elif r < 0.38:
            kind = "delete"; p = gen_pred(rng)
            stmts.append(f"DELETE FROM {T} WHERE {sql(p)}")
            model[:] = [x for x in model if ev(p, x) is not True]
        elif r < 0.50:
            kind = "update_v"; p = gen_pred(rng); d = rng.choice([7, -3])
            stmts.append(f"UPDATE {T} SET v = v + {d}, s = CASE WHEN s IS NULL THEN 'u' ELSE s END WHERE {sql(p)}")
            for x in model:
                if ev(p, x) is True:
                    x["v"] = None if x["v"] is None else x["v"] + d; x["s"] = "u" if x["s"] is None else x["s"]; touched[x["uid"]] = step
        elif r < 0.57:
            kind = "update_p"; p = gen_pred(rng); nv = rng.choice([0, 1, 2, 3, None])
            stmts.append(f"UPDATE {T} SET p = {lit('p', nv)} WHERE {sql(p)}")
            for x in model:
                if ev(p, x) is True: x["p"] = nv; touched[x["uid"]] = step
        elif r < 0.78:
            kind = "merge"
            keys = rng.sample(range(0, 41), rng.randint(3, 12))
            src = []
            for kk in keys + ([None] if rng.random() < 0.3 else []):
                sr = gen_row_vals(rng); sr["k"] = kk; sr["uid"] = uid_next[0]; uid_next[0] += 1; src.append(sr)
            a = rng.randint(-40, 40); dp = gen_pred(rng); nbs = rng.random()
            nbs_pred = gen_pred(rng) if nbs < 0.6 else None
            nbs_kind = rng.choice(["update", "delete"])
            q = (f"MERGE INTO {T} t USING (SELECT * FROM VALUES {values_sql(src)} AS src(uid, k, p, v, s)) src ON t.k = src.k "
                 f"WHEN MATCHED AND src.v > {a} THEN UPDATE SET t.v = src.v, t.p = src.p, t.s = src.s "
                 f"WHEN MATCHED AND {sql(dp, 't.')} THEN DELETE "
                 f"WHEN NOT MATCHED THEN INSERT (uid, k, p, v, s) VALUES (src.uid, src.k, src.p, src.v, src.s)")
            if nbs_pred is not None:
                q += (f" WHEN NOT MATCHED BY SOURCE AND {sql(nbs_pred, 't.')} THEN " +
                      ("UPDATE SET t.v = -99" if nbs_kind == "update" else "DELETE"))
            stmts.append(q)
            by_k = {sr["k"]: sr for sr in src if sr["k"] is not None}
            matched, out = set(), []
            for x in model:
                sr = by_k.get(x["k"]) if x["k"] is not None else None
                if sr is not None:
                    matched.add(sr["k"])
                    if sr["v"] is not None and sr["v"] > a:
                        x.update(v=sr["v"], p=sr["p"], s=sr["s"]); touched[x["uid"]] = step; out.append(x)
                    elif ev(dp, x) is True:
                        pass
                    else:
                        out.append(x)
                elif nbs_pred is not None and ev(nbs_pred, x) is True:
                    if nbs_kind == "update":
                        x["v"] = -99; touched[x["uid"]] = step; out.append(x)
                else:
                    out.append(x)
            for sr in src:
                if sr["k"] is None or sr["k"] not in matched:
                    nr = dict(sr); out.append(nr); touched[nr["uid"]] = step
            model[:] = out
        elif r < 0.95:
            kind = "maint"
            if FMT == "iceberg":
                opts = [f"CALL hc.system.rewrite_data_files(table => 'db.t_{name}', options => map('rewrite-all','true'))",
                        f"CALL hc.system.rewrite_data_files(table => 'db.t_{name}', where => 'p = 1', options => map('rewrite-all','true'))",
                        f"CALL hc.system.rewrite_data_files(table => 'db.t_{name}', options => map('delete-file-threshold','1','min-input-files','1'))",
                        f"CALL hc.system.rewrite_data_files(table => 'db.t_{name}', strategy => 'sort', sort_order => 'v DESC NULLS LAST', options => map('rewrite-all','true'))",
                        f"CALL hc.system.rewrite_data_files(table => 'db.t_{name}', strategy => 'sort', sort_order => 'zorder(k, v)', options => map('rewrite-all','true'))",
                        f"CALL hc.system.rewrite_position_delete_files(table => 'db.t_{name}', options => map('rewrite-all','true'))",
                        f"CALL hc.system.rewrite_manifests(table => 'db.t_{name}')"]
                if rng.random() < 0.15:
                    kind = "expire"; stmts.append(f"CALL hc.system.expire_snapshots(table => 'db.t_{name}', older_than => TIMESTAMP '2999-01-01 00:00:00', retain_last => 1)")
                else:
                    stmts.append(rng.choice(opts))
            else:
                opts = [f"OPTIMIZE {T}", f"REORG TABLE {T} APPLY (PURGE)"]
                if cfg.get("part"): opts.append(f"OPTIMIZE {T} WHERE p = 1")
                if cfg.get("cluster"): opts.append(f"OPTIMIZE {T} FULL")
                else: opts.append(f"OPTIMIZE {T} ZORDER BY (v)")
                if rng.random() < 0.15:
                    kind = "vacuum"; stmts.append(f"VACUUM {T} RETAIN 0 HOURS")
                else:
                    stmts.append(rng.choice(opts))
        else:
            kind = "evolve"
            if FMT == "iceberg":
                if extra_field[0] is None:
                    extra_field[0] = rng.choice(["bucket(3, v)", "truncate(2, s)", "p" if not cfg.get("part") else "bucket(2, k)"])
                    stmts.append(f"ALTER TABLE {T} ADD PARTITION FIELD {extra_field[0]}")
                else:
                    stmts.append(f"ALTER TABLE {T} DROP PARTITION FIELD {extra_field[0]}"); extra_field[0] = None
            else:
                stmts.append(f"OPTIMIZE {T}")
        try:
            for st in stmts:
                spark.sql(st).collect()
        except Exception as e:
            oplog.extend(stmts)
            K.error("spark", name, f"step{step}:{kind}", e)
            for i, o in enumerate(oplog[-6:]): print("table OPLOG", name, i, o[:850], flush=True)
            return
        oplog.extend(stmts)
        mk = marker()
        if kind in ("expire", "vacuum"):
            history.clear()
        # ---- state
        want = norm((x["uid"], x["k"], x["p"], x["v"], x["s"]) for x in model)
        try:
            got = norm(spark.sql(f"SELECT uid, k, p, v, s FROM {T}").collect())
        except Exception as e:
            K.error("spark", name, f"step{step}:{kind}:read", e); return
        if not K.check("spark-state", name, f"step{step}:{kind}", len(got), len(want)) or got != want:
            if len(got) == len(want):
                K.check("spark-state", name, f"step{step}:{kind}:rows", "diff", "same")
            gs, ws = set(got), set(want)
            print("table DIVERGE", name, step, kind, "missing", sorted(ws - gs, key=skey)[:6], "extra", sorted(gs - ws, key=skey)[:6], flush=True)
            for i, o in enumerate(oplog[-8:]): print("table OPLOG", name, i, o[:850], flush=True)
            return
        history.append((mk[0], want))
        # ---- filters
        for j in range(3):
            p = gen_pred(rng)
            K.run_checks("spark-filter", name, [(f"step{step}:f{j}:{sql(p)}", f"SELECT uid FROM {T} WHERE {sql(p)}",
                                                 sorted(x["uid"] for x in model if ev(p, x) is True))],
                         lambda q_: [r_[0] for r_ in spark.sql(q_).collect()])
        # ---- aggregates (metadata-only paths)
        pv = rng.randint(0, 3)
        for tag, where, rows in (("all", "", model), ("p", f" WHERE p = {pv}", [x for x in model if x["p"] == pv])):
            try:
                g = tuple(spark.sql(f"SELECT {AGG_SQL} FROM {T}{where}").collect()[0])
            except Exception as e:
                K.error("spark-agg", name, f"step{step}:{tag}", e); continue
            K.check("spark-agg", name, f"step{step}:{kind}:{tag}", g, agg_model(rows))
        # ---- lineage
        if lineage:
            try:
                cur = {int(a_): (b_, c_) for a_, b_, c_ in spark.sql(lsql).collect()}
            except Exception as e:
                K.error("lineage", name, f"step{step}", e); lineage = False; continue
            bad = []
            rids = [v_[0] for v_ in cur.values()]
            if None in rids: bad.append(("null_row_id", sum(1 for x in rids if x is None)))
            if len(set(rids)) != len(rids): bad.append(("dup_row_id", len(rids) - len(set(rids))))
            for uid, (rid, seq) in cur.items():
                if uid in obs:
                    if rid != obs[uid][0]: bad.append(("rid_changed", uid, obs[uid][0], rid))
                elif rid in seen_rids: bad.append(("rid_reused", uid, rid))
                want_seq = mk[1] if touched.get(uid) == step else (obs[uid][1] if uid in obs else None)
                if want_seq is not None and seq != want_seq:
                    bad.append(("seq", uid, "touched" if touched.get(uid) == step else "untouched", obs.get(uid, (None, None))[1], seq, want_seq))
            kinds = sorted(set(b_[0] for b_ in bad))
            K.check("lineage", name, f"step{step}:{kind}", kinds, [])
            if bad:
                print("table LINEAGE", name, step, kind, len(bad), bad[:5], flush=True)
                for o in oplog[-2:]: print("table OPLOG", name, "last", o[:850], flush=True)
            obs = cur; seen_rids |= set(x for x in rids if x is not None)
    # ---- time travel
    for vid, want in history:
        q_ = f"SELECT uid, k, p, v, s FROM {T} VERSION AS OF {vid}"
        try:
            got = norm(spark.sql(q_).collect())
        except Exception as e:
            K.error("spark-tt", name, f"v{vid}", e); continue
        if not K.check("spark-tt", name, f"v{vid}", len(got), len(want)) or got != want:
            print("table TT", name, vid, "missing", sorted(set(want) - set(got), key=skey)[:4], "extra", sorted(set(got) - set(want), key=skey)[:4], flush=True)
    print("table", name, "done steps", STEPS, "rows", len(model), "ops", len(oplog), flush=True)


t0 = time.time()
for seed in SEEDS:
    for mode, cfg in MODES.items():
        try:
            run_sequence(mode, cfg, seed)
        except Exception as e:
            K.error("harness", f"{mode}_s{seed}", "run", e)
        print("table elapsed", round(time.time() - t0), "s", flush=True)
K.summary()
