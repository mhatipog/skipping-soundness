"""Metadata soundness of Parquet writers, decoded with our own Thrift reader.

Realistic edge data only (no noncharacters): long CJK/accented/emoji strings that differ after byte 64,
decimals near their precision, unsigned ints above the signed max, float16, timestamps in ms/us/ns with
pre-epoch fractions, sorted and descending columns, NULL runs that make whole pages NULL. 6000 rows,
row groups of 2000, small pages.

Checks per file, against the true values read back from that file (decode gate: pyarrow and DuckDB agree):
  row group stats   min_value/max_value enclose, null_count exact, distinct_count exact if written,
                    is_{min,max}_value_exact = true implies equality, num_values
  column index      per-page min/max enclose, null_pages, null_counts, boundary_order claim holds
  bloom filter      no false negatives for any value in the row group
NaN values are excluded from bounds; -0.0 and 0.0 compare equal (known classes out of scope).
Writers: pyarrow 26 (default, page index + small pages, decimals as integers), DuckDB 2.0, Polars 2.1,
DataFusion 55, fastparquet 2026.9. More writers on the runner (QP_WRITERS).
"""
import datetime as dt, glob, inspect, math, os, shutil, sys, traceback
from decimal import Decimal
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np
import pyarrow as pa, pyarrow.parquet as pq
import pq_footer as F

try:
    import qp_common as K
except Exception:  # local runs without the trino client
    raise
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qpo9p"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT, exist_ok=True)
N, RG, PAGE = 6000, 2000, 4096
rng = np.random.default_rng(20261122)


def with_nulls(vals, frac=0.05, block=None):
    out = list(vals)
    for i in rng.choice(len(out), int(len(out) * frac), replace=False):
        out[i] = None
    if block:
        for i in range(*block):
            out[i] = None
    return out


WORDS = ["Antwerpen", "Liège", "Zürich", "København", "東京都千代田区", "서울특별시", "Ελλάδα", "naïve café", "😀🚀✨", "Ñandú",
         "ß-straße", "İstanbul", "ﬁle", "é", "Ångström", "中华人民共和国", "मुंबई", "القاهرة", "Кыив", "ʻŌlelo"]


def long_str(i):
    base = " / ".join(WORDS[(i * 7 + k) % len(WORDS)] for k in range(6))
    return (base * 3)[: 40 + (i % 90)] + f"#{i % 97}"


def build():
    ids = np.arange(N, dtype=np.int64)
    cols = {}
    cols["id"] = pa.array(ids)
    cols["desc"] = pa.array((N - ids).astype(np.int32))
    cols["i8"] = pa.array(with_nulls(rng.integers(-128, 128, N).tolist()), pa.int8())
    cols["u8"] = pa.array(with_nulls(rng.integers(0, 256, N).tolist()), pa.uint8())
    cols["u16"] = pa.array(with_nulls(rng.integers(0, 65536, N).tolist()), pa.uint16())
    u32 = rng.integers(0, 2**32, N, dtype=np.uint64).tolist(); u32[5] = 2**32 - 1; u32[2500] = 2**31; u32[4500] = 0
    cols["u32"] = pa.array(with_nulls(u32), pa.uint32())
    u64 = [int(x) for x in rng.integers(0, 2**63, N, dtype=np.uint64)]
    for i in range(0, N, 7): u64[i] = u64[i] + 2**63  # half above the signed max
    u64[11] = 2**64 - 1; u64[3011] = 2**63; u64[4011] = 0
    cols["u64"] = pa.array(with_nulls(u64), pa.uint64())
    f = rng.normal(0, 1e3, N)
    f[[3, 2003, 4003]] = -0.0; f[[4, 2004]] = 0.0; f[[7]] = np.inf; f[[8]] = -np.inf; f[[9, 2009]] = np.nan
    cols["f64"] = pa.array(with_nulls(f.tolist()), pa.float64())
    cols["f32"] = pa.array(with_nulls(f.astype(np.float32).tolist()), pa.float32())
    h = rng.normal(0, 100, N).astype(np.float16); h[[3, 2003]] = -0.0; h[[5]] = np.float16(65504); h[[6]] = np.float16(-65504)
    cols["f16"] = pa.array(with_nulls(h.tolist()), pa.float16())
    def decs(scale, digits):
        import random
        pr = random.Random(digits)
        out = []
        for i in range(N):
            m = pr.randrange(-(10**digits) + 1, 10**digits) // (10 ** pr.randrange(0, digits))
            out.append(Decimal(m).scaleb(-scale))
        out[1] = Decimal(10**digits - 1).scaleb(-scale); out[2] = -Decimal(10**digits - 1).scaleb(-scale)
        return with_nulls(out)
    cols["dec9"] = pa.array(decs(2, 9), pa.decimal128(9, 2))
    cols["dec18"] = pa.array(decs(4, 18), pa.decimal128(18, 4))
    cols["dec38"] = pa.array(decs(10, 38), pa.decimal128(38, 10))
    cols["s_long"] = pa.array(with_nulls([long_str(i) for i in range(N)], block=(2100, 3000)), pa.string())
    pref = "Rue de la Loi 16, 1000 Bruxelles, Belgique / Wetstraat 16, 1000 Brussel"  # 72+ bytes shared prefix
    cols["s_prefix"] = pa.array(with_nulls([pref + WORDS[i % len(WORDS)] + str(i % 13) for i in range(N)]), pa.string())
    cols["s_sorted"] = pa.array(sorted(pref + f"{i:06d}" + WORDS[i % 5] for i in range(N)), pa.string())
    cols["s_dict"] = pa.array(with_nulls([WORDS[int(x)] for x in rng.integers(0, len(WORDS), N)]), pa.string())
    cols["bin"] = pa.array(with_nulls([bytes([255 - (i % 3)]) * (60 + i % 20) + bytes([i % 256]) for i in range(N)]), pa.binary())
    d0 = dt.date(1970, 1, 1)
    days = rng.integers(-719162, 2932896, N).tolist(); days[1] = -719162; days[2] = 2932896  # 0001-01-01, 9999-12-31
    cols["dt"] = pa.array(with_nulls([d0 + dt.timedelta(days=int(x)) for x in days]), pa.date32())
    us = rng.integers(-2 * 10**15, 2 * 10**15, N); us[[1, 2, 3]] = [-1, -999_999, -1_000_001]
    cols["ts_us"] = pa.array(with_nulls(us.tolist()), pa.timestamp("us", tz="UTC"))
    ns = rng.integers(-2 * 10**18, 2 * 10**18, N); ns[[1, 2, 3]] = [-1, -999, 1_999]
    cols["ts_ns"] = pa.array(with_nulls(ns.tolist()), pa.timestamp("ns"))
    ms = rng.integers(-10**13, 10**13, N); ms[[1]] = [-1]
    cols["ts_ms"] = pa.array(with_nulls(ms.tolist()), pa.timestamp("ms", tz="UTC"))
    cols["b"] = pa.array(with_nulls(rng.integers(0, 2, N).astype(bool).tolist()), pa.bool_())
    return pa.table(cols)


TABLE = build()


# ------------------------------------------------------------------ truth from a file's own decoded values
def raw_values(arr, col):
    t = arr.type
    if pa.types.is_timestamp(t) or pa.types.is_date(t):
        return arr.cast(pa.int64() if pa.types.is_timestamp(t) else pa.int32()).to_pylist()
    if pa.types.is_decimal(t):
        return [None if v is None else int(v.scaleb(t.scale).to_integral_exact()) for v in arr.to_pylist()]
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return [None if v is None else v.encode() for v in arr.to_pylist()]
    if pa.types.is_dictionary(t):
        return raw_values(arr.dictionary_decode(), col)
    return [None if v is None else (float(v) if pa.types.is_floating(t) else v) for v in arr.to_pylist()]


def isnan(v): return isinstance(v, float) and math.isnan(v)


def le(a, b):
    return a <= b


def summarize(vals):
    nn = [v for v in vals if v is not None]
    fin = [v for v in nn if not isnan(v)]
    return dict(nulls=len(vals) - len(nn), lo=min(fin) if fin else None, hi=max(fin) if fin else None,
                distinct=len(set(0.0 if (isinstance(v, float) and v == 0) else v for v in nn if not isnan(v)) | ({"nan"} if any(isnan(v) for v in nn) else set())),
                n=len(vals), allnull=not nn)


def audit(writer, path):
    data = open(path, "rb").read()
    fmd = F.footer(data)
    created = (fmd.get(6) or b"").decode(errors="replace")
    try:
        cols = F.leaves(fmd)
    except ValueError as e:
        K.require(False, f"{writer}: {e}"); return
    back = pq.read_table(path)
    import duckdb
    dd = duckdb.connect().sql(f"SELECT * FROM read_parquet('{path}')").to_arrow_table()
    gate_ok = True
    for c in cols:
        a, b = back.column(c["name"]).combine_chunks(), dd.column(c["name"]).combine_chunks()
        if pa.types.is_dictionary(a.type): a = a.dictionary_decode()
        if pa.types.is_dictionary(b.type): b = b.dictionary_decode()
        if a.type != b.type:
            try:
                b = b.cast(a.type)
            except Exception:
                pass
        va, vb = raw_values(a, c), raw_values(b, c)
        same = all((x == y) or (isnan(x) and isnan(y)) for x, y in zip(va, vb)) and len(va) == len(vb)
        if not same and c["phys"] != "INT96":
            print("table", writer, "decoders_disagree", c["name"], flush=True); gate_ok = False
    if not K.require(gate_ok, f"{writer}: pyarrow and DuckDB decode the file identically"):
        return
    orig_names = set(TABLE.column_names)
    for c in cols:
        if c["name"] in orig_names:
            o = TABLE.column(c["name"]).combine_chunks()
            try:
                oc = o.cast(back.schema.field(c["name"]).type)
                if raw_values(oc, c) != raw_values(back.column(c["name"]).combine_chunks(), c) and not pa.types.is_floating(o.type):
                    print("table", writer, "value_changed_vs_input", c["name"], back.schema.field(c["name"]).type, flush=True)
            except Exception:
                pass
    print("table", writer, "created_by", created[:80], "row_groups", len(fmd[4]), "cols", len(cols), flush=True)
    row0 = 0
    stats_seen = {"exact_flags": 0, "col_index": 0, "bloom": 0, "distinct": 0}
    for gi, rg in enumerate(fmd[4]):
        nrows = rg[3]
        for ci, (c, cc) in enumerate(zip(cols, rg[1])):
            if c["phys"] == "INT96":
                continue
            vals = raw_values(back.column(c["name"]).slice(row0, nrows).combine_chunks(), c)
            tr = summarize(vals)
            md = cc[3]
            tag = f"{writer}/rg{gi}/{c['name']}"
            K.check(writer, tag, "num_values", md.get(5), nrows)
            st = md.get(12) or {}
            if 3 in st:
                K.check(writer, tag, "null_count", st[3], tr["nulls"])
            if 4 in st:
                stats_seen["distinct"] += 1
                K.check(writer, tag, "distinct_count", st[4], tr["distinct"])
            lo, hi = F.decode_stat(c, st.get(6)), F.decode_stat(c, st.get(5))
            if tr["lo"] is not None:
                if lo is not None and not isnan(lo):
                    if not K.check(writer, tag, "min_encloses", le(lo, tr["lo"]), True):
                        print("FINDING detail", tag, "min_value", repr(lo)[:90], "true_min", repr(tr["lo"])[:90], flush=True)
                if hi is not None and not isnan(hi):
                    if not K.check(writer, tag, "max_encloses", le(tr["hi"], hi), True):
                        print("FINDING detail", tag, "max_value", repr(hi)[:90], "true_max", repr(tr["hi"])[:90], flush=True)
            if lo is not None and isnan(lo) or hi is not None and isnan(hi):
                K.check(writer, tag, "nan_in_bounds", True, False)
            for fid, key, truth in ((7, "max", tr["hi"]), (8, "min", tr["lo"])):
                if fid in st:
                    stats_seen["exact_flags"] += 1
                    val = hi if key == "max" else lo
                    if st[fid] and val is not None and truth is not None:
                        if not K.check(writer, tag, f"{key}_exact_flag_true_but_differs", val == truth, True):
                            print("FINDING detail", tag, key, repr(val)[:90], "true", repr(truth)[:90], flush=True)
            # column index + offset index
            if 6 in cc and 4 in cc:
                stats_seen["col_index"] += 1
                cix, _ = F.struct_at(data, cc[6]); oix, _ = F.struct_at(data, cc[4])
                firsts = [pl[3] for pl in oix[1]] + [nrows]
                prev_lo = prev_hi = None
                order = cix.get(4, 0)
                asc_ok = desc_ok = True
                for pi in range(len(oix[1])):
                    pv = vals[firsts[pi]:firsts[pi + 1]]
                    ps = summarize(pv)
                    ptag = f"{tag}/p{pi}"
                    K.check(writer, ptag, "null_page", cix[1][pi], ps["allnull"])
                    if 5 in cix:
                        K.check(writer, ptag, "page_null_count", cix[5][pi], ps["nulls"])
                    if cix[1][pi]:
                        continue
                    plo, phi = F.decode_stat(c, cix[2][pi]), F.decode_stat(c, cix[3][pi])
                    if ps["lo"] is not None:
                        if not (isnan(plo)) and not K.check(writer, ptag, "page_min_encloses", le(plo, ps["lo"]), True):
                            print("FINDING detail", ptag, "page_min", repr(plo)[:90], "true", repr(ps["lo"])[:90], flush=True)
                        if not (isnan(phi)) and not K.check(writer, ptag, "page_max_encloses", le(ps["hi"], phi), True):
                            print("FINDING detail", ptag, "page_max", repr(phi)[:90], "true", repr(ps["hi"])[:90], flush=True)
                    if prev_lo is not None:
                        asc_ok &= plo >= prev_lo and phi >= prev_hi
                        desc_ok &= plo <= prev_lo and phi <= prev_hi
                    prev_lo, prev_hi = plo, phi
                if order == 1:
                    K.check(writer, tag, "boundary_order_ascending_holds", asc_ok, True)
                if order == 2:
                    K.check(writer, tag, "boundary_order_descending_holds", desc_ok, True)
            # bloom filter
            if 14 in md:
                stats_seen["bloom"] += 1
                try:
                    hdr, bits = F.bloom_at(data, md[14])
                    misses = [v for v in set(x for x in vals if x is not None and not isnan(x))
                              if not F.bloom_contains(bits, F.xxh64(F.plain_bytes(c, v)))]
                    if not K.check(writer, tag, "bloom_no_false_negative", len(misses), 0):
                        print("FINDING detail", tag, "bloom_misses", len(misses), "e.g.", repr(sorted(misses)[:3])[:200], flush=True)
                except Exception as e:
                    K.error(writer, tag, "bloom_decode", e)
        row0 += nrows
    print("table", writer, "coverage", stats_seen, flush=True)


# ------------------------------------------------------------------ writers
def w_pyarrow(name, **kw):
    def f(path):
        pq.write_table(TABLE, path, row_group_size=RG, **kw)
    return name, f


def drop(table, names):
    return table.drop_columns([n for n in names if n in table.column_names])


WRITERS = []
sig = inspect.signature(pq.write_table).parameters
WRITERS.append(w_pyarrow("pyarrow-default"))
pi = dict(write_page_index=True, data_page_size=PAGE)
if "bloom_filter_options" in sig:
    pi["bloom_filter_options"] = {c: {"ndv": 5000} for c in TABLE.column_names if c not in ("b",)}
WRITERS.append(w_pyarrow("pyarrow-pageindex", **pi))
if "statistics_truncate_length" in inspect.signature(pq.ParquetWriter).parameters or "statistics_truncate_length" in sig:
    WRITERS.append(w_pyarrow("pyarrow-trunc16", statistics_truncate_length=16, write_page_index=True, data_page_size=PAGE))
if "store_decimal_as_integer" in sig:
    WRITERS.append(w_pyarrow("pyarrow-decint", store_decimal_as_integer=True, write_page_index=True, data_page_size=PAGE))


def w_duckdb(path):
    import duckdb
    con = duckdb.connect(); t = drop(TABLE, ["f16"]); con.register("t", t)
    con.execute(f"COPY t TO '{path}' (FORMAT parquet, ROW_GROUP_SIZE {RG})")
WRITERS.append(("duckdb", w_duckdb))


def w_polars(path):
    import polars as pl
    df = pl.from_arrow(TABLE)
    try:
        df.write_parquet(path, row_group_size=RG, data_page_size=PAGE, statistics="full")
    except TypeError:
        df.write_parquet(path, row_group_size=RG, data_page_size=PAGE, statistics=True)
WRITERS.append(("polars", w_polars))


def w_datafusion_opts(**kw):
    def f(path):
        import datafusion
        from datafusion.dataframe import ParquetWriterOptions
        ctx = datafusion.SessionContext()
        df = ctx.from_arrow(TABLE).repartition(1)
        out = path + ".d"
        opts = ParquetWriterOptions(max_row_group_size=RG, data_pagesize_limit=PAGE, data_page_row_count_limit=500,
                                    bloom_filter_on_write=True, **kw)
        df.write_parquet_with_options(out, opts)
        files = glob.glob(f"{out}/**/*.parquet", recursive=True) or ([out] if os.path.isfile(out) else [])
        shutil.copy(files[0], path)
    return f
WRITERS.append(("datafusion", w_datafusion_opts()))
WRITERS.append(("datafusion-trunc16", w_datafusion_opts(statistics_truncate_length=16, writer_version="2.0")))


def w_duckdb_opts(opts):
    def f(path):
        import duckdb
        con = duckdb.connect(); t = drop(TABLE, ["f16"]); con.register("t", t)
        con.execute(f"COPY t TO '{path}' (FORMAT parquet, ROW_GROUP_SIZE {RG}{opts})")
    return f
WRITERS.append(("duckdb-v2", w_duckdb_opts(", PARQUET_VERSION V2")))
WRITERS.append(("duckdb-dictfallback", w_duckdb_opts(", DICTIONARY_SIZE_LIMIT 512, STRING_DICTIONARY_PAGE_SIZE_LIMIT 2048")))


def w_fastparquet(path):
    import fastparquet
    t = drop(TABLE, ["f16", "dec9", "dec18", "dec38", "dt", "ts_ms"])
    fastparquet.write(path, t.to_pandas(), row_group_offsets=RG, stats=True)
WRITERS.append(("fastparquet", w_fastparquet))

def main():
    only = os.environ.get("QP_WRITERS")
    for name, fn in WRITERS:
        if only and name not in only.split(","):
            continue
        path = os.path.join(ROOT, name + ".parquet")
        try:
            fn(path)
        except Exception as e:
            K.require(False, f"{name} write: {K.err(e)}"); continue
        try:
            audit(name, path)
        except Exception:
            K.require(False, f"{name} audit: " + " || ".join(traceback.format_exc().splitlines()[-6:])[:900])
    K.summary()


if __name__ == "__main__":
    main()
