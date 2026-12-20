"""Trino 484's Iceberg connector on tables written by Spark + Iceberg (Parquet and ORC) and
pyiceberg 0.12 (Parquet), with edge values in every type and several partition transforms.

Contracts exercised (skip model): float NaN/±0, coarse grid (µs timestamps, decimals near precision, real vs
double casts, bigint vs double casts), string/binary truncated bounds (16-char prefixes, U+10FFFF, U+FFFF),
nested NULL (struct parent vs child), partition transforms (truncate on negatives, bucket, day/month/year/hour
before the epoch), Trino's unwrap rewrites (CAST(ts AS date), date_trunc, year) pushed into partition pruning,
under several session time zones.

Reference: the same predicate in the same Trino over an in-memory copy (memory connector, CTAS of the full
table), so any difference comes from Iceberg pruning (manifests, partitions, file/row-group stats). A decode
check compares the full scan with the rows that were written.
Env: QP_KINDS=sp,spo,py  QP_SPECS=P0,P1,...  QP_ZONES  QP_DEADLINE (s).
"""
import datetime as dtm, decimal, glob, math, os, shutil, struct, subprocess, sys, time
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
T0 = time.time(); DEADLINE = float(os.environ.get("QP_DEADLINE", "2500"))
ICE = os.environ.get("QP_ICEBERG", "1.12.0")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qptice"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "trino==0.340.0"], check=False)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pyarrow as pa, pyarrow.parquet as pq
D = decimal.Decimal
KINDS = os.environ.get("QP_KINDS", "sp,py").split(",")
SPECS = os.environ.get("QP_SPECS", "P0,P1,P2,P3,P4,P5,P6").split(",")
ZONES = os.environ.get("QP_ZONES", "UTC,Asia/Kathmandu,America/St_Johns,Pacific/Kiritimati").split(",")


def use_java(v):
    for k, val in os.environ.items():
        if k.startswith(f"JAVA_HOME_{v}_"):
            os.environ["JAVA_HOME"] = val; os.environ["PATH"] = os.path.join(val, "bin") + os.pathsep + os.environ["PATH"]
            return val
    return None


def f32(x): return struct.unpack("f", struct.pack("f", x))[0]
inf, nan = float("inf"), float("nan")
UTC = dtm.timezone.utc
TSV = [dtm.datetime(1900, 1, 1), dtm.datetime(1969, 12, 31, 23), dtm.datetime(1969, 12, 31, 23, 59, 59, 999999),
       dtm.datetime(1970, 1, 1), dtm.datetime(1970, 1, 1, 0, 0, 0, 1), dtm.datetime(1970, 1, 1, 0, 0, 0, 1000),
       dtm.datetime(1970, 1, 1, 0, 59, 59, 999999), dtm.datetime(2026, 11, 17, 12, 34, 56, 789999),
       dtm.datetime(9999, 12, 31, 23, 59, 59, 999999)]
COLS = {  # name: (arrow type, values, extra literals)
    "d": (pa.float64(), [-inf, -1e308, -1.5, -0.0, 0.0, 5e-324, 1.0, 2.5, 998.0, 1e308, inf, nan], [-1.0, 0.5, 999.0, 1e-300]),
    "f": (pa.float32(), [f32(x) for x in (-inf, -3.4028234663852886e38, -1.5, -0.0, 0.0, 1.401298464324817e-45, 0.1, 1.0, 998.0, 16777216.0, inf)] + [nan],
          [f32(0.5), f32(999.0)]),
    "i": (pa.int32(), [-2147483648, -21, -20, -11, -10, -9, -1, 0, 1, 9, 10, 11, 2147483647], [-15, -5, 5, 15]),
    "l": (pa.int64(), [-9223372036854775808, -9007199254740993, -1, 0, 1, 9007199254740992, 9007199254740993, 9223372036854775807], [-2, 2]),
    "dsm": (pa.decimal128(9, 2), [D(x) for x in ("-9999999.99", "-10.05", "-1.00", "-0.01", "0.00", "0.01", "0.99", "10.05", "9999999.99")],
            [D(x) for x in ("-10.045", "-0.005", "0.005", "10.045")]),
    "dec": (pa.decimal128(38, 10), [D(x) for x in ("-9999999999999999999999999999.9999999999", "-0.0000000001", "0E-10", "0.0000000001", "1.5",
                                                     "1234567890123456789.0123456789", "9999999999999999999999999999.9999999999")],
            [D("0.00000000005"), D("1.49999999995")]),
    "s": (pa.string(), ["", "\x00", "A", "Zz", "a", "a" * 16, "a" * 16 + "b", "a" * 15 + "\U0010FFFF", "a" * 15 + "\U0010FFFF" + "x",
                        "a" * 16 + "\U0001F600", "é" * 20, "߿" * 17, "￿" * 17, "\U0010ffff" * 17, "z" * 40],
          ["a" * 17, "a" * 15 + "\U0010FFFF" * 2, "b", "a" * 15, "￿" * 16, "\U0010ffff" * 16, "é" * 16]),
    "dt": (pa.date32(), [dtm.date(1, 1, 1), dtm.date(1583, 1, 1), dtm.date(1900, 1, 1), dtm.date(1969, 12, 31), dtm.date(1970, 1, 1),
                         dtm.date(2000, 2, 29), dtm.date(2026, 11, 17), dtm.date(9999, 12, 31)],
           [dtm.date(1969, 12, 30), dtm.date(1970, 1, 2), dtm.date(1582, 10, 15)]),
    "ts": (pa.timestamp("us"), TSV, [dtm.datetime(1969, 12, 31, 23, 59, 59, 999000), dtm.datetime(1970, 1, 1, 0, 0, 0, 500),
                                     dtm.datetime(1969, 12, 31, 23, 59, 59)]),
    "tz": (pa.timestamp("us", tz="UTC"), [t.replace(tzinfo=UTC) for t in TSV],
           [t.replace(tzinfo=UTC) for t in (dtm.datetime(1969, 12, 31, 23, 59, 59, 999000), dtm.datetime(1970, 1, 1, 0, 0, 0, 500),
                                            dtm.datetime(1969, 12, 31, 23, 59, 59))]),
    "b": (pa.binary(), [b"", b"\x00", b"\x00\x00", b"a" * 16, b"a" * 16 + b"\x00", b"\x7f", b"\x80", b"\xff" * 16, b"\xff" * 17],
          [b"a" * 15, b"a" * 17, b"\xfe"]),
}
ST_TYPE = pa.struct([pa.field("x", pa.int32()), pa.field("y", pa.string())])
ST_VALS = [None, {"x": None, "y": None}, {"x": -5, "y": None}, {"x": 0, "y": "a"}, {"x": 7, "y": "zz"}, {"x": None, "y": "q"}]
SCHEMA = pa.schema([pa.field("id", pa.int64())] + [pa.field(c, t) for c, (t, _, _) in COLS.items()] + [pa.field("st", ST_TYPE)])
ROWS_PER = 8


def skey(v):
    if isinstance(v, float): return (1, 0.0) if math.isnan(v) else (0, v)
    if isinstance(v, dict): return (0, -10**9 if v is None or v["x"] is None else v["x"])
    return (0, v)


def clusters(vals, k=4):
    s = sorted(vals, key=lambda v: (v is None, skey(v)))
    n = len(s); return [s[j * n // k:(j + 1) * n // k] or s[-1:] for j in range(k)]


def make_units():
    allc = {c: v for c, (_, v, _) in COLS.items()}; allc["st"] = ST_VALS
    cl = {c: clusters(v) for c, v in allc.items()}
    units = []
    for j in range(4): units.append({c: [cl[c][j][r % len(cl[c][j])] for r in range(ROWS_PER)] for c in allc})
    units.append({c: [None] * ROWS_PER for c in allc})  # all-NULL file
    units.append({c: [v[r % len(v)] for r in range(len(v) + 3)] for c, v in allc.items()})  # wide file, uneven length
    wide = max(len(v) for v in units[-1].values())
    units[-1] = {c: (v * 3)[:wide] for c, v in units[-1].items()}
    tabs, start = [], 0
    for u in units:
        n = len(u["d"])
        cols = {"id": pa.array(range(start, start + n), pa.int64())}
        for c, (t, _, _) in COLS.items(): cols[c] = pa.array(u[c], t)
        cols["st"] = pa.array(u["st"], ST_TYPE)
        tabs.append(pa.table(cols, schema=SCHEMA)); start += n
    return tabs


UNITS = make_units(); EXPECT = pa.concat_tables(UNITS).to_pylist()
SPARK_PART = {"P0": "", "P1": "truncate(10, i), bucket(8, l)", "P2": "truncate(4, s), truncate(4, b)", "P3": "days(ts), months(dt)",
              "P4": "hours(tz), years(ts)", "P5": "truncate(100, dsm), st.x", "P6": "dt, years(tz)"}

# ---------------------------------------------------------------- writers
made = []  # (kind, spec, metadata path)
if any(k.startswith("sp") for k in KINDS):
    print("jvm spark java", use_java(21) or use_java(17), flush=True)
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
             .config("spark.jars.packages", f"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{ICE}")
             .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").config("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")
             .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.hc.type", "hadoop").config("spark.sql.catalog.hc.warehouse", f"file://{ROOT}/hwh").getOrCreate())
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
    print("spark", spark.version, "iceberg", ICE, flush=True)
    os.makedirs(f"{ROOT}/units")
    for j, t in enumerate(UNITS): pq.write_table(t, f"{ROOT}/units/u{j}.parquet")
    DDL = ("id BIGINT, d DOUBLE, f FLOAT, i INT, l BIGINT, dsm DECIMAL(9,2), dec DECIMAL(38,10), s STRING, dt DATE, ts TIMESTAMP_NTZ, "
           "tz TIMESTAMP, b BINARY, st STRUCT<x: INT, y: STRING>")
    for kind in [k for k in KINDS if k.startswith("sp")]:
        fmt = "orc" if kind == "spo" else "parquet"
        for spec in SPECS:
            name = f"{kind}_{spec}"
            try:
                part = SPARK_PART[spec]
                spark.sql(f"CREATE TABLE hc.db.{name} ({DDL}) USING iceberg" + (f" PARTITIONED BY ({part})" if part else "") +
                          f" TBLPROPERTIES ('format-version'='2', 'write.format.default'='{fmt}')")
                for j in range(len(UNITS)): spark.read.parquet(f"{ROOT}/units/u{j}.parquet").writeTo(f"hc.db.{name}").append()
                meta = sorted(glob.glob(f"{ROOT}/hwh/db/{name}/metadata/v*.metadata.json"), key=lambda p: int(p.rsplit("/v", 1)[1].split(".")[0]))[-1]
                made.append((kind, spec, meta))
            except Exception as e:  # noqa: BLE001
                print("table", kind, spec, "create failed", str(e).split("\n")[0][:240], flush=True)
    spark.stop()
if "py" in KINDS:
    import pyiceberg
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.schema import Schema
    from pyiceberg.types import (NestedField as F, LongType, DoubleType, FloatType, IntegerType, DecimalType, StringType, DateType,
                                 TimestampType, TimestamptzType, BinaryType, StructType)
    from pyiceberg.partitioning import PartitionSpec, PartitionField
    from pyiceberg.transforms import (IdentityTransform, TruncateTransform, BucketTransform, DayTransform, MonthTransform, HourTransform,
                                      YearTransform)
    print("table pyiceberg", pyiceberg.__version__, flush=True)
    pyc = SqlCatalog("py", uri=f"sqlite:///{ROOT}/py.db", warehouse=f"file://{ROOT}/pwh"); pyc.create_namespace("db")
    PSCHEMA = Schema(F(1, "id", LongType(), required=False), F(2, "d", DoubleType(), required=False), F(3, "f", FloatType(), required=False),
                     F(4, "i", IntegerType(), required=False), F(5, "l", LongType(), required=False), F(6, "dsm", DecimalType(9, 2), required=False),
                     F(7, "dec", DecimalType(38, 10), required=False), F(8, "s", StringType(), required=False), F(9, "dt", DateType(), required=False),
                     F(10, "ts", TimestampType(), required=False), F(11, "tz", TimestamptzType(), required=False),
                     F(12, "b", BinaryType(), required=False),
                     F(13, "st", StructType(F(14, "x", IntegerType(), required=False), F(15, "y", StringType(), required=False)), required=False))
    PF = lambda sid, fid, tr, nm: PartitionField(source_id=sid, field_id=fid, transform=tr, name=nm)  # noqa: E731
    PY_PART = {"P0": [], "P1": [PF(4, 1000, TruncateTransform(10), "i_t"), PF(5, 1001, BucketTransform(8), "l_b")],
               "P2": [PF(8, 1000, TruncateTransform(4), "s_t"), PF(12, 1001, TruncateTransform(4), "b_t")],
               "P3": [PF(10, 1000, DayTransform(), "ts_d"), PF(9, 1001, MonthTransform(), "dt_m")],
               "P4": [PF(11, 1000, HourTransform(), "tz_h"), PF(10, 1001, YearTransform(), "ts_y")],
               "P5": [PF(6, 1000, TruncateTransform(100), "dsm_t"), PF(14, 1001, IdentityTransform(), "st_x")],
               "P6": [PF(9, 1000, IdentityTransform(), "dt_i"), PF(11, 1001, YearTransform(), "tz_y")]}
    for spec in SPECS:
        name = f"py_{spec}"
        try:
            tbl = pyc.create_table(f"db.{name}", schema=PSCHEMA, partition_spec=PartitionSpec(*PY_PART[spec]))
            for t in UNITS: tbl.append(t)
            made.append(("py", spec, pyc.load_table(f"db.{name}").metadata_location.replace("file://", "")))
        except Exception as e:  # noqa: BLE001
            print("table py", spec, "create failed", str(e).split("\n")[0][:240], flush=True)

# ---------------------------------------------------------------- Trino
print("jvm trino java", use_java(25), flush=True)
import trino, trino_server
FS = {"fs.hadoop.enabled": "true", "iceberg.register-table-procedure.enabled": "true"}
CANDIDATES = [
    {"connector.name": "iceberg", "iceberg.catalog.type": "TESTING_FILE_METASTORE", "hive.metastore.catalog.dir": f"file://{ROOT}/imeta", **FS},
    {"connector.name": "iceberg", "iceberg.catalog.type": "hive_metastore", "hive.metastore": "file",
     "hive.metastore.catalog.dir": f"file://{ROOT}/imeta", **FS},
]
started = None
for n_, cfg in enumerate(CANDIDATES):
    try:
        trino_server.start(f"{ROOT}/trino{n_}", plugins=("iceberg", "memory"), catalogs={"iceberg": cfg, "memory": {"connector.name": "memory"}})
        started = cfg; print("jvm iceberg catalog config", n_, flush=True); break
    except SystemExit:
        print("jvm iceberg catalog config", n_, "failed", flush=True)
if not started:
    print("SUMMARY checks 0 wrong 0 (no Trino Iceberg catalog)", flush=True); print("done", flush=True); sys.exit(0)

_conns = {}
def q(sql, zone="UTC"):
    if zone not in _conns:
        _conns[zone] = trino.dbapi.connect(host="localhost", port=18080, user="qp", catalog="iceberg", schema="qp", timezone=zone)
    cur = _conns[zone].cursor(); cur.execute(sql); return cur.fetchall()
q(f"CREATE SCHEMA IF NOT EXISTS iceberg.qp WITH (location = 'file://{ROOT}/ischema')")


# ---------------------------------------------------------------- literals and predicates
def ustr(s):
    out = []
    for ch in s:
        o = ord(ch)
        if 32 <= o < 127 and ch not in "'\\": out.append(ch)
        elif ch == "'": out.append("''")
        elif o <= 0xFFFF: out.append("\\%04X" % o)
        else: out.append("\\+%06X" % o)
    return "U&'" + "".join(out) + "'"


def lit(c, v):
    t = COLS[c][0] if c in COLS else pa.int32()
    if pa.types.is_floating(t):
        T = "DOUBLE" if t == pa.float64() else "REAL"
        if math.isnan(v): return f"CAST(nan() AS {T})"
        if math.isinf(v): return f"CAST({'-' if v < 0 else ''}infinity() AS {T})"
        return f"{T} '{repr(v)}'"
    if t == pa.int32(): return str(v)
    if t == pa.int64(): return f"BIGINT '{v}'"
    if pa.types.is_decimal(t): return f"DECIMAL '{format(v, 'f')}'"
    if t == pa.string(): return ustr(v)
    if t == pa.date32(): return f"DATE '{v.isoformat()}'"
    if t == pa.timestamp("us"): return f"TIMESTAMP '{v.isoformat(sep=' ', timespec='microseconds')}'"
    if pa.types.is_timestamp(t): return f"TIMESTAMP '{v.replace(tzinfo=None).isoformat(sep=' ', timespec='microseconds')} UTC'"
    if t == pa.binary(): return f"X'{v.hex()}'"
    raise ValueError(c)


def col_preds(cexpr, lits):
    preds = [f"{cexpr} IS NULL", f"{cexpr} IS NOT NULL"]
    for k, L in enumerate(lits):
        L2 = lits[(k + 1) % len(lits)]
        preds += [f"{cexpr} = {L}", f"{cexpr} <> {L}", f"{cexpr} < {L}", f"{cexpr} <= {L}", f"{cexpr} > {L}", f"{cexpr} >= {L}",
                  f"{cexpr} IN ({L}, {L2})", f"{cexpr} NOT IN ({L}, {L2})", f"{cexpr} BETWEEN {L} AND {L2}",
                  f"NOT ({cexpr} BETWEEN {L} AND {L2})", f"{cexpr} IS DISTINCT FROM {L}"]
    return preds


BASE = []  # zone-independent predicates
for c, (_, vals, extra) in COLS.items():
    seen, lits = set(), []
    for v in sorted(vals + extra, key=skey):
        r = repr(v) if not isinstance(v, float) else (repr(v) if not math.isnan(v) else "nan")
        if r not in seen: seen.add(r); lits.append(lit(c, v))
    if c != "tz": BASE += col_preds(c, lits)
BASE += ["st IS NULL", "st IS NOT NULL", "st.y = 'a'", "st.y IS NULL", "st.y > 'q'"] + col_preds("st.x", [str(x) for x in (-5, -1, 0, 7, 8)])
for L in ("DOUBLE '0.1'", "DOUBLE '0.10000000149011612'", "DOUBLE '16777217'", "DOUBLE '998'", "DOUBLE '-0.0'", "nan()", "DOUBLE '1e-46'"):
    BASE += [f"CAST(f AS double) {op} {L}" for op in ("=", "<>", "<", "<=", ">", ">=")] + [f"f = {L}", f"f > {L}"]
for L in ("DOUBLE '9007199254740992'", "DOUBLE '9007199254740993'", "DOUBLE '9.223372036854776E18'", "DOUBLE '-9.223372036854776E18'"):
    BASE += [f"CAST(l AS double) {op} {L}" for op in ("=", "<>", "<", "<=", ">", ">=")] + [f"l = {L}", f"l >= {L}"]
for L in ("DOUBLE '9.5'", "DOUBLE '-10.5'", "DOUBLE '2147483647.5'", "REAL '-20.5'"):
    BASE += [f"i {op} {L}" for op in ("=", "<", ">", ">=")] + [f"CAST(i AS double) <= {L}"]
for L in ("DOUBLE '10.05'", "DOUBLE '-0.01'", "DOUBLE '0.005'", "REAL '0.99'"):
    BASE += [f"dsm {op} {L}" for op in ("=", "<", ">", "<>")] + [f"CAST(dsm AS double) >= {L}"]
BASE += [f"CAST(dsm AS decimal(3,1)) {op} DECIMAL '10.1'" for op in ("=", "<", ">")] + [f"CAST(dec AS double) {op} DOUBLE '1e28'" for op in ("<", ">")]
BASE += [f"starts_with(s, {ustr(p)})" for p in ("a", "a" * 16, "a" * 15 + "\U0010FFFF", "￿", "\U0010ffff" * 16, "")]
BASE += [f"s LIKE {ustr(p + '%')}" for p in ("a", "a" * 16, "a" * 15 + "\U0010FFFF", "￿", "z" * 17)]
BASE += [f"substr(s, 1, 16) = {ustr('a' * 16)}", f"length(s) = 16", f"CAST(s AS varchar(16)) = {ustr('a' * 16)}"]
DATES = sorted({t.date() for t in TSV} | {dtm.date(1969, 12, 30), dtm.date(1970, 1, 2)})
UNITS_T = ("hour", "day", "month", "year")


def time_preds(c, kind):
    out = []
    if kind != "date":
        out += [f"CAST({c} AS date) {op} DATE '{d}'" for d in DATES for op in ("=", "<", "<=", ">", ">=", "<>")]
    for u in (UNITS_T if kind != "date" else UNITS_T[1:]):
        for v in TSV:
            L = f"TIMESTAMP '{v.isoformat(sep=' ', timespec='microseconds')}'" if kind != "date" else f"DATE '{v.date()}'"
            if kind == "tz": L = L[:-1] + " UTC'"
            out += [f"date_trunc('{u}', {c}) = date_trunc('{u}', {L})", f"date_trunc('{u}', {c}) < date_trunc('{u}', {L})",
                    f"date_trunc('{u}', {c}) >= date_trunc('{u}', {L})"]
    out += [f"year({c}) {op} {y}" for y in (1, 1900, 1969, 1970, 2026, 9999) for op in ("=", "<", ">=", "<>")]
    if kind == "tz":
        out += [f"tz {op} TIMESTAMP '{v.isoformat(sep=' ', timespec='microseconds')}'" for v in TSV for op in ("=", "<", ">=")]
        out += [f"CAST(tz AS timestamp(6)) {op} TIMESTAMP '{v.isoformat(sep=' ', timespec='microseconds')}'" for v in TSV for op in ("=", "<", ">=")]
        out += [f"day(tz) = 31", f"hour(tz) = 23", f"CAST(tz AS date) = current_date"]
    if kind == "ts":
        out += [f"CAST(ts AS timestamp(3)) {op} TIMESTAMP '{v.isoformat(sep=' ', timespec='milliseconds')}'" for v in TSV for op in ("=", "<", ">")]
    return out


BASE += time_preds("ts", "ts") + time_preds("dt", "date")
tzlits = []
seen = set()
for v in sorted(COLS["tz"][1] + COLS["tz"][2]):
    if v not in seen: seen.add(v); tzlits.append(lit("tz", v))
TZP = col_preds("tz", tzlits) + time_preds("tz", "tz")
if os.environ.get("QP_ONLY"):  # regex on the predicate text, e.g. QP_ONLY=dec
    import re
    BASE = [p for p in BASE if re.search(os.environ["QP_ONLY"], p)]; TZP = [p for p in TZP if re.search(os.environ["QP_ONLY"], p)]
print("table predicates base", len(BASE), "tz", len(TZP), "zones", ZONES, flush=True)


# ---------------------------------------------------------------- run
def same(a, b):
    if isinstance(a, float) and isinstance(b, float):
        if math.isnan(a) or math.isnan(b): return math.isnan(a) and math.isnan(b)
        return a == b and math.copysign(1, a) == math.copysign(1, b)
    if isinstance(a, dtm.datetime) and isinstance(b, dtm.datetime):
        if (a.tzinfo is None) != (b.tzinfo is None): return False
        return a == b
    return a == b


def ref_counts(rt, preds, zone):
    out = {}
    for k in range(0, len(preds), 80):
        chunk = preds[k:k + 80]
        sel = ", ".join(f"count_if({p}), coalesce(sum(if({p}, id)), 0)" for p in chunk)
        try:
            row = q(f"SELECT {sel} FROM {rt}", zone)[0]
            for m, p in enumerate(chunk): out[p] = (row[2 * m], row[2 * m + 1])
        except Exception:  # noqa: BLE001
            for p in chunk:
                try: r = q(f"SELECT count_if({p}), coalesce(sum(if({p}, id)), 0) FROM {rt}", zone)[0]; out[p] = (r[0], r[1])
                except Exception as e:  # noqa: BLE001
                    out[p] = None; print("table skip", zone, "|", p, "|", str(e).split("\n")[0][:120], flush=True)
    return out


total = wrong = errs = 0
by = {}
for n_, (kind, spec, meta) in enumerate(made):
    if time.time() - T0 > DEADLINE: print("table deadline reached", flush=True); break
    import json
    tloc, mfile = json.load(open(meta))["location"], os.path.basename(meta)
    name = f"t{n_}"
    try:
        q(f"CALL iceberg.system.register_table(schema_name => 'qp', table_name => '{name}', table_location => '{tloc}', "
          f"metadata_file_name => '{mfile}')")
        files = q(f'SELECT count(*) FROM iceberg.qp."{name}$files"')[0][0]
        q(f"CREATE TABLE memory.default.r{n_} AS SELECT * FROM iceberg.qp.{name}")
    except Exception as e:  # noqa: BLE001
        print("table", kind, spec, "register/copy failed", str(e).split("\n")[0][:240], flush=True); continue
    rt, it = f"memory.default.r{n_}", f"iceberg.qp.{name}"
    # decode check: full scan vs the rows written
    rows = q(f"SELECT id, d, f, i, l, dsm, dec, s, dt, ts, tz, b, st.x, st.y, st IS NULL FROM {it} ORDER BY id")
    dec_bad = 0
    for r, e in zip(rows, EXPECT):
        want = [e["id"], e["d"], e["f"], e["i"], e["l"], e["dsm"], e["dec"], e["s"], e["dt"], e["ts"],
                None if e["tz"] is None else e["tz"].astimezone(UTC), e["b"],
                None if e["st"] is None else e["st"]["x"], None if e["st"] is None else e["st"]["y"], e["st"] is None]
        got = list(r)
        if got[10] is not None: got[10] = got[10].astimezone(UTC)
        if isinstance(got[2], float): got[2] = f32(got[2])
        for cn, a, b in zip(("id", "d", "f", "i", "l", "dsm", "dec", "s", "dt", "ts", "tz", "b", "st.x", "st.y", "st_null"), want, got):
            if not same(a, b):
                dec_bad += 1
                if dec_bad <= 8: print("FINDING decode", kind, spec, "id", e["id"], cn, "| want", repr(a)[:80], "| got", repr(b)[:80], flush=True)
    if len(rows) != len(EXPECT): print("FINDING decode", kind, spec, "rows", len(rows), "want", len(EXPECT), flush=True); dec_bad += 1
    total += 1; wrong += dec_bad > 0
    print("table", kind, spec, "files", files, "rows", len(rows), "decode_bad", dec_bad, f"t={int(time.time() - T0)}s", flush=True)
    for zone in ZONES:
        preds = (BASE if zone == "UTC" else []) + TZP
        ref = ref_counts(rt, preds, zone)
        for p in preds:
            if ref.get(p) is None: continue
            if time.time() - T0 > DEADLINE: break
            try: got = tuple(q(f"SELECT count(*), coalesce(sum(id), 0) FROM {it} WHERE {p}", zone)[0])
            except Exception as e:  # noqa: BLE001
                got = ("error", str(e).split("\n")[0][:160]); errs += 1
            total += 1
            if got != tuple(ref[p]):
                wrong += 1; by[(kind, spec)] = by.get((kind, spec), 0) + 1
                print("FINDING", kind, spec, zone, "|", p, "| want", tuple(ref[p]), "| got", got, flush=True)
    print("table", kind, spec, "done wrong_so_far", wrong, f"t={int(time.time() - T0)}s", flush=True)
    q(f"DROP TABLE {rt}")
print("SUMMARY checks", total, "wrong", wrong, "errors", errs, "by", by, flush=True)
print("done", flush=True)
