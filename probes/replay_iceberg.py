"""Historical replay of the metadata-soundness check on Iceberg Java writers (Spark), for one Iceberg release
(QP_ICEBERG, QP_SPARK_RT, QP_PYSPARK). Two summaries are checked against the data each file holds:

  partition values  every row of a data file must map to the file's partition tuple under the spec's transform,
                    computed here with exact integer arithmetic (truncate, hour, day, month, year)
  nested null counts null_value_counts of a leaf = rows where the leaf or any ancestor is null

Edge values are the type extremes and the values next to zero, the same for every transform (no per-bug data).
Targets in the corpus: iceberg#9767 (truncate underflow), #9713 (hour overflow), #18111 (truncate width MAX),
#17561 (null counts of double/float under a null struct); also our iceberg#19023.
"""
import datetime as dt, glob, os, shutil, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import qp_common as K
import pyarrow.parquet as pq

ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "replay_ice"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
IMIN, IMAX, LMIN, LMAX = -2**31, 2**31 - 1, -2**63, 2**63 - 1
INTS = [IMIN, IMIN + 1, IMIN + 9, -10001, -1, 0, 1, 9999, IMAX - 1, IMAX]
LONGS = [LMIN, LMIN + 1, LMIN + 9, -1, 0, 1, LMAX - 1, LMAX]
US_PER_DAY, US_PER_HOUR = 86_400_000_000, 3_600_000_000
# microseconds since epoch: 0001-01-01, just before the epoch, the epoch, 9999-12-31 23:59:59.999999, year 250000
TS = [-62135596800000000, -1, 0, 253402300799999999, 7826683622400000000]
SPECS = [("ti10k", "i", "truncate(10000, i)", "truncate", 10000), ("timax", "i", f"truncate({IMAX}, i)", "truncate", IMAX),
         ("tl10", "l", "truncate(10, l)", "truncate", 10), ("hts", "ts", "hours(ts)", "hour", None),
         ("dts", "ts", "days(ts)", "day", None), ("mts", "ts", "months(ts)", "month", None), ("yts", "ts", "years(ts)", "year", None)]


def civil(days):
    """days since 1970-01-01 -> (year, month), proleptic Gregorian, any range (H. Hinnant's algorithm)."""
    z = days + 719468
    era = (z if z >= 0 else z - 146096) // 146097
    doe = z - era * 146097
    yoe = (doe - doe // 1460 + doe // 36524 - doe // 146096) // 365
    y = yoe + era * 400
    doy = doe - (365 * yoe + yoe // 4 - yoe // 100)
    mp = (5 * doy + 2) // 153
    m = mp + 3 if mp < 10 else mp - 9
    return (y + (1 if m <= 2 else 0), m)


def spec_transform(kind, w, v):
    if v is None:
        return None
    if kind == "truncate":
        return v - (v % w)                      # Python % is non-negative for w > 0: the spec's intent, no overflow
    if kind == "hour":
        return v // US_PER_HOUR
    days = v // US_PER_DAY
    if kind == "day":
        return days
    y, m = civil(days)
    return (y - 1970) * 12 + (m - 1) if kind == "month" else y - 1970


def ts_micros(x):
    if isinstance(x, dt.datetime):
        if x.tzinfo is None:
            x = x.replace(tzinfo=dt.timezone.utc)
        return (x - dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)) // dt.timedelta(microseconds=1)
    return x


def files_of(meta):
    from pyiceberg.table import StaticTable
    t = StaticTable.from_metadata(meta)
    out = []
    for mf in t.current_snapshot().manifests(t.io):
        for e in mf.fetch_manifest_entry(t.io, discard_deleted=True):
            out.append(e.data_file)
    return t, out


def latest(tdir):
    return max(glob.glob(f"{tdir}/metadata/v*.metadata.json"), key=lambda p: int(os.path.basename(p)[1:].split(".")[0]))


def main():
    ice = os.environ.get("QP_ICEBERG", "1.12.0")
    print("jvm spark java", K.use_java(21) or K.use_java(17), flush=True)
    spark = K.spark_iceberg(ROOT, extra={"spark.sql.session.timeZone": "UTC"})
    print("spark", spark.version, "iceberg", ice, flush=True)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
    # ---------------- partition transforms
    for name, col, spec, kind, w in SPECS:
        t = f"hc.db.p_{name}"
        vals = INTS if col == "i" else LONGS if col == "l" else TS
        typ = {"i": "INT", "l": "BIGINT", "ts": "TIMESTAMP"}[col]
        try:
            spark.sql(f"CREATE TABLE {t} (id INT, {col} {typ}) USING iceberg PARTITIONED BY ({spec}) TBLPROPERTIES ('format-version'='2')")
            lit = (lambda v: f"timestamp_micros({v})") if col == "ts" else (lambda v: f"CAST({v} AS {typ})")
            spark.sql(f"INSERT INTO {t} " + " UNION ALL ".join(f"SELECT {k}, {lit(v)}" for k, v in enumerate(vals)))
        except Exception as e:
            K.require(False, f"{name}: write: {K.err(e)}"); continue
        try:
            tbl, files = files_of(latest(f"{ROOT}/hwh/db/p_{name}"))
        except Exception as e:
            K.require(False, f"{name}: manifests: {K.err(e)}"); continue
        for f in files:
            part = f.partition
            pv = part[0] if hasattr(part, "__getitem__") else list(part.__dict__.values())[0]
            arr = pq.read_table(f.file_path.replace("file:", "")).column(col)
            if col == "ts":
                arr = arr.cast("int64")  # year 250000 does not fit a Python datetime
            for v in arr.to_pylist():
                want = spec_transform(kind, w, v)
                if not K.check(f"iceberg-{ice}", f"{name}", f"partition_value({v})", pv, want):
                    print("FINDING detail", ice, name, spec, "value", v, "partition", pv, "spec", want, flush=True)
        # what a reader then returns: a range predicate that must keep every row
        lo = min(vals) if col != "ts" else None
        if col != "ts":
            got = spark.sql(f"SELECT count(*) FROM {t} WHERE {col} >= {lo}").collect()[0][0]
            K.check(f"iceberg-{ice}", name, f"{col}>={lo} count", got, len(vals))
        else:
            got = spark.sql(f"SELECT count(*) FROM {t} WHERE ts > timestamp_micros(0)").collect()[0][0]
            K.check(f"iceberg-{ice}", name, "ts>epoch count", got, sum(v > 0 for v in vals))
    # ---------------- nested null counts (Parquet and ORC)
    rows = [(1, None), (2, (None, None, None, None)), (3, (5, "a", 1.5, 2.5)), (4, None), (5, (7, None, None, 3.5))]
    truth = {"x": 0, "y": 0, "z": 0, "w": 0}
    for _, st in rows:
        for i, k in enumerate("xyzw"):
            truth[k] += 1 if st is None or st[i] is None else 0
    for fmt in ("parquet", "orc"):
        t = f"hc.db.n_{fmt}"
        try:
            spark.sql(f"CREATE TABLE {t} (id INT, st STRUCT<x: INT, y: STRING, z: DOUBLE, w: FLOAT>) USING iceberg "
                      f"TBLPROPERTIES ('format-version'='2', 'write.format.default'='{fmt}')")
            from pyspark.sql import types as ST
            sch = ST.StructType([ST.StructField("id", ST.IntegerType()), ST.StructField("st", ST.StructType([
                ST.StructField("x", ST.IntegerType()), ST.StructField("y", ST.StringType()),
                ST.StructField("z", ST.DoubleType()), ST.StructField("w", ST.FloatType())]))])
            spark.createDataFrame(rows, sch).coalesce(1).writeTo(t).append()
            tbl, files = files_of(latest(f"{ROOT}/hwh/db/n_{fmt}"))
        except Exception as e:
            K.require(False, f"nested {fmt}: {K.err(e)}"); continue
        sch_i = tbl.schema()
        for f in files:
            nvc = dict(f.null_value_counts or {})
            print("table", ice, fmt, "null_value_counts", {k: nvc.get(sch_i.find_field(f"st.{k}").field_id) for k in "xyzw"},
                  "truth", truth, flush=True)
            for k in "xyzw":
                fid = sch_i.find_field(f"st.{k}").field_id
                if fid in nvc:
                    if not K.check(f"iceberg-{ice}", f"nested-{fmt}", f"st.{k}.null_count", nvc[fid], truth[k]):
                        print("FINDING detail", ice, fmt, f"st.{k}", "null_value_count", nvc[fid], "true", truth[k], flush=True)
    spark.stop()
    K.summary()


if __name__ == "__main__":
    main()
