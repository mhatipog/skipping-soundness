import sys, os, duckdb, pyarrow.parquet as pq
out = sys.argv[1]
print("duckdb", duckdb.__version__)
CASES = {
    "uint32_0_max": "SELECT * FROM (VALUES (0::UINTEGER), (4294967295::UINTEGER)) t(c)",
    "uint32_small_jump": "SELECT * FROM (VALUES (1::UINTEGER), (2147483649::UINTEGER)) t(c)",
    "int32_min_max": "SELECT * FROM (VALUES ((-2147483648)::INTEGER), (2147483647::INTEGER)) t(c)",
    "int32_max_min": "SELECT * FROM (VALUES (2147483647::INTEGER), ((-2147483648)::INTEGER)) t(c)",
    "int32_big_jump": "SELECT * FROM (VALUES ((-2000000000)::INTEGER), (2000000000::INTEGER), ((-2000000000)::INTEGER)) t(c)",
    "int64_min_max": "SELECT * FROM (VALUES ((-9223372036854775808)::BIGINT), (9223372036854775807::BIGINT)) t(c)",
    "uint64_0_max": "SELECT * FROM (VALUES (0::UBIGINT), (18446744073709551615::UBIGINT)) t(c)",
    "date_extremes": "SELECT * FROM (VALUES (DATE '0001-01-01'), (DATE '9999-12-31'), (DATE '0001-01-01')) t(c)",
    "int16_ext": "SELECT * FROM (VALUES ((-32768)::SMALLINT), (32767::SMALLINT)) t(c)",
    "uint16_ext": "SELECT * FROM (VALUES (0::USMALLINT), (65535::USMALLINT)) t(c)",
    "int32_ordinary": "SELECT (i * 1000003 % 2000000000 - 1000000000)::INTEGER c FROM range(5000) r(i)",
}
con = duckdb.connect()
for name, q in CASES.items():
    p = os.path.join(out, name + ".parquet")
    con.execute(f"COPY ({q}) TO '{p}' (FORMAT parquet, PARQUET_VERSION V2)")
    want = [r[0] for r in con.execute(f"SELECT c FROM ({q})").fetchall()]
    enc = pq.ParquetFile(p).metadata.row_group(0).column(0).encodings
    res = []
    try:
        got = pq.read_table(p).column(0).to_pylist(); res.append("pyarrow " + ("ok" if got == want else f"WRONG {got}"))
    except Exception as e:
        res.append("pyarrow FAIL " + str(e)[:70])
    try:
        import datafusion
        got = [x for b in datafusion.SessionContext().read_parquet(p).collect() for x in b.column(0).to_pylist()]
        res.append("arrow-rs " + ("ok" if got == want else f"WRONG {got}"))
    except Exception as e:
        res.append("arrow-rs FAIL " + str(e).split("error:")[-1][:60])
    print(f"{name:20s} {enc} | " + " | ".join(res))
