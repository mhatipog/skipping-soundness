"""Explicit 'where the summary lives' field for final.jsonl (replaces the title keyword heuristic).
open    = summaries stored in or derived from an open file/table format or layout (Parquet/ORC stats, page indexes,
          bloom filters, Iceberg/Delta/Hudi metadata, Hive-style partition values and metastore partitions);
runtime = summaries computed during the query (dynamic/join/runtime filters, DPP);
native  = summaries stored in an engine's own storage (ClickHouse MergeTree, StarRocks, Doris, DuckDB native
          tables, Spark's in-memory cache).
Rule: engines with native storage (ClickHouse, StarRocks, Doris) default to native unless the title names an open
format; other engines default to open; RUNTIME/NATIVE/OPEN list the exceptions."""
import collections, json, os, re, sys
D = os.path.dirname(os.path.abspath(__file__))
FMT = re.compile(r"parquet|orc\b|\borc|iceberg|delta|hudi|manifest|row ?group|page index|column index|stripe|sarg|uniform|partition value|hive partition|s3|glue", re.I)
NAT_ENGINES = {"ClickHouse/ClickHouse", "StarRocks/starrocks", "apache/doris"}
RUNTIME = {1, 18, 19, 37, 79, 81, 82, 88, 157, 172, 173, 265, 273, 290, 291, 292, 301, 303, 305, 343, 399, 697, 53}
NATIVE = {4, 410, 525, 296}
rows = [json.loads(l) for l in open(os.path.join(D, "final.jsonl"), encoding="utf-8")]
# Default to the released annotations. Recompute in memory only on request.
if "--reclassify" in sys.argv:
    if any("title" not in r for r in rows):
        raise SystemExit("Reclassification requires hydrated titles. Run hydrate.py on a working copy.")
    for r in rows:
        if r["idx"] in RUNTIME or re.search(r"runtime filter|dynamic filter|join filter|dynamic.pruning|\bDPP\b", r["title"], re.I):
            r["loc"] = "runtime"
        elif r["idx"] in NATIVE:
            r["loc"] = "native"
        elif r["project"] in NAT_ENGINES:
            r["loc"] = "open" if FMT.search(r["title"]) else "native"
        else:
            r["loc"] = "open"
    with open(os.path.join(D,"reclassified.jsonl"),"x",encoding="utf-8") as out:
        for r in rows:
            print(json.dumps(r,ensure_ascii=False),file=out)
elif any("loc" not in r for r in rows):
    raise SystemExit("No loc field. Use the released final.jsonl or --reclassify with hydrated titles.")
auto = lambda r: any(l.lower().startswith("ai_") for l in r["labels"])


def show(label, sub):
    for loc in ("open", "runtime", "native"):
        s = [r for r in sub if r["loc"] == loc]
        if s:
            x = sum(r["seam"] == "X" for r in s); xm = sum(r["seam"] in "XM" for r in s)
            print(f"{label:34s} {loc:8s} n={len(s):4d}  cross-project {x:3d} ({x/len(s):4.0%})  cross-component {xm:3d} ({xm/len(s):4.0%})")


show("all", rows)
show("contract clauses only", [r for r in rows if r["clause"] in {f"C{i}" for i in range(1,8)}])
show("excluding ai_* reports", [r for r in rows if not auto(r)])
show("created before 2026", [r for r in rows if r["created"] < "2026"])
print("clauses open", collections.Counter(r["clause"] for r in rows if r["loc"] == "open").most_common())
print("clauses native", collections.Counter(r["clause"] for r in rows if r["loc"] == "native").most_common())
print("projects", len(set(r["project"] for r in rows)), "total", len(rows))
