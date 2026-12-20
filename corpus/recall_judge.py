"""In-scope judgement for known.jsonl (by codebook rules, from title and text) and recall of each pipeline stage.
Then tests a broadened symptom regex (WRONG2) on the known texts and counts how many extra candidates it would screen in."""
import json, os, re, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
D = os.path.dirname(os.path.abspath(__file__))
# in-scope = wrong answer or wrong table state caused by a skipping summary; issues only (fix PRs excluded)
IN = {"gh:duckdb/duckdb#25521", "gh:apache/datafusion#15812", "gh:apache/datafusion#25226", "gh:apache/datafusion#18083",
      "gh:apache/iceberg#9130", "gh:apache/iceberg#18111", "gh:apache/arrow#51626", "gh:trinodb/trino#30544",
      "gh:duckdb/duckdb-delta#343", "jira:SPARK-59607",
      # outside the window (used for screen-only recall)
      "gh:apache/datafusion#26490", "gh:apache/datafusion#26491", "gh:apache/iceberg#18723", "gh:apache/iceberg#18605",
      "gh:apache/iceberg#18701", "gh:delta-io/delta-rs#4894", "gh:delta-io/delta-rs#4990", "gh:delta-io/delta-rs#5007",
      "gh:apache/iceberg-rust#3315", "gh:trinodb/trino#31908", "gh:apache/iceberg-python#4274", "gh:apache/iceberg-python#4350",
      "jira:SPARK-60362", "jira:SPARK-60487", "jira:SPARK-60797", "jira:SPARK-60322", "jira:SPARK-60152", "jira:SPARK-60326",
      "jira:SPARK-60380",
      "gh:apache/arrow#55618", "gh:apache/datafusion#27455", "gh:apache/datafusion#27456", "gh:delta-io/delta-rs#5074",
      "gh:delta-io/delta-rs#5078", "gh:apache/iceberg#19023", "gh:apache/iceberg#19064", "gh:apache/iceberg#19110",
      "jira:SPARK-61738", "jira:SPARK-61739", "jira:ORC-2237", "jira:ORC-2238"}
MAYBE = {"gh:apache/arrow#46183"}
known = [json.loads(l) for l in open(os.path.join(D, "known.jsonl"), encoding="utf-8")]
ins = [k for k in known if k["key"] in IN]
win = [k for k in ins if k["in_window"]]
print(f"known in-scope: {len(ins)} (in window {len(win)}, outside {len(ins) - len(win)}); maybe: {len(MAYBE)}")
c = [k for k in win if k["collected"]]; s = [k for k in c if k["screened"]]; f = [k for k in s if k["final"]]
print(f"in window: collected {len(c)}/{len(win)}, screened {len(s)}/{len(c)}, final {len(f)}/{len(s)}  => pipeline recall {len(f)}/{len(win)}")
for k in win:
    print("   ", "C" if k["collected"] else "-", "S" if k["screened"] else "-", "F" if k["final"] else "-", k["key"], "|", k["title"][:70])
passes = lambda k, W: (bool(W.search(k["title"] + "\n" + k["body"])) or "correctness" in [l.lower() for l in k["labels"]]) and k["screen_skip"]
import screen as S  # noqa: E402
print(f"screen alone on all in-scope known texts: {sum(passes(k, S.WRONG) for k in ins)}/{len(ins)}")
WRONG2 = re.compile(S.WRONG.pattern + r"|\b(drops?|dropped|dropping|loses|lost|misses|missing|skips?|skipped|excludes?|omits?)\b[^.\n]{0,40}\b(rows?|matches|matching|values|data|files?|row groups?|partitions?|NaN|nulls?)\b|"
                     r"may be incorrect|can be incorrect|wrong (statistics|stats|min|max|values?|bounds?|rows)|incorrect (statistics|stats|min|max|values?|bounds?|rows)|"
                     r"prunes? (matching|valid|all)|returns? rows (of|from|that)|extra rows|treat(s|ed)? .{0,30} as different|shifts?|wraps?|overflow", re.I)
print(f"broadened screen on all in-scope known texts: {sum(passes(k, WRONG2) for k in ins)}/{len(ins)}")
for k in ins:
    if not passes(k, WRONG2):
        print("   still missed:", k["key"], "|", k["title"][:80], "| skip-term" if k["screen_skip"] else "| NO skip-term")
extra = 0
for l in open(os.path.join(D, "candidates.jsonl"), encoding="utf-8"):
    r = json.loads(l); t = r["title"] + "\n" + (r["body"] or "")
    if S.SKIP.search(t) and WRONG2.search(t) and not (S.WRONG.search(t) or "correctness" in [x.lower() for x in r["labels"]]):
        extra += 1
print("extra candidates the broadened screen would add:", extra)
