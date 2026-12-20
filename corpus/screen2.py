"""Widening, step 2: broadened symptom pattern (WRONG2, tested in recall_judge.py) over all candidates, minus items
already in screened.jsonl. Writes screened2.jsonl with idx starting at 1000 so the first pass keeps its numbering."""
import json, os, re, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import screen as S
D = os.path.dirname(os.path.abspath(__file__))
WRONG2 = re.compile(S.WRONG.pattern + r"|\b(drops?|dropped|dropping|loses|lost|misses|missing|skips?|skipped|excludes?|omits?)\b[^.\n]{0,40}\b(rows?|matches|matching|values|data|files?|row groups?|partitions?|NaN|nulls?)\b|"
                    r"may be incorrect|can be incorrect|wrong (statistics|stats|min|max|values?|bounds?|rows)|incorrect (statistics|stats|min|max|values?|bounds?|rows)|"
                    r"prunes? (matching|valid|all)|returns? rows (of|from|that)|extra rows|treat(s|ed)? .{0,30} as different|shifts?|wraps?|overflow", re.I)
NOISE_LABELS = ("enhancement", "feature", "feature request", "type/feature", "performance", "question")
old = {json.loads(l)["id"] for l in open(os.path.join(D, "screened.jsonl"), encoding="utf-8")}
out = []
for l in open(os.path.join(D, "candidates.jsonl"), encoding="utf-8"):
    r = json.loads(l)
    if r["id"] in old:
        continue
    t = r["title"] + "\n" + (r["body"] or "")
    w = bool(WRONG2.search(t)) or "correctness" in [x.lower() for x in r["labels"]]
    if not (w and S.SKIP.search(t)):
        continue
    if S.NOISE.search(r["title"]) and not WRONG2.search(r["title"]):
        continue
    if any(x.lower() in NOISE_LABELS for x in r["labels"]):
        continue
    if r["created"] > "2026-09-30":
        continue
    out.append(r)
out.sort(key=lambda r: r["id"])
with open(os.path.join(D, "screened2.jsonl"), "w", encoding="utf-8") as f:
    for n, r in enumerate(out):
        r["idx"] = 1000 + n
        f.write(json.dumps(r, ensure_ascii=False) + "\n")
from collections import Counter
print("new screened", len(out)); print(Counter(r["project"] for r in out).most_common(12))
known = {"gh:apache/datafusion#18083", "gh:apache/iceberg#9130", "gh:apache/iceberg#18111", "gh:apache/arrow#51626", "jira:SPARK-59607"}
print("previously missed known bugs now screened:", sorted(known & {r["id"] for r in out}))
