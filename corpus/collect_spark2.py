"""Widening, step 1: Spark JIRA without the `correctness` label requirement (SPARK-59607 had no label).
Appends new jira:SPARK-* candidates to candidates.jsonl."""
import json, os, sys, time, urllib.parse
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from collect import http, OUT, JQL_WINDOW
JQL = ('project = SPARK AND type = Bug AND (text ~ "pushdown" OR text ~ "push down" OR text ~ "statistics" OR text ~ "pruning" '
       'OR text ~ "row group" OR text ~ "skipping" OR text ~ "PushedFilters") AND (text ~ "incorrect" OR text ~ "wrong" OR text ~ "drops" '
       'OR text ~ "missing rows" OR text ~ "returns no rows")')
seen = {json.loads(l)["id"] for l in open(OUT, encoding="utf-8")}
new, start = [], 0
while True:
    d = http("https://issues.apache.org/jira/rest/api/2/search?" + urllib.parse.urlencode(
        {"jql": JQL + JQL_WINDOW, "startAt": start, "maxResults": 100, "fields": "summary,description,created,status,resolution,labels"}))
    for it in d.get("issues", []):
        f = it["fields"]; key = f"jira:{it['key']}"
        if key in seen:
            continue
        seen.add(key)
        new.append({"id": key, "source": "jira", "project": "SPARK", "title": f["summary"], "created": f["created"][:10],
                    "state": f["status"]["name"], "state_reason": (f.get("resolution") or {}).get("name"), "labels": f.get("labels", []),
                    "url": f"https://issues.apache.org/jira/browse/{it['key']}", "body": (f.get("description") or "")[:1500], "terms": ["jql2"]})
    start += 100
    print("total", d.get("total"), "start", start, file=sys.stderr)
    if start >= d.get("total", 0):
        break
    time.sleep(1)
with open(OUT, "a", encoding="utf-8") as fo:
    for r in new:
        fo.write(json.dumps(r, ensure_ascii=False) + "\n")
print("new SPARK candidates", len(new), "SPARK-59607 included:", any(r["id"] == "jira:SPARK-59607" for r in new))
