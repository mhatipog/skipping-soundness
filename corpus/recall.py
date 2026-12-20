"""Recall of the corpus pipeline against a known-bug list assembled independently of the corpus search:
bugs our cross-engine testing rediscovered or cited as prior art, plus our own reports.
For each: fetch title/body/created, then trace collect (candidates.jsonl) -> screen (screened.jsonl) -> final.jsonl,
and apply the screen's regexes directly to the text (screen recall independent of the search step).
Writes known.jsonl; in-scope judgement is recorded in recall_judge.py."""
import json, os, subprocess, sys, time, urllib.request
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
D = os.path.dirname(os.path.abspath(__file__))
TOKEN = subprocess.run(["gh", "auth", "token"], capture_output=True, text=True).stdout.strip()
PRIOR = ["duckdb/duckdb#25521", "apache/datafusion#26490", "apache/datafusion#26491", "apache/datafusion#26138",
         "apache/datafusion#15812", "apache/datafusion#25226", "apache/datafusion#18083", "apache/datafusion#24951",
         "apache/datafusion#22142", "apache/iceberg#9130", "apache/iceberg#18723", "apache/iceberg#18605", "apache/iceberg#18111",
         "apache/iceberg#12915", "apache/iceberg#18701", "apache/arrow#46183", "apache/arrow#51626", "pola-rs/polars#22435",
         "delta-io/delta-rs#4894", "delta-io/delta-rs#4990", "delta-io/delta-rs#5007", "delta-io/delta-kernel-rs#2441",
         "apache/iceberg-rust#3315", "trinodb/trino#31908", "trinodb/trino#27274", "trinodb/trino#30544", "duckdb/duckdb-delta#343",
         "apache/iceberg-python#4108", "apache/iceberg-python#4030", "apache/iceberg-python#4404", "apache/iceberg-python#4274",
         "apache/iceberg-python#4350", "duckdb/duckdb#27454",
         "SPARK-60362", "SPARK-60487", "SPARK-59607", "SPARK-60797", "SPARK-60322", "SPARK-60152", "SPARK-59605", "SPARK-57956",
         "SPARK-60326", "SPARK-60380", "ORC-645", "ORC-2226"]
OURS = ["apache/arrow#55618", "trinodb/trino#32153", "apache/datafusion#27455", "apache/datafusion#27456", "apache/arrow-rs#12265",
        "trinodb/trino#32155", "delta-io/delta-rs#5074", "delta-io/delta-rs#5078", "apache/iceberg#19023", "apache/iceberg#19064",
        "apache/iceberg#19110", "SPARK-60319", "SPARK-61738", "SPARK-61739", "SPARK-61740", "SPARK-61741", "ORC-2237", "ORC-2238"]


def get(url, h=None):
    for a in range(4):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=h or {}), timeout=60) as r:
                return json.load(r)
        except Exception as e:  # noqa: BLE001
            err = e; time.sleep(3)
    return {"_error": str(err)}


def fetch(ref):
    if "#" in ref:
        repo, n = ref.split("#")
        d = get(f"https://api.github.com/repos/{repo}/issues/{n}", {"Authorization": f"Bearer {TOKEN}"})
        return {"key": f"gh:{repo}#{n}", "project": repo, "title": d.get("title", ""), "body": (d.get("body") or "")[:1500],
                "created": (d.get("created_at") or "")[:10], "labels": [l["name"] for l in d.get("labels", [])],
                "is_pr": "pull_request" in d, "err": d.get("_error")}
    d = get(f"https://issues.apache.org/jira/rest/api/2/issue/{ref}?fields=summary,description,created,labels,project")
    f = d.get("fields", {})
    return {"key": f"jira:{ref}", "project": ref.split("-")[0], "title": f.get("summary", ""), "body": (f.get("description") or "")[:1500],
            "created": (f.get("created") or "")[:10], "labels": f.get("labels", []), "is_pr": False, "err": d.get("_error")}


keys = lambda f: {json.loads(l)["id"] for l in open(os.path.join(D, f), encoding="utf-8")}
cand, scr, fin = keys("candidates.jsonl"), keys("screened.jsonl"), keys("final.jsonl")
import screen as S  # noqa: E402  (module-level code re-runs the screen; harmless, deterministic)
out = []
for group, refs in (("prior", PRIOR), ("ours", OURS)):
    for ref in refs:
        r = fetch(ref); r["group"] = group
        text = r["title"] + "\n" + r["body"]
        r["screen_wrong"] = bool(S.WRONG.search(text)) or "correctness" in [l.lower() for l in r["labels"]]
        r["screen_skip"] = bool(S.SKIP.search(text))
        r["in_window"] = "2018-01-01" <= r["created"] <= "2026-09-30"
        r["collected"], r["screened"], r["final"] = r["key"] in cand, r["key"] in scr, r["key"] in fin
        out.append(r)
        print(group, ref, r["created"], "win" if r["in_window"] else "---", "C" if r["collected"] else "-", "S" if r["screened"] else "-",
              "F" if r["final"] else "-", "screen:", "W" if r["screen_wrong"] else "w", "K" if r["screen_skip"] else "k", "|", r["title"][:70])
with open(os.path.join(D, "known.jsonl"), "w", encoding="utf-8") as f:
    for r in out:
        f.write(json.dumps(r, ensure_ascii=False) + "\n")
