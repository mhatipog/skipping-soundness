"""Corpus step 1: collect candidate historical wrong-result bugs in data skipping.

Sources: GitHub issue search (REST) per repository and ASF JIRA (JQL). Window: created 2018-01-01 .. 2026-09-30,
i.e. before this study's own reports (October 2026 onward), so the corpus is independent of this work.
Output: candidates.jsonl with id, source, project, title, created, state, labels, url and the first 1500 body chars.
Step 2 (screen.py) filters by keyword; step 3 is classification by the codebook (classify.py).
"""
import json, os, subprocess, sys, time, urllib.parse, urllib.request

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "candidates.jsonl")
TOKEN = subprocess.run(["gh", "auth", "token"], capture_output=True, text=True).stdout.strip()
WINDOW = "created:2018-01-01..2026-09-30"
REPOS = ["apache/iceberg", "apache/iceberg-python", "apache/iceberg-rust", "delta-io/delta", "delta-io/delta-rs",
         "delta-io/delta-kernel-rs", "apache/arrow", "apache/arrow-rs", "apache/datafusion", "apache/datafusion-comet",
         "duckdb/duckdb", "duckdb/duckdb-delta", "duckdb/duckdb-iceberg", "trinodb/trino", "prestodb/presto",
         "pola-rs/polars", "ClickHouse/ClickHouse", "apache/parquet-java", "apache/hudi", "apache/doris", "StarRocks/starrocks",
         "apache/arrow-go", "apache/parquet-cpp", "dask/fastparquet", "facebookincubator/velox", "apache/spark"]
SKIP_TERMS = ["pushdown", "push down", "statistics", "pruning", "skipping", "row group", "bloom filter", "page index",
              "min/max", "partition filter", "zone map", "manifest"]
WRONG = '"wrong result" OR "incorrect result" OR "wrong results" OR "incorrect results" OR "missing rows"'
JQL = {
    "SPARK": 'project = SPARK AND labels = correctness AND (text ~ "pushdown" OR text ~ "statistics" OR text ~ "pruning" OR text ~ "skipping" OR text ~ "row group" OR text ~ "partition" OR text ~ "filter")',
    "ORC": 'project = ORC AND type = Bug AND (text ~ "statistics" OR text ~ "SearchArgument" OR text ~ "sarg" OR text ~ "predicate" OR text ~ "pushdown" OR text ~ "skip")',
    "PARQUET": 'project = PARQUET AND type = Bug AND (text ~ "statistics" OR text ~ "filter" OR text ~ "column index" OR text ~ "bloom" OR text ~ "min max")',
    "HIVE": 'project = HIVE AND type = Bug AND (text ~ "wrong result" OR text ~ "incorrect result") AND (text ~ "ppd" OR text ~ "pushdown" OR text ~ "statistics" OR text ~ "sarg")',
    "IMPALA": 'project = IMPALA AND (labels = correctness OR text ~ "wrong result" OR text ~ "incorrect result") AND (text ~ "statistics" OR text ~ "min/max" OR text ~ "pruning" OR text ~ "page index" OR text ~ "runtime filter")',
    "ARROW": 'project = ARROW AND type = Bug AND (text ~ "wrong result" OR text ~ "incorrect result") AND (text ~ "statistics" OR text ~ "filter" OR text ~ "pushdown")',
}
JQL_WINDOW = ' AND created >= "2018-01-01" AND created <= "2026-09-30"'


def http(url, headers=None):
    for attempt in range(6):
        try:
            req = urllib.request.Request(url, headers=headers or {})
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code in (403, 429):
                time.sleep(30 * (attempt + 1)); continue
            if e.code == 422:
                return {"items": []}
            raise
    raise RuntimeError("rate limited: " + url)


def gh_search(q):
    out, page = [], 1
    h = {"Authorization": f"Bearer {TOKEN}", "Accept": "application/vnd.github+json"}
    while True:
        url = "https://api.github.com/search/issues?" + urllib.parse.urlencode({"q": q, "per_page": 100, "page": page})
        d = http(url, h); items = d.get("items", [])
        out += items
        time.sleep(2.2)  # 30 search requests per minute
        if len(items) < 100 or page >= 10:
            return out, d.get("total_count", 0)
        page += 1


def main():
    seen = {}
    if os.path.exists(OUT):
        for l in open(OUT, encoding="utf-8"):
            r = json.loads(l); seen[r["id"]] = r
    # sanity: a known hit must come back (gh search can be silently empty)
    known, _ = gh_search('repo:duckdb/duckdb is:issue "NaN" statistics parquet')
    print("sanity duckdb NaN stats hits:", len(known), file=sys.stderr)
    for repo in REPOS:
        for term in SKIP_TERMS:
            q = f'repo:{repo} is:issue "{term}" {WRONG} {WINDOW}'
            items, total = gh_search(q)
            print(repo, term, total, file=sys.stderr)
            for it in items:
                if "pull_request" in it:
                    continue
                key = f"gh:{repo}#{it['number']}"
                r = seen.setdefault(key, {"id": key, "source": "github", "project": repo, "title": it["title"],
                                          "created": it["created_at"][:10], "state": it["state"], "state_reason": it.get("state_reason"),
                                          "labels": [l["name"] for l in it.get("labels", [])], "url": it["html_url"],
                                          "body": (it.get("body") or "")[:1500], "terms": []})
                if term not in r["terms"]:
                    r["terms"].append(term)
    for proj, jql in JQL.items():
        start = 0
        while True:
            url = "https://issues.apache.org/jira/rest/api/2/search?" + urllib.parse.urlencode(
                {"jql": jql + JQL_WINDOW, "startAt": start, "maxResults": 100,
                 "fields": "summary,description,created,status,resolution,labels,issuetype"})
            d = http(url)
            for it in d.get("issues", []):
                f = it["fields"]; key = f"jira:{it['key']}"
                seen.setdefault(key, {"id": key, "source": "jira", "project": proj, "title": f["summary"], "created": f["created"][:10],
                                      "state": f["status"]["name"], "state_reason": (f.get("resolution") or {}).get("name"),
                                      "labels": f.get("labels", []), "url": f"https://issues.apache.org/jira/browse/{it['key']}",
                                      "body": (f.get("description") or "")[:1500], "terms": ["jql"]})
            print(proj, start, d.get("total"), file=sys.stderr)
            start += 100
            if start >= d.get("total", 0):
                break
            time.sleep(1)
    with open(OUT, "w", encoding="utf-8") as f:
        for r in seen.values():
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print("candidates", len(seen), file=sys.stderr)


if __name__ == "__main__":
    main()
