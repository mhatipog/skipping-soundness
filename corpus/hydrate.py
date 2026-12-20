"""Restore issue titles and bodies into the corpus files.

The published files carry identifiers, URLs, dates, labels and our codes only; the issue text belongs to its authors
and is fetched here from the public trackers (GitHub REST API, Apache JIRA). Bodies are cut to 1500 characters, as at
collection time. Text edited after collection (2026-12-01) may differ slightly; no code depends on it except the
screening and recall scripts.

Usage: GITHUB_TOKEN=... python hydrate.py     (a token is needed for GitHub's rate limit; `gh auth token` works)
"""
import json, os, subprocess, sys, time, urllib.error, urllib.request

D = os.path.dirname(os.path.abspath(__file__))
TOKEN = os.environ.get("GITHUB_TOKEN") or subprocess.run(["gh", "auth", "token"], capture_output=True, text=True).stdout.strip()
CACHE = os.path.join(D, "_text_cache.json")


def get(url, headers=None):
    for attempt in range(6):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers or {}), timeout=60) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code in (403, 429):
                time.sleep(30 * (attempt + 1)); continue
            if e.code in (404, 410):
                return None
            raise
    raise RuntimeError("rate limited: " + url)


def fetch(key):
    if key.startswith("gh:"):
        repo, n = key[3:].split("#")
        d = get(f"https://api.github.com/repos/{repo}/issues/{n}",
                {"Authorization": f"Bearer {TOKEN}", "Accept": "application/vnd.github+json"} if TOKEN else {})
        return {"title": (d or {}).get("title", ""), "body": ((d or {}).get("body") or "")[:1500]}
    ref = key.split(":", 1)[1]
    d = get(f"https://issues.apache.org/jira/rest/api/2/issue/{ref}?fields=summary,description")
    f = (d or {}).get("fields", {})
    return {"title": f.get("summary", ""), "body": (f.get("description") or "")[:1500]}


def load(name):
    return [json.loads(l) for l in open(os.path.join(D, name), encoding="utf-8") if l.strip()]


def save(name, rows):
    with open(os.path.join(D, name), "w", encoding="utf-8", newline="\n") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")


def main():
    cache = json.load(open(CACHE, encoding="utf-8")) if os.path.exists(CACHE) else {}
    screened, screened2 = load("screened.jsonl"), load("screened2.jsonl")
    by_idx = {i: r["id"] for i, r in enumerate(screened)} | {int(r["idx"]): r["id"] for r in screened2}
    keys = set(by_idx.values()) | {r["key"] for r in load("known.jsonl")}
    todo = sorted(k for k in keys if k not in cache)
    for n, k in enumerate(todo, 1):
        cache[k] = fetch(k)
        if n % 50 == 0:
            json.dump(cache, open(CACHE, "w", encoding="utf-8")); print(f"{n}/{len(todo)}", file=sys.stderr)
        time.sleep(0.3)
    json.dump(cache, open(CACHE, "w", encoding="utf-8"))
    for name in ("screened.jsonl", "screened2.jsonl", "final.jsonl", "corpus.jsonl", "corpus2_c1.jsonl"):
        save(name, [r | cache[r["id"]] for r in load(name)])
    save("known.jsonl", [r | cache[r["key"]] for r in load("known.jsonl")])
    for name in sorted(f for f in os.listdir(D) if f.endswith("_blind.jsonl")):
        save(name, [r | cache[by_idx[int(r["idx"])]] for r in load(name)])
    for name in ("disagreements.jsonl",):
        save(name, [r | {"title": cache[by_idx[int(r["idx"])]]["title"][:110]} for r in load(name)])
    print("hydrated", len(cache), "issues")


if __name__ == "__main__":
    main()
