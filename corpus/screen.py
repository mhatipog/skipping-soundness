"""(Frozen: rerunning would renumber screened.jsonl; widening is screen2.py.)
Corpus step 2: keyword screen of candidates.jsonl -> screened.jsonl.

Keep a candidate when its title + body mention both
  (a) a wrong-answer symptom, and
  (b) a skipping mechanism.
GitHub search's OR handling is loose, so step 1 over-collects; this screen is the real filter. JIRA SPARK items
carry the `correctness` label, which counts as (a).
"""
import json, os, re, sys

D = os.path.dirname(os.path.abspath(__file__))
WRONG = re.compile(r"wrong (query )?results?|incorrect (query )?results?|missing rows|rows? (are |were )?(missing|dropped|lost|skipped)|"
                   r"returns? (no|zero|0|fewer|extra|wrong|incorrect) rows|silently|data loss|correctness|wrong answer|"
                   r"incorrect(ly)? (filter|prun|skip)|wrongly (filter|prun|skip)|should return|expected \d+ rows?|"
                   r"returns? empty|empty result|incorrect count|wrong count", re.I)
SKIP = re.compile(r"push ?down|pushed (down )?filter|statistic|\bstats\b|min/?max|row ?group|stripe|page index|column index|"
                  r"bloom|prun|data skipping|skip(ping)? (files|row|stripes|pages)|zone ?map|sarg|searchargument|"
                  r"manifest|partition (filter|value|prun|transform)|dynamic filter|runtime filter|metadata (only|count)|"
                  r"null_?count|lower_?bound|upper_?bound|dictionary filter", re.I)
NOISE = re.compile(r"\b(performance|slow|regression in speed|feature request|proposal|support for|\[feature\]|enhancement)\b", re.I)


def main():
    out = []
    for line in open(os.path.join(D, "candidates.jsonl"), encoding="utf-8"):
        r = json.loads(line)
        text = r["title"] + "\n" + (r["body"] or "")
        w = bool(WRONG.search(text)) or ("correctness" in [l.lower() for l in r["labels"]])
        s = len(set(m.group(0).lower() for m in SKIP.finditer(text)))
        if not (w and s):
            continue
        if NOISE.search(r["title"]) and not WRONG.search(r["title"]):
            continue
        if any(l.lower() in ("enhancement", "feature", "feature request", "type/feature", "performance", "question") for l in r["labels"]):
            continue
        r["score"] = s + 2 * bool(WRONG.search(r["title"])) + 2 * bool(SKIP.search(r["title"]))
        out.append(r)
    out.sort(key=lambda r: -r["score"])
    with open(os.path.join(D, "screened.jsonl"), "w", encoding="utf-8") as f:
        for r in out:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    from collections import Counter
    print("screened", len(out), file=sys.stderr)
    print(Counter(r["project"] for r in out).most_common(), file=sys.stderr)
    print(Counter(r["score"] for r in out).most_common(), file=sys.stderr)


if __name__ == "__main__":
    main()
