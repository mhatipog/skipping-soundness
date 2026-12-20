"""Agreement over the full first screen: merge the second-pass files, report kappa against the first pass over all
708 screened items, write the disagreement list (disagreements.jsonl) for adjudication. The second pass ran in five
independent batches with the same instructions; the 20% sample was coded before the later codebook additions."""
import collections, glob, json, os
D = os.path.dirname(os.path.abspath(__file__))
rows = [json.loads(l) for l in open(os.path.join(D, "screened.jsonl"), encoding="utf-8")]
c1 = {json.loads(l)["idx"]: json.loads(l) for l in open(os.path.join(D, "corpus.jsonl"), encoding="utf-8")}
c2 = {}
for f in ["sample2_coder2.jsonl"] + sorted(glob.glob(os.path.join(D, "rest_*_coder2.jsonl"))):
    for l in open(os.path.join(D, os.path.basename(f)), encoding="utf-8"):
        r = json.loads(l); c2[r["idx"]] = r
missing = [i for i in range(len(rows)) if i not in c2]
print("second pass coded", len(c2), "missing", len(missing), missing[:20])
with open(os.path.join(D, "coder2_all.jsonl"), "w", encoding="utf-8") as f:
    for i in sorted(c2):
        f.write(json.dumps(c2[i], ensure_ascii=False) + "\n")


def kappa(pairs):
    n = len(pairs); po = sum(a == b for a, b in pairs) / n
    ca, cb = collections.Counter(a for a, _ in pairs), collections.Counter(b for _, b in pairs)
    pe = sum(ca[k] * cb[k] for k in set(ca) | set(cb)) / n / n
    return (po - pe) / (1 - pe), po, n


idx = sorted(c2)
k, po, n = kappa([(i in c1, bool(c2[i]["include"])) for i in idx])
print(f"inclusion kappa={k:.2f} agree={po:.0%} n={n}; c1 in={sum(i in c1 for i in idx)} c2 in={sum(bool(c2[i]['include']) for i in idx)}")
both = [i for i in idx if i in c1 and c2[i]["include"]]
for f in ("clause", "seam", "side"):
    k, po, n = kappa([(c1[i][f], c2[i][f]) for i in both]); print(f"{f}: kappa={k:.2f} agree={po:.0%} n={n}")
k, po, n = kappa([(c1[i]["seam"] == "X", c2[i]["seam"] == "X") for i in both]); print(f"seam X-vs-not: kappa={k:.2f} agree={po:.0%} n={n}")
dis = []
for i in idx:
    a, b = c1.get(i), c2[i]
    kind = None
    if (a is not None) != bool(b["include"]):
        kind = "incl"
    elif a and (a["clause"] != b["clause"] or a["seam"] != b["seam"] or a["side"] != b["side"]):
        kind = "code"
    if kind:
        dis.append({"idx": i, "kind": kind, "project": rows[i]["project"], "title": rows[i]["title"][:110],
                    "c1": [a["clause"], a["seam"], a["side"]] if a else None,
                    "c2": [b["clause"], b["seam"], b["side"]] if b["include"] else None, "c2_why": b.get("why"), "c2_conf": b.get("confidence")})
with open(os.path.join(D, "disagreements.jsonl"), "w", encoding="utf-8") as f:
    for d in dis:
        f.write(json.dumps(d, ensure_ascii=False) + "\n")
print("disagreements", collections.Counter(d["kind"] for d in dis))
