"""Agreement between the coding passes on the 20% blind sample (seed 20261201): Cohen's kappa for inclusion, and for clause,
seam (raw and collapsed to cross-component vs local) and side on items both passes included. Lists disagreements."""
import collections, json, os
D = os.path.dirname(os.path.abspath(__file__))
c1 = {json.loads(l)["idx"]: json.loads(l) for l in open(os.path.join(D, "corpus.jsonl"), encoding="utf-8")}
c2 = {json.loads(l)["idx"]: json.loads(l) for l in open(os.path.join(D, "sample2_coder2.jsonl"), encoding="utf-8")}
sample = [json.loads(l) for l in open(os.path.join(D, "sample2_blind.jsonl"), encoding="utf-8")]
idx = [s["idx"] for s in sample]
assert set(idx) == set(c2), "second-pass file does not cover the sample"


def kappa(pairs):
    n = len(pairs)
    if not n:
        return float("nan"), 0, 0
    po = sum(a == b for a, b in pairs) / n
    ca, cb = collections.Counter(a for a, _ in pairs), collections.Counter(b for _, b in pairs)
    pe = sum(ca[k] * cb[k] for k in set(ca) | set(cb)) / n / n
    return ((po - pe) / (1 - pe) if pe < 1 else 1.0), po, n


inc = [(i in c1, bool(c2[i]["include"])) for i in idx]
k, po, n = kappa(inc)
print(f"inclusion: kappa={k:.2f} agreement={po:.0%} n={n}; first in={sum(a for a, _ in inc)} second in={sum(b for _, b in inc)}")
both = [i for i in idx if i in c1 and c2[i]["include"]]
for f in ("clause", "seam", "side"):
    k, po, n = kappa([(c1[i][f], c2[i][f]) for i in both])
    print(f"{f}: kappa={k:.2f} agreement={po:.0%} n={n}")
k, po, n = kappa([(c1[i]["seam"] in "XM", (c2[i]["seam"] or "L") in "XM") for i in both])
print(f"seam cross-component vs local: kappa={k:.2f} agreement={po:.0%} n={n}")
x2 = [i for i in idx if c2[i]["include"]]
print("second-pass cross-component share on its included items:", f"{sum((c2[i]['seam'] or 'L') in 'XM' for i in x2)}/{len(x2)}")
title = {s["idx"]: s["title"][:80] for s in sample}
print("\nDISAGREEMENTS")
for i in idx:
    a, b = c1.get(i), c2[i]
    if (a is not None) != bool(b["include"]):
        print(f"[incl] {i} c1={'in ' + a['clause'] + '/' + a['seam'] if a else 'out'} c2={'in ' + str(b['clause']) + '/' + str(b['seam']) if b['include'] else 'out'} ({b['why']}) | {title[i]}")
    elif a and (a["clause"] != b["clause"] or a["seam"] != b["seam"]):
        print(f"[code] {i} c1={a['clause']}/{a['seam']}/{a['side']} c2={b['clause']}/{b['seam']}/{b['side']} ({b['why']}) | {title[i]}")
