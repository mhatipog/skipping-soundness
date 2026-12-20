"""Corpus step 3: first-pass classification of screened.jsonl (by index) -> corpus.jsonl + tallies.

Coded from title and body. Items not listed were judged out of scope
(planner filter pushdown across joins/projections, remote/JDBC connector pushdown, cost-based-optimizer statistics,
aggregate functions, crashes, features, performance). Clauses C1-C7 as in CODEBOOK.md, plus:
  C8 derived: pruning through a function or cast assumed monotone/injective/order-preserving;
  plumbing: the summary and its meaning are right, but the pruning result is wired wrongly (row selections,
            column remapping, dynamic-filter races, log replay order).
seam: X = cross-project, M = cross-module, L = local.  side: P = producer, C = consumer.
"""
import collections, json, os
D = os.path.dirname(os.path.abspath(__file__))
C = {  # idx: (clause, seam, side)
 0: ("C2", "X", "P"), 1: ("C8", "L", "C"), 2: ("C6", "X", "C"), 3: ("C1", "X", "C"), 4: ("C1", "L", "C"), 5: ("C4", "X", "C"),
 6: ("C5", "M", "C"), 8: ("plumbing", "L", "C"), 9: ("C4", "X", "C"), 10: ("C4", "X", "C"), 11: ("C4", "X", "C"), 12: ("C7", "X", "C"),
 13: ("C3", "X", "C"), 14: ("C5", "X", "C"), 16: ("C6", "M", "P"), 17: ("plumbing", "L", "C"), 18: ("C5", "L", "C"),
 19: ("plumbing", "L", "C"), 20: ("other", "M", "C"), 21: ("C5", "X", "C"), 22: ("C1", "X", "C"), 23: ("C2", "X", "C"),
 24: ("other", "L", "C"), 25: ("C7", "X", "P"), 26: ("C1", "L", "C"), 27: ("C4", "X", "C"), 29: ("C7", "X", "C"), 30: ("C7", "X", "P"),
 31: ("C6", "M", "C"), 33: ("C2", "X", "C"), 34: ("C7", "M", "C"), 35: ("C7", "M", "C"), 37: ("plumbing", "L", "C"),
 39: ("plumbing", "L", "C"), 40: ("C4", "X", "C"), 41: ("plumbing", "L", "C"), 42: ("C8", "L", "C"), 43: ("C7", "X", "P"),
 44: ("C2", "X", "C"), 46: ("C2", "X", "C"), 47: ("C8", "L", "C"), 48: ("C8", "L", "C"), 49: ("C2", "X", "C"), 50: ("C4", "X", "C"),
 51: ("C1", "L", "C"), 52: ("C8", "L", "C"), 53: ("C5", "L", "C"), 54: ("C3", "L", "C"), 55: ("C7", "X", "C"), 56: ("C2", "X", "C"),
 57: ("C8", "L", "C"), 59: ("other", "X", "C"), 60: ("other", "X", "C"), 62: ("plumbing", "M", "C"), 63: ("C6", "X", "C"),
 65: ("C2", "X", "P"), 66: ("C7", "L", "C"), 68: ("C3", "M", "P"), 70: ("plumbing", "L", "C"), 72: ("C3", "X", "C"),
 73: ("C4", "X", "C"), 76: ("C1", "X", "C"), 78: ("C7", "L", "C"), 81: ("plumbing", "L", "C"), 82: ("plumbing", "L", "C"),
 83: ("plumbing", "L", "C"), 84: ("plumbing", "L", "C"), 85: ("C8", "L", "C"), 86: ("C5", "L", "C"), 88: ("plumbing", "L", "C"),
 89: ("C4", "M", "P"), 91: ("C1", "X", "C"), 92: ("other", "X", "C"), 93: ("C8", "L", "C"), 94: ("C1", "X", "C"), 96: ("C5", "X", "C"),
 97: ("C5", "X", "C"), 98: ("C1", "X", "C"), 99: ("C1", "L", "C"), 100: ("other", "L", "C"), 101: ("C1", "L", "C"),
 102: ("other", "L", "P"), 103: ("C8", "L", "C"), 104: ("C8", "L", "C"), 105: ("C8", "L", "C"), 106: ("C8", "L", "C"),
 107: ("C4", "L", "C"), 108: ("C7", "X", "P"), 109: ("C8", "L", "C"), 110: ("other", "L", "C"), 111: ("C2", "L", "C"),
 112: ("C4", "L", "C"), 113: ("other", "L", "C"), 114: ("plumbing", "L", "C"), 115: ("C4", "L", "C"), 116: ("other", "L", "C"),
 117: ("C1", "L", "C"), 119: ("C6", "L", "C"), 120: ("C6", "L", "C"), 121: ("other", "L", "C"), 122: ("other", "L", "C"),
 123: ("C6", "M", "P"), 124: ("C8", "L", "C"), 125: ("C7", "M", "C"), 126: ("C1", "M", "P"), 127: ("C8", "L", "C"),
 128: ("C8", "L", "C"), 129: ("C7", "X", "C"), 131: ("C2", "X", "C"), 132: ("plumbing", "X", "C"), 133: ("C3", "M", "C"),
 134: ("C2", "L", "C"), 135: ("C5", "M", "C"), 136: ("C1", "M", "C"), 138: ("C7", "M", "P"), 139: ("C7", "M", "P"),
 140: ("C4", "X", "C"), 141: ("other", "M", "C"), 142: ("C7", "M", "C"), 143: ("C5", "L", "C"), 144: ("other", "L", "C"),
 146: ("C6", "L", "P"), 148: ("C6", "M", "P"), 150: ("C1", "X", "C"), 151: ("plumbing", "L", "C"), 154: ("C5", "L", "C"),
 155: ("other", "L", "C"), 156: ("plumbing", "L", "C"), 157: ("C5", "L", "C"), 160: ("plumbing", "L", "C"), 161: ("C7", "L", "C"),
 164: ("C6", "X", "C"), 165: ("C6", "L", "C"), 167: ("C6", "L", "C"), 168: ("C6", "L", "C"), 169: ("C4", "X", "C"),
 172: ("plumbing", "M", "C"), 173: ("C4", "X", "C"), 174: ("C2", "L", "C"), 178: ("other", "L", "C"), 183: ("plumbing", "X", "C"),
 191: ("C5", "X", "C"), 192: ("C4", "X", "C"), 194: ("C4", "X", "P"), 209: ("C4", "X", "C"), 212: ("C8", "L", "C"),
 213: ("C2", "X", "C"), 214: ("C8", "L", "C"), 216: ("C8", "L", "C"), 217: ("other", "L", "C"), 218: ("C4", "X", "C"),
 219: ("other", "L", "C"), 222: ("C1", "L", "C"), 224: ("C8", "L", "C"), 225: ("other", "L", "C"), 226: ("other", "L", "C"),
 229: ("C8", "L", "C"), 231: ("C8", "L", "C"), 232: ("C8", "L", "C"), 233: ("C7", "L", "C"), 234: ("C8", "L", "C"),
 235: ("C8", "L", "C"), 237: ("C8", "L", "C"), 238: ("other", "L", "C"), 239: ("C8", "L", "C"), 240: ("other", "L", "C"),
 243: ("C4", "L", "C"), 244: ("other", "L", "C"), 245: ("C2", "L", "C"), 248: ("plumbing", "M", "C"), 250: ("C4", "M", "P"),
 257: ("C6", "L", "P"), 259: ("C7", "L", "C"), 263: ("other", "X", "C"), 264: ("other", "X", "C"), 265: ("C4", "L", "C"),
 266: ("C3", "L", "P"), 267: ("C4", "M", "P"), 269: ("C7", "L", "C"), 273: ("C2", "L", "C"), 274: ("other", "M", "C"),
 277: ("C5", "L", "C"), 278: ("C4", "M", "C"), 280: ("C4", "X", "C"), 284: ("C6", "L", "C"), 294: ("C8", "L", "C"),
 295: ("C1", "X", "C"), 297: ("C4", "X", "C"), 298: ("C4", "X", "C"), 299: ("plumbing", "L", "C"), 301: ("plumbing", "L", "C"),
 303: ("plumbing", "M", "C"), 304: ("C3", "X", "C"), 311: ("C7", "X", "C"), 318: ("C5", "L", "C"), 320: ("C1", "L", "C"),
 322: ("C1", "L", "C"), 323: ("C4", "L", "C"), 324: ("C5", "L", "C"), 326: ("C5", "L", "C"), 328: ("C5", "L", "C"),
 329: ("C1", "L", "C"), 330: ("other", "L", "C"), 331: ("C7", "X", "P"), 332: ("C8", "L", "C"), 333: ("other", "L", "C"),
 334: ("C5", "L", "C"), 337: ("C8", "L", "C"), 338: ("C6", "M", "P"), 351: ("C1", "X", "C"), 352: ("other", "X", "C"),
 353: ("C5", "X", "C"), 354: ("C5", "M", "P"), 370: ("C7", "M", "P"), 372: ("C6", "M", "P"), 394: ("other", "L", "C"),
 399: ("plumbing", "L", "C"), 415: ("C7", "X", "P"), 420: ("C5", "M", "C"), 422: ("other", "X", "C"), 428: ("other", "X", "C"),
 429: ("plumbing", "L", "C"), 430: ("plumbing", "L", "C"), 439: ("C3", "L", "C"), 447: ("other", "L", "C"), 453: ("C6", "X", "C"),
 460: ("C8", "L", "C"), 461: ("other", "L", "C"), 465: ("C8", "L", "C"), 472: ("C4", "L", "C"), 475: ("C2", "L", "C"),
 480: ("C8", "L", "C"), 482: ("C1", "L", "C"), 483: ("C1", "L", "C"), 492: ("C6", "L", "C"), 494: ("C6", "X", "P"),
 502: ("C8", "X", "C"), 503: ("plumbing", "L", "C"), 522: ("plumbing", "X", "C"), 525: ("C4", "L", "C"), 530: ("C7", "L", "C"),
 532: ("C1", "X", "C"), 533: ("C5", "L", "C"), 540: ("C7", "L", "C"), 541: ("C3", "X", "C"), 545: ("plumbing", "L", "C"),
 553: ("C1", "X", "C"), 554: ("C7", "X", "C"), 564: ("C7", "X", "C"), 573: ("C4", "M", "C"), 574: ("C5", "L", "C"),
 613: ("C1", "X", "P"), 619: ("C4", "L", "C"), 623: ("C7", "X", "C"), 637: ("C7", "L", "C"), 650: ("C4", "L", "C"),
 651: ("other", "L", "C"), 654: ("C3", "L", "C"), 665: ("C3", "X", "C"), 689: ("C8", "L", "C"), 690: ("plumbing", "X", "C"),
 705: ("C3", "X", "C"),
}
rows = [json.loads(l) for l in open(os.path.join(D, "screened.jsonl"), encoding="utf-8")]
out = []
for i, (clause, seam, side) in sorted(C.items()):
    r = rows[i]
    out.append({"idx": i, "id": r["id"], "project": r["project"], "created": r["created"], "title": r["title"], "url": r["url"],
                "state": r["state"], "state_reason": r.get("state_reason"), "clause": clause, "seam": seam, "side": side})
with open(os.path.join(D, "corpus.jsonl"), "w", encoding="utf-8") as f:
    for r in out:
        f.write(json.dumps(r, ensure_ascii=False) + "\n")
N = len(out)
ch = lambda r: r["project"] == "ClickHouse/ClickHouse"
print("corpus", N, "of which ClickHouse", sum(map(ch, out)))
for label, sub in (("all", out), ("excluding ClickHouse", [r for r in out if not ch(r)])):
    n = len(sub)
    contract = [r for r in sub if r["clause"] not in ("plumbing", "other")]
    print(f"\n== {label}: n={n}")
    print("clause", collections.Counter(r["clause"] for r in sub).most_common())
    print("seam  ", collections.Counter(r["seam"] for r in sub).most_common())
    xm = sum(r["seam"] in "XM" for r in sub)
    print(f"cross-component (X+M): {xm}/{n} = {xm/n:.0%};  cross-project X: {sum(r['seam']=='X' for r in sub)/n:.0%}")
    cx = sum(r["seam"] in "XM" for r in contract)
    print(f"contract clauses C1-C8: {len(contract)}/{n};  of those cross-component {cx}/{len(contract)} = {cx/len(contract):.0%}")
    c17 = [r for r in sub if r["clause"] in ("C1", "C2", "C3", "C4", "C5", "C6", "C7")]
    print(f"clauses C1-C7 (the 7 skip-model contracts): {len(c17)}/{n} = {len(c17)/n:.0%}")
    print("side  ", collections.Counter(r["side"] for r in sub).most_common())
    print("state ", collections.Counter((r["state"] or "").lower() for r in sub).most_common(6))
    print("years ", sorted(collections.Counter(r["created"][:4] for r in sub).items()))
    print("projects", len(set(r["project"] for r in sub)))
