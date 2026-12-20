"""Adjudication of the first and second coding pass -> screen1_adjudicated.jsonl before final evidence rules.

Seam rule applied in adjudication (added to CODEBOOK.md): X when the defect is a disagreement about what a summary
means between the project that produced it and the project that used it (NaN semantics, missing vs exact counts,
encodings, schema/type of the file vs the table, transform results). A consumer bug that does not depend on the
summary's meaning (overflowing arithmetic, NOT logic, its own type conversion) is L even when the file came from
another project.
"""
import collections, json, os, re
D = os.path.dirname(os.path.abspath(__file__))
rows = [json.loads(l) for l in open(os.path.join(D, "screened.jsonl"), encoding="utf-8")]
c1 = {json.loads(l)["idx"]: json.loads(l) for l in open(os.path.join(D, "corpus.jsonl"), encoding="utf-8")}
c2 = {json.loads(l)["idx"]: json.loads(l) for l in open(os.path.join(D, "coder2_all.jsonl"), encoding="utf-8")}

# Inclusion disagreements: final decision. A tuple = include with this (clause, seam, side); None = exclude.
INCL = {
 15: None, 28: None, 34: ("C7", "M", "C"), 38: None, 40: None, 44: None, 48: None, 53: None,
 58: ("plumbing", "L", "C"), 61: None, 62: None, 65: None, 72: None, 78: None, 79: ("plumbing", "L", "C"), 102: None,
 146: None, 147: ("C5", "L", "C"), 154: None, 156: None, 177: None, 180: None, 204: ("plumbing", "L", "C"),
 221: ("plumbing", "L", "C"), 222: None, 228: ("C5", "L", "C"), 236: ("C2", "L", "C"), 242: ("plumbing", "L", "C"),
 246: ("plumbing", "L", "C"), 247: ("plumbing", "M", "C"), 248: None, 250: None, 257: None, 258: None,
 271: ("plumbing", "M", "C"), 288: ("other", "L", "P"), 290: ("plumbing", "L", "C"), 291: ("plumbing", "L", "C"),
 292: ("plumbing", "L", "C"), 296: ("C6", "L", "P"), 304: None, 305: ("plumbing", "L", "C"), 331: None,
 343: ("plumbing", "L", "C"), 352: None, 364: ("plumbing", "L", "C"), 368: ("C7", "X", "C"), 391: ("C8", "L", "C"),
 394: None, 404: None, 410: ("C5", "L", "P"), 412: ("C4", "L", "P"), 414: ("plumbing", "X", "C"), 425: ("C2", "X", "C"),
 434: ("C2", "M", "C"), 443: ("C4", "L", "C"), 444: None, 457: ("C2", "L", "C"), 463: ("other", "L", "C"),
 466: ("other", "L", "C"), 467: ("other", "L", "C"), 468: ("plumbing", "L", "C"), 469: ("plumbing", "L", "C"),
 473: ("C7", "L", "P"), 474: None, 476: ("C8", "L", "C"), 479: ("C7", "L", "P"), 485: None, 486: ("C2", "L", "C"),
 494: None, 497: None, 501: ("C6", "M", "C"), 505: ("plumbing", "L", "C"), 507: ("C6", "L", "P"), 515: ("C8", "L", "C"),
 521: ("plumbing", "M", "C"), 526: ("plumbing", "M", "C"), 535: ("other", "M", "C"), 557: None, 570: ("C2", "M", "C"),
 581: ("C7", "X", "C"), 586: None, 597: ("plumbing", "L", "C"), 630: ("C4", "X", "C"), 645: ("C5", "L", "C"),
 647: ("C6", "X", "C"), 653: ("C8", "L", "C"), 655: ("C8", "L", "C"), 657: ("other", "L", "C"), 662: ("plumbing", "L", "C"),
 663: ("other", "L", "C"), 664: ("C2", "L", "C"), 671: None, 686: ("plumbing", "L", "C"), 691: ("C7", "L", "C"),
 694: ("C6", "X", "C"), 695: ("other", "X", "C"), 697: ("plumbing", "L", "C"), 701: ("C5", "X", "C"), 702: ("other", "X", "P"),
}
# Coding disagreements on items both included: overrides of the first pass (unlisted fields keep the first pass).
CODE = {
 2: ("C1", "X", "C"), 6: ("C5", "L", "C"), 16: ("C6", "X", "P"), 21: ("C6", "X", "C"), 31: ("C6", "L", "C"),
 55: ("C7", "M", "C"), 56: ("C2", "L", "C"), 63: ("C6", "X", "P"), 76: ("C1", "X", "P"), 81: ("C5", "L", "C"),
 94: ("C1", "L", "P"), 97: ("C5", "L", "C"), 114: ("C6", "L", "C"), 119: ("C5", "L", "C"), 123: ("C6", "X", "P"),
 125: ("C7", "L", "C"), 135: ("C5", "L", "C"), 141: ("C4", "L", "P"), 142: ("other", "L", "C"), 143: ("other", "L", "C"),
 148: ("C6", "X", "P"), 150: ("C1", "L", "C"), 165: ("C6", "X", "C"), 172: ("plumbing", "X", "C"), 209: ("C4", "L", "C"),
 264: ("other", "L", "C"), 273: ("C2", "X", "C"), 303: ("plumbing", "X", "C"), 351: ("C1", "L", "P"), 370: ("C7", "L", "C"),
 372: ("C6", "X", "P"), 420: ("C5", "X", "C"), 422: ("plumbing", "M", "C"), 428: ("plumbing", "M", "C"), 532: ("C1", "M", "P"),
}
final = []
for i in range(len(rows)):
    a, b = c1.get(i), c2[i]
    if i in INCL:
        code = INCL[i]
        if code is None:
            continue
    elif a is None and not b["include"]:
        continue
    elif a is not None and b["include"]:
        code = CODE.get(i, (a["clause"], a["seam"], a["side"]))
    else:
        raise SystemExit(f"unadjudicated inclusion disagreement {i}")
    r = rows[i]
    final.append({"idx": i, "id": r["id"], "project": r["project"], "created": r["created"], "title": r.get("title",""), "url": r["url"],
                  "labels": r["labels"], "state": r["state"], "clause": code[0], "seam": code[1], "side": code[2]})
with open(os.path.join(D, "screen1_adjudicated.jsonl"), "w", encoding="utf-8") as f:
    for r in final:
        r.pop("title",None)
        print(json.dumps(r,ensure_ascii=False),file=f)
print("First screen before final evidence rules",len(final))
