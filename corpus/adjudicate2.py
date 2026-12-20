"""Adjudication for the widened screen (idx >= 1000) and verification against final.jsonl.
Producer-side rule used here (added to CODEBOOK.md): a writer bug is X when the writer applies a different reading
of the summary's definition than the spec and other readers (sort order and signedness, null-count meaning for
nested fields, NaN, time zone or unit); it is L when it is a computational slip (double counting, first chunk only,
an arithmetic error)."""
import glob, json, os
D = os.path.dirname(os.path.abspath(__file__))
rows = {json.loads(l)["idx"]: json.loads(l) for l in open(os.path.join(D, "screened2.jsonl"), encoding="utf-8")}
c1 = {json.loads(l)["idx"]: json.loads(l) for l in open(os.path.join(D, "corpus2_c1.jsonl"), encoding="utf-8")}
c2 = {}
for f in sorted(glob.glob(os.path.join(D, "w*_coder2.jsonl"))):
    for l in open(f, encoding="utf-8"):
        r = json.loads(l); c2[r["idx"]] = r
INCL = {1006: ("C7", "X", "P"), 1026: None, 1027: None, 1032: None, 1053: None, 1062: ("C7", "L", "C"), 1096: ("C1", "L", "C"),
        1132: ("plumbing", "L", "C"), 1133: None, 1137: None, 1151: None, 1152: None, 1157: ("plumbing", "L", "C"),
        1165: ("C7", "L", "C"), 1168: ("plumbing", "L", "C"), 1219: None, 1255: None, 1268: None, 1293: None,
        1302: ("other", "L", "P"), 1325: ("C6", "L", "C"), 1338: None, 1341: None, 1346: None, 1371: ("other", "L", "C"),
        1393: None, 1432: ("C7", "L", "C"), 1553: None, 1562: None, 1603: ("plumbing", "L", "C"), 1636: None, 1641: None, 1662: None}
CODE = {1015: ("C5", "L", "C"), 1022: ("C1", "L", "C"), 1023: ("C6", "L", "C"), 1031: ("C3", "L", "C"), 1036: ("C2", "L", "C"),
        1071: ("other", "L", "P"), 1077: ("other", "L", "C"), 1128: ("C5", "L", "P"), 1130: ("C5", "L", "P"), 1154: ("plumbing", "L", "C"),
        1200: ("C6", "X", "C"), 1246: ("C3", "L", "C"), 1265: ("plumbing", "L", "C"), 1337: ("C2", "L", "C"), 1373: ("other", "L", "P"),
        1377: ("C2", "X", "C"), 1436: ("C4", "X", "C"), 1494: ("plumbing", "L", "C"), 1637: ("C3", "M", "P"), 1638: ("C4", "M", "C"),
        1639: ("other", "M", "P"), 1677: ("plumbing", "L", "C")}
new = []
for i in sorted(rows):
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
        raise SystemExit(f"unadjudicated {i}")
    r = rows[i]
    new.append({"idx": i, "id": r["id"], "project": r["project"], "created": r["created"], "title": r.get("title",""), "url": r["url"],
                "labels": r["labels"], "state": r["state"], "clause": code[0], "seam": code[1], "side": code[2]})
import csv
from pathlib import Path
root = Path(D)
first = [json.loads(line) for line in (root/"screen1_adjudicated.jsonl").read_text(encoding="utf-8").splitlines()]
loc = json.loads((root/"locations.json").read_text(encoding="utf-8"))
with (root/"decisions.tsv").open(encoding="utf-8-sig") as file:
    rules = {r["id"]:r["decision"] for r in csv.DictReader(file,delimiter="\t")}
assert {r["id"] for r in first+new} == set(loc)
assert rules.keys() <= loc.keys()
with (root/"reconstructed.jsonl").open("w",encoding="utf-8") as file:
    for r in first+new:
        r.pop("title",None)
        key = r["id"]
        rule = rules.get(key)
        if rule == "DROP":
            continue
        if rule:
            r.update(seam=rule[0],clause=rule[1:-1],side=rule[-1])
        r["loc"]=loc[key]
        print(json.dumps(r,ensure_ascii=False),file=file)
def load_records(name):
    return [json.loads(line) for line in (root/name).read_text(encoding="utf-8").splitlines()]
assert load_records("reconstructed.jsonl")==load_records("final.jsonl")
print("Reconstruction matches released corpus")
