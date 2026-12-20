"""First pass on the widened screen (screened2.jsonl, idx >= 1000), by title, with the body where the title does not settle the code.
Same codebook incl. the seam-X rule; mirrors of a JIRA on GitHub kept once (1338 -> 1642, 1346 -> 1646, 1349 dup of 1341)."""
import json, os
D = os.path.dirname(os.path.abspath(__file__))
C = {
 1015: ("C6", "L", "C"), 1018: ("C2", "L", "C"), 1022: ("plumbing", "L", "C"), 1023: ("plumbing", "L", "C"), 1026: ("C8", "L", "C"),
 1027: ("C8", "L", "C"), 1029: ("C8", "L", "C"), 1031: ("C8", "L", "C"), 1032: ("C7", "L", "C"), 1036: ("C2", "X", "C"),
 1053: ("plumbing", "L", "C"), 1069: ("C8", "L", "C"), 1071: ("other", "X", "P"), 1076: ("C4", "X", "P"), 1077: ("C7", "L", "C"),
 1114: ("C5", "X", "P"), 1119: ("C4", "X", "P"), 1122: ("C4", "X", "P"), 1125: ("C4", "X", "P"), 1128: ("C5", "X", "P"),
 1130: ("C5", "X", "P"), 1133: ("C5", "X", "P"), 1137: ("C4", "X", "P"), 1140: ("C4", "X", "P"), 1150: ("C4", "X", "C"),
 1151: ("C4", "X", "C"), 1152: ("other", "X", "C"), 1154: ("C5", "X", "C"), 1165: ("C7", "L", "C"), 1200: ("C6", "L", "C"),
 1202: ("C6", "X", "C"), 1216: ("C4", "X", "C"), 1243: ("C6", "L", "C"), 1246: ("C3", "X", "C"), 1265: ("C7", "L", "C"),
 1268: ("plumbing", "M", "C"), 1283: ("C6", "X", "C"), 1294: ("C7", "M", "P"), 1311: ("C1", "M", "C"), 1337: ("C2", "X", "C"),
 1341: ("C4", "L", "C"), 1350: ("C6", "X", "C"), 1352: ("plumbing", "L", "C"), 1373: ("C2", "X", "P"), 1377: ("other", "X", "P"),
 1393: ("C1", "X", "P"), 1427: ("plumbing", "L", "C"), 1436: ("C6", "X", "C"), 1465: ("C4", "X", "P"), 1494: ("other", "X", "C"),
 1513: ("plumbing", "L", "C"), 1548: ("C4", "X", "P"), 1553: ("C5", "X", "P"), 1561: ("C4", "X", "P"), 1562: ("C4", "X", "C"),
 1588: ("other", "X", "P"), 1636: ("C1", "M", "P"), 1637: ("C3", "X", "P"), 1638: ("other", "M", "C"), 1639: ("C2", "M", "P"),
 1640: ("C2", "M", "P"), 1642: ("C6", "M", "C"), 1646: ("C5", "L", "C"), 1654: ("C3", "X", "C"), 1662: ("other", "M", "P"),
 1664: ("C5", "X", "C"), 1677: ("other", "M", "C"),
}
rows = {json.loads(l)["idx"]: json.loads(l) for l in open(os.path.join(D, "screened2.jsonl"), encoding="utf-8")}
with open(os.path.join(D, "corpus2_c1.jsonl"), "w", encoding="utf-8") as f:
    for i, (cl, se, si) in sorted(C.items()):
        r = rows[i]
        f.write(json.dumps({"idx": i, "id": r["id"], "project": r["project"], "created": r["created"], "title": r["title"],
                            "url": r["url"], "state": r["state"], "clause": cl, "seam": se, "side": si}, ensure_ascii=False) + "\n")
print("first pass included", len(C), "of", len(rows))
