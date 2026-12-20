"""Coverage of the metadata-soundness check (O9) on the 50 producer-side bugs of the open-format corpus.

Properties O9 checks, each a statement about a summary and the data it summarizes:
  P1 bounds enclose the values (in the declared order; NaN never a bound)
  P2 counts are exact (null, NaN, value, record counts; nested leaves count a null ancestor as null)
  P3 partition values equal the specified transform of every row in the file
  P4 membership filters have no false negatives (Bloom)
  P5 aggregated summaries enclose the summaries they aggregate (manifest-list partition summaries, metadata tables,
     writer-returned file statistics)
  P6 exactness and tightness flags are true only when the bound is attained
Status per bug: replay-detected / replay-not-reproduced (from replay_parquet.py, replay_iceberg.py),
implemented (the property is implemented for this format in our checkers), in-principle (property applies, checker
not built for this format), not-covered (the defect is not about a value summary).
"""
import collections, json, os
D = os.path.dirname(os.path.abspath(__file__))
PROP = {0: "P1", 16: None, 25: "P5", 30: "P5", 43: "P5", 63: "P2", 68: "P1", 76: "P1", 89: "P5", 94: "P1", 108: "P3", 123: "P2",
        126: "P1", 138: "P3", 139: "P3", 141: "P5", 148: "P6", 194: "P1", 266: "P1", 267: "P4", 288: "P1", 338: "P5", 351: "P1",
        354: "P2", 372: "P6", 412: "P1", 415: "P3", 532: "P1", 613: "P3", 702: None, 1006: "P3", 1071: "P1", 1076: "P1",
        1114: "P2", 1119: "P1", 1122: "P1", 1125: "P1", 1128: "P2", 1130: "P2", 1140: "P1", 1294: "P3", 1302: None, 1373: "P1",
        1465: "P1", 1548: "P1", 1561: "P1", 1588: "P1", 1637: "P1", 1639: "P1", 1640: "P1"}
WHY_NOT = {16: "reader-library API reports a missing count as 0; the file is correct",
           702: "wrong column-chunk file_offset: layout metadata, not a value summary",
           1302: "delete files dropped by sequence-number bookkeeping, not a value summary"}
# replay outcomes (generic edge data / bug-report data), filled from the replay logs
REPLAY = {}
# formats/properties our checkers implement: Parquet footer+page index+bloom (flat), Iceberg metrics incl. nested
# leaves, Iceberg partition transforms, Delta add.stats, writer-returned stats (DuckDB RETURN_STATS)
IMPLEMENTED = {0, 63, 68, 76, 89, 94, 108, 194, 351, 354, 412, 415, 532, 613, 1006, 1071, 1076, 1119, 1122, 1125, 1128, 1130, 1140,
               138, 139, 1294, 1373, 1465, 1548, 1561, 1588}


def main():
    fin = {json.loads(l)["idx"]: json.loads(l) for l in open(os.path.join(D, "final.jsonl"), encoding="utf-8")}
    prod = [r for r in fin.values() if r["loc"] == "open" and r["side"] == "P"]
    assert {r["idx"] for r in prod} == set(PROP), sorted({r["idx"] for r in prod} ^ set(PROP))
    REPLAY.update(json.load(open(os.path.join(D, "o9_replay.json"))) if os.path.exists(os.path.join(D, "o9_replay.json")) else {})
    rows, tally = [], collections.Counter()
    for r in sorted(prod, key=lambda r: r["idx"]):
        i = r["idx"]
        rep = REPLAY.get(str(i))
        if PROP[i] is None:
            st = "not-covered"
        elif rep:
            st = rep
        elif i in IMPLEMENTED:
            st = "implemented"
        else:
            st = "in-principle"
        tally[st] += 1
        rows.append((i, r["id"], PROP[i] or "-", st, WHY_NOT.get(i, "")))
    for x in rows:
        print(*x, sep=" | ")
    n = len(prod)
    cov = n - tally["not-covered"]
    print(f"\nproducer-side open-format bugs: {n}; a property of the check applies to {cov} ({cov/n:.0%})")
    print("status:", dict(tally))
    print("by property:", dict(collections.Counter(PROP[r['idx']] or '-' for r in prod)))


if __name__ == "__main__":
    main()
