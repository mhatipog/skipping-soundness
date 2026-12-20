"""Offline numerical checks. Never modifies the corpus."""
from pathlib import Path
from collections import Counter
import json, statistics, datetime
D = Path(__file__).resolve().parent

def rows(pattern):
    return [json.loads(line) for path in sorted(D.glob(pattern))
            for line in path.read_text(encoding="utf-8").splitlines()]

def kappa(pairs):
    n = len(pairs)
    a, b = map(Counter, zip(*pairs))
    pe = sum(a[x]*b[x] for x in a)/n**2
    agree = sum(x == y for x,y in pairs)
    return f"{(agree/n-pe)/(1-pe):.2f} ({agree}/{n} agree)"

def check():
    data = rows("final.jsonl")
    assert len(data) == len({r["id"] for r in data}) == 364
    print("Locations", Counter(r["loc"] for r in data))
    print("2026", sum(r["created"].startswith("2026") for r in data))
    # Frozen in-window subset of the IN list in recall_judge.py
    known_ids = set(['gh:apache/arrow#51626', 'gh:apache/datafusion#15812', 'gh:apache/datafusion#18083', 'gh:apache/datafusion#25226', 'gh:apache/iceberg#18111', 'gh:apache/iceberg#9130', 'gh:duckdb/duckdb#25521', 'gh:duckdb/duckdb-delta#343', 'gh:trinodb/trino#30544', 'jira:SPARK-59607'])
    assert len(known_ids)==10
    print("Known in-window cases, initial and additional screens",*[len(known_ids & {r["id"] for r in rows(p)}) for p in ("screened.jsonl","screened2.jsonl")])
    first, second = {}, {}
    for screen, left, right in [("screened.jsonl","corpus.jsonl",["sample2_coder2.jsonl","rest_*_coder2.jsonl"]),
                                ("screened2.jsonl","corpus2_c1.jsonl",["w*_coder2.jsonl"])]:
        a = {x["idx"]:x for x in rows(left)}
        raw = [x for pat in right for x in rows(pat)]
        b = {x["idx"]:x for x in raw if x["include"]}
        ids = {x.get("idx",i) for i,x in enumerate(rows(screen))}
        assert ids == {x["idx"] for x in raw} and len(raw)==len(ids) and a.keys()<=ids
        print(screen, "inclusion",kappa([(i in a,i in b) for i in ids]))
        for field in ("clause","cross-project","seam","side"):
            def value(r):
                return r["seam"]=="X" if field=="cross-project" else r[field]
            print(field,kappa([(value(a[i]),value(b[i])) for i in a.keys() & b.keys()]))
        first.update(a)
        second.update(b)
    op = [r for r in data if r["loc"]=="open"]
    def cross(sub):
        return sum(r["seam"]=="X" for r in sub)
    def report(key,sub):
        print(key, cross(sub), "/", len(sub),f"{cross(sub)/len(sub):.1%}")
    report("open",op)
    core = [r for r in op if r["clause"] in {f"C{i}" for i in range(1,8)}]

    assert (len(op),cross(op),len(core),cross(core))==(227,95,153,85)
    report("C1-C7",core)
    largest=[p for p,n in Counter(r["project"] for r in op).most_common(3)]
    report("combined omission "+str(largest),[r for r in op if r["project"] not in largest])
    print("open-format projects with X",len({r["project"] for r in op if r["seam"]=="X"}))
    print("X or M",sum(r["seam"] in ("X","M") for r in op))
    print("Counting all unresolved as X",sum(r["seam"] in ("X","U") for r in op),"/",len(op))
    report("Included in both passes",[r for r in op if r["idx"] in first and r["idx"] in second])
    for label,votes in [("First",first),("Second",second)]:
        print(label,"pass X votes",sum(votes.get(r["idx"],{}).get("seam")=="X" for r in op),"/",len(op))
    print("projects",len({r["project"] for r in data}),Counter(r["project"] for r in op).most_common(4))
    print("Seams",Counter(r["seam"] for r in op))
    print("AI labels",sum(any(t.lower().startswith("ai_") for t in r["labels"]) for r in data))
    meta=set(json.loads((D/"summary_cases.json").read_text()))
    assert len(meta)==12 and meta<={r["id"] for r in op}
    report("Excluding flagged metadata cases",[r for r in op if r["id"] not in meta])
    report("Resolved only",[r for r in op if r["seam"]!="U"])
    report("Without any AI tags",[r for r in op if not any(t.lower().startswith("ai_") for t in r["labels"])])
    report("Before 2024",[r for r in op if r["created"]<"2024"])
    report("Since 2024",[r for r in op if r["created"]>="2024"])
    report("Before 2026",[r for r in op if r["created"]<"2026"])
    report("Reader",[r for r in op if r["side"]=="C"])
    for name in sorted({r["clause"] for r in data}):
        print(name,Counter(r["seam"] for r in op if r["clause"]==name),
              "native",sum(r["clause"]==name and r["loc"]=="native" for r in data))
    for year in range(2018,2027):
        report(year,[r for r in op if r["created"].startswith(str(year))])
    for label,sub in [("first", [r for r in op if r["idx"]<1000]),("widened",[r for r in op if r["idx"]>=1000]),("writer",[r for r in op if r["side"]=="P"])]:
        report(label,sub)
    counts=Counter(sum(c.get(r["idx"],{}).get("seam")=="X" for c in (first,second)) for r in op)
    print("Cross-project votes on final open set",counts)
    print("Both X",counts[2],"either X",counts[2]+counts[1])
    rates=[]
    for project in sorted({r["project"] for r in op}):
        sub=[r for r in op if r["project"]!=project]
        rates.append((cross(sub)/len(sub),project,cross(sub),len(sub)))
    print("Omit one project",min(rates),max(rates))
    closing=json.loads((D/"closing.json").read_text())
    def days(r):
        start,end,_=closing[r["id"]]
        date=datetime.date.fromisoformat
        return (date(end)-date(start)).days
    for label,sub in [("all",op),("X",[r for r in op if r["seam"]=="X"]),("others",[r for r in op if r["seam"]!="X"])]:
        closed=[r for r in sub if closing[r["id"]][1]]
        print(label,"open",len(sub)-len(closed),"closed",len(closed),"median days",statistics.median(map(days,closed)),Counter(closing[r["id"]][2] for r in closed))
        recent=[r for r in sub if r["created"][:4]=="2026"]
        print("2026 still open",sum(not closing[r["id"]][1] for r in recent),"/",len(recent))
    fixed=[r for r in op if closing[r["id"]][2] in ("Fixed","completed")]
    print("Completed or fixed",len(fixed),"median days",statistics.median(map(days,fixed)))

if __name__=="__main__":
    check()
