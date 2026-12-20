"""Blast-radius kit (paper, 2026-12-01).

One rule for every probe: same engine, same rows, same query; only the metadata differs.
A "bug" table is written by the component that breaks a skipping contract; a "control" table holds the
same rows written so that the contract cannot matter (no partition transform, no stats, or a writer known
to be correct). FINDING = the engine answers differently on the two tables, which attributes the
difference to the broken metadata, not to the engine's own semantics (NaN order, NULL handling, ...).
DML is checked the same way: run the same statement on copies of both tables, then compare a full scan
without a WHERE clause (no pruning involved) of the results.
Only lines starting with table|FINDING|SUMMARY|SETUP_FAIL|done|spark|jvm reach the job log.
"""
import collections, os, sys

_n = collections.Counter()
_reach = collections.defaultdict(set)   # bug -> engines whose answers changed
_tried = collections.defaultdict(set)   # bug -> engines that answered on both tables
_dml = collections.defaultdict(set)     # bug -> "engine:statement" that left a different table


def quiet_stderr():
    """JVM stderr garbles stdout lines in job logs."""
    n = os.open(os.devnull, os.O_WRONLY)
    os.dup2(n, 2)
    sys.stderr = sys.stdout


def short(e):
    s = str(e).strip().splitlines()
    cause = [l for l in s if l.strip().startswith("Caused by")]
    head = s[0] if s else repr(e)
    if head.startswith("An error occurred while calling") and len(s) > 1:
        head = s[1]
    return (head[:220] + (" | " + cause[-1].strip()[:160] if cause else "")).replace("\n", " ")


def attempt(f):
    try:
        return f()
    except Exception as e:  # noqa: BLE001
        return e


def norm(x):
    if isinstance(x, Exception):
        return x
    return sorted(tuple(r) if isinstance(r, (list, tuple)) else r for r in x)


def cmp(bug, engine, op, got_bug, got_ctl, dml=False):
    """got_* are row lists or Exceptions."""
    a, b = norm(got_bug), norm(got_ctl)
    _n["checks"] += 1
    if isinstance(a, Exception) or isinstance(b, Exception):
        if isinstance(a, Exception) and isinstance(b, Exception):
            _n["both_err"] += 1
            print("table both-error", bug, engine, "|", op, "|", short(a), flush=True)
            return
        _n["one_err"] += 1
        _reach[bug].add(engine + "(error)")
        print("FINDING", bug, engine, "|", op, "| error on", "bug" if isinstance(a, Exception) else "control", "table:",
              short(a if isinstance(a, Exception) else b), "| other:", (b if isinstance(a, Exception) else a)[:12], flush=True)
        return
    _tried[bug].add(engine)
    if a != b:
        _n["diff"] += 1
        _reach[bug].add(engine)
        if dml:
            _dml[bug].add(f"{engine}:{op.split()[0]}")
        print("FINDING", bug, engine, "|", op, "| bug-table", a[:16], "| control", b[:16], flush=True)
    else:
        print("table same", bug, engine, "|", op, "|", a[:8], flush=True)


def info(*a):
    print("table", *a, flush=True)


def summary():
    print("SUMMARY checks", _n["checks"], "diff", _n["diff"], "one_err", _n["one_err"], "both_err", _n["both_err"], flush=True)
    for bug in sorted(set(_tried) | set(_reach)):
        print("SUMMARY blast", bug, "engines_answering", sorted(_tried[bug]), "engines_wrong", sorted(_reach[bug]),
              "dml_wrong", sorted(_dml[bug]), flush=True)
    print("done", flush=True)


def use_java(v):
    for k, val in os.environ.items():
        if k.startswith(f"JAVA_HOME_{v}_"):
            os.environ["JAVA_HOME"] = val
            os.environ["PATH"] = os.path.join(val, "bin") + os.pathsep + os.environ["PATH"]
            return val
    return None


def pip(*pkgs):
    import subprocess
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", *pkgs], check=False)
