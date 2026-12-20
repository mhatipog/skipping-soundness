# Unsound by Composition: reproducibility package

Artifacts for the paper *Unsound by Composition: Data Skipping Bugs in the Open Lakehouse* (PVLDB, Experiment,
Analysis & Benchmark). The paper source and PDF are in [`paper/`](paper/).

| Paper element | Artifact |
|---|---|
| Codebook, coding rules | [`corpus/CODEBOOK.md`](corpus/CODEBOOK.md) |
| Corpus collection and screening | `corpus/collect.py`, `collect_spark2.py`, `screen.py`, `screen2.py` |
| Screened items (1,386) | `corpus/screened.jsonl`, `corpus/screened2.jsonl` |
| First-pass and second-pass codes | `corpus/corpus.jsonl`, `corpus2_c1.jsonl`, `coder2_all.jsonl`, `w*_coder2.jsonl`, `rest_*_coder2.jsonl`, `sample2_coder2.jsonl` |
| Historical agreement scripts for the first screen | `corpus/agreement.py` (20% sample), `corpus/agreement_full.py` (full set) |
| Adjudicated corpus (364 reports, 28 projects) | `corpus/final.jsonl`, built by `adjudicate.py`, `adjudicate2.py` |
| Seam, clause and location tables | `corpus/location.py` over `final.jsonl` |
| Closing times | `corpus/closing.json` |
| Screen recall | `corpus/recall.py`, `recall_judge.py`, `known.jsonl` |
| Metadata-soundness coverage and replay | `corpus/o9_coverage.py`, `o9_replay.json`; `probes/replay_parquet.py`, `probes/replay_iceberg.py` |
| Selected reproductions | `probes/repro_*.py` |
| Reach across engines and DML | `probes/br_*.py` (shared code in `br_lib.py`) |
| Console output of all experiments | [`logs/`](logs/README.md) |
| Differential probes | `probes/probe_*.py`, `probes/hunt_*.py` |
| Specification audit | [`specaudit/`](specaudit/) with the spec texts at pinned commits (`specaudit/specs/PINS.txt`) |


## Offline reproduction

From this directory use Python 3.11. The following commands need only the standard library, do not download data, and leave the corpus unchanged.

    python corpus/verify.py
    python corpus/location.py
    python corpus/o9_coverage.py

Compare with [expected numerical output](EXPECTED.txt). Ordering of counter keys is immaterial. The first command recomputes both agreement columns, the known-case diagnostic, year counts, clause totals, sensitivity and time to closure. Use closing.json for closure status, since final.jsonl predates two Hudi closures.

* Tables 1, 2 and 5 describe the test design and codebook. Table 3 uses all candidates for inclusion and the jointly included subset for other decisions. Table 4 uses the two screened files and final corpus. The 18,760 initial search hits are a historical count. Live searches can change.
* Tables 6, 7 and 9 and Figure 1 use the released locations. C1 through C7 give 85/153. C8 is excluded from that calculation. The chart stacks X, M, L and U in that order. Table 8 gives examples by issue ID.
* [Table 10 and per-finding test index](FINDINGS.md). Table 11 uses the paired probes below. Tables 12 and 13 grade the [pinned texts](specaudit/specs/PINS.txt), with the reasons in the [audit notes](specaudit/2026-12-13-spec-audit.md).
* Table 14 uses corpus/o9_replay.json. The coverage script summarizes stored annotations rather than rerunning historical software. Of 50 cases, 16 are conceptual only, 20 implemented but unreplayed, 11 attempted and 3 outside scope. Eight of the eleven reproduced. Table 15 lists input design recommendations.

## Corpus reconstruction and sensitivity checks

Use a working copy. From the package root run python corpus/adjudicate.py and then python corpus/adjudicate2.py. These create screen1_adjudicated.jsonl and reconstructed.jsonl. The second script checks the reconstructed records against the release. The released corpus is never overwritten. The decision files are the inputs.

* [Decision rules](corpus/CODEBOOK.md) describe scope and attribution. [Case evidence](corpus/decisions.tsv) specifies adjudication for contested cases and related mechanisms. Follow the report links in final.jsonl or the screened files for excluded cases. [Locations](corpus/locations.json) freezes the location annotations before final exclusions. Closing data also retain earlier tracker records. Join both by issue ID to the released subset.
* verify.py uses the 227 final open-format reports as the fixed denominator for the voting rules in Table 9. Original pass agreement in Table 3 is calculated before adjudication on the two screened populations. Each vote requires both inclusion and an X assignment. Selection by both passes is a different check using their inclusion intersection and the final seam.
* The targeted evidence sensitivity drops the twelve reports in [summary_cases.json](corpus/summary_cases.json). These came from examining 40 previously included open-format reports per screen, sampled without replacement from 173 and 57 cases. The project analysis ranks projects by open-format report count and excludes the three largest simultaneously as well as each project individually.
* To rebuild the manuscript run pdflatex main.tex, bibtex main and pdflatex main.tex twice from a copy of paper/. Figure 1 uses the clause-by-seam cells printed by verify.py.

## Optional issue reconstruction

Work on a copy. The distributed records omit issue text. With GITHUB_TOKEN supplied through the environment run python corpus/hydrate.py. This modifies the working files and fetches live text that can differ from the original reports. Then python corpus/location.py --reclassify writes a separate reclassified.jsonl file. The collection, screening and original agreement scripts are historical reconstruction tools. Some rewrite files or require a fresh candidates.jsonl and authenticated GitHub CLI. The offline analysis does not need them.

## Paired experiments

Use Linux with network access and a disposable Python 3.11 virtual environment. Set RUNNER_TEMP to a fresh empty directory for each run. Scripts replace their own named scratch directories, install packages and download engine components. Use a separate environment for each dependency combination. Run serially because Trino uses port 18080. Set JAVA_HOME_21_X64 and JAVA_HOME_25_X64 to the local JDK directories on x86-64, or use the corresponding architecture suffix. The paired scripts select JDK 21 for Spark and JDK 25 for Trino 484 (minimum 25.0.1, see https://trino.io/docs/current/installation/deployment.html). Use Java 17 for the older Spark 3.5 replay. Set JAVA_HOME and PATH to the Spark JDK for scripts without automatic selection.

    python -m pip install -r requirements.txt
    export RUNNER_TEMP="$(mktemp -d)"
    python probes/br_tm.py > tm.log
    python probes/br_in.py > nested.log
    python probes/br_a1.py > arrow.log
    QP_PART=S python probes/br_esc.py > strings.log

In a separate environment install requirements.txt, then switch PySpark for Delta 4.4.1.

    python -m pip install pyspark==4.2.1
    export RUNNER_TEMP="$(mktemp -d)"
    python probes/br_dn.py > delta.log
    QP_PART=G python probes/br_esc.py > calendar.log

For each writer and engine, count successful paired predicate comparisons (table same and FINDING lines with both sets of rows). Count unequal results as the numerator. Separate mutations and full scans. Exclude errors and setup failures, and report them separately. Check the version and SUMMARY lines. Expected highlights are five readers with differences for the Spark-written truncate fixture and one for Delta NaN. A failed setup is not agreement. Run python -m pip freeze after each run to retain the resolved environment.

## Historical experiments

For the seven non-Iceberg cases run python probes/replay_parquet.py in the base environment. It creates historical environments from PyPI. For Iceberg use the following in the base environment, then in a separate environment with PySpark 3.5 and Java 17 respectively. Leave JAVA_HOME_21_* unset on the older run.

    QP_ICEBERG=1.12.0 QP_SPARK_RT=4.0_2.13 python probes/replay_iceberg.py
    QP_ICEBERG=1.4.3 QP_SPARK_RT=3.5_2.12 python probes/replay_iceberg.py

PySpark is selected by the installed Python package. QP_SPARK_RT selects the matching JVM artifact. Retain the output from each run and compare the individual cases against corpus/o9_replay.json. Historical package availability and environment setup can affect the outcome. The original console output of every experiment is in [logs](logs/README.md).

## Licence

Code and data in this repository: MIT (see `LICENSE`). The specification copies in `specaudit/specs/` are from the
Apache Parquet, Apache ORC, Apache Iceberg and Delta Lake projects under the Apache License 2.0 and keep that licence.
The PVLDB template files in `paper/` (`acmart.cls`, `pvldb.sty`, `ACM-Reference-Format.bst`) keep their own licences.
