# Corpus codebook: data-skipping soundness bugs

## Inclusion
A report is in the corpus when all three hold:
1. **Wrong answer, wrong table state or false summary**: missing, extra or changed rows, wrong aggregate, or a DML statement that
   leaves the table different from its semantics. Directly demonstrated incorrect stored bounds, counts or mapped statistics qualify even when the report stops before a query. A hypothetical consequence without evidence of a faulty summary or result does not qualify. Crashes, slow plans and feature requests are out.
2. **Skipping is the cause**: the wrong answer comes from a summary used to avoid reading data (file, row group,
   stripe, page or partition statistics; partition values and transforms; pushed-down predicates and literals;
   bloom filters; runtime/dynamic filters; aggregate answers taken from metadata), not from the scan itself.
3. **Credible**: fixed, labelled or confirmed by a maintainer, or carrying a reproduction a maintainer did not dispute.

Window: created 2018-01-01 to 2026-09-30 (before this study's own reports).

## Fields
- `clause`: which contract clause the bug breaks.
  - `C1 float`: NaN or signed zero in bounds or comparisons.
  - `C2 grid`: a literal or bound moved to a coarser grid (timestamp precision, decimal scale, truncation, rounding, casts).
  - `C3 calendar`: calendar or time-zone conversion of literals or bounds (Julian/Gregorian, session zone, INT96).
  - `C4 order`: the order used for bounds differs from the order used for the predicate (string/binary encoding,
    signed vs unsigned, collation, truncated bounds).
  - `C5 null`: null counts, nested nulls, NULL partitions, three-valued logic lost in a pushed predicate.
  - `C6 empty`: empty units, missing statistics read as exact, row counts or aggregates answered from metadata.
  - `C7 spelling`: partition value encoding in paths or metadata, transforms, partition evolution.
  - `other`: schema evolution, type widening, bloom hashing, anything else (named in `note`).
- `seam`: where the contract broke.
  - `cross-project`: the summary's producer and consumer are different projects (writer library vs engine, table
    format library vs engine, file written by X read by Y).
  - `cross-module`: producer and consumer in one project but different modules (metrics writer vs scan planner,
    pushdown translator vs file reader).
  - `local`: one module computes and uses the summary itself and is wrong on its own terms.
- `side`: `producer` (the summary is wrong for the data) or `consumer` (the summary is right, its use is wrong) or `both`.
- `status`: `fixed`, `confirmed` (labelled or acknowledged), `open`, `wontfix`.
- `latency_days`: from the first affected release (when stated) or from creation to fix, when known.
- `note`: one line.

## Rules added after the 20% agreement sample
- Extra clause `C8 derived`: pruning through a function or cast assumed monotone, injective or order-preserving.
- Extra clause `plumbing`: the summary and its meaning are right, but the pruning result is wired wrongly
  (row-selection drift, wrong column remapping, dynamic/runtime filter races, log replay order, stale caches of pruning state).
- Out of scope: optimizer moving filters across joins/projections/limits; pushdown to remote databases through
  JDBC-style connectors; cost-based-optimizer statistics or selectivity; aggregate-function bugs; crashes or errors
  without a wrong answer; pruning that is merely lost (slower, still correct); performance; features; design discussions.
- Seam `M` only when producer and consumer are separately shipped components with a documented interface inside one
  repository (a file-reader library vs the engine planner, a metrics writer vs the scan planner). A function's
  monotonicity or range claim consumed by the same engine's index analysis is `L`.
- A GitHub mirror of a JIRA issue (or the reverse) is kept once; code the mirror as include=false with why "duplicate".
- Seam `X` (adjudication rule): the defect is a disagreement between the producing and the consuming project about what
  the summary means (NaN semantics, missing vs exact counts, encodings, file type vs table type, transform results). A
  consumer bug that does not depend on the summary's meaning (overflowing arithmetic, NOT logic, its own conversion) is
  `L` even when the file came from another project.
- `loc` (where the summary lives): `open` (open file/table format or layout, metastore partitions), `runtime`
  (computed during the query: dynamic/join/runtime filters, DPP), `native` (engine-owned storage). See location.py.
- Producer-side seam rule (widening round): a writer bug is `X` when the writer applies a different reading of the
  summary's definition than the spec and other readers (sort order and signedness, null-count meaning for nested
  fields, NaN, time zone or unit); it is `L` when it is a computational slip (double counting, first chunk only, arithmetic).


## Applying the rules

Use the evidenced mechanism. A reader's local conversion or filter translation is L even when the input is external. A disagreement over a documented external representation (epoch, signedness, null sentinel or a permitted omission) qualifies as X. A calculation that wraps during a transform is L. A project version change or two code paths alone do not establish M. Use U for unresolved attribution when a skipping failure is supported but the evidence cannot identify the seam. U stays in the overall denominator and is excluded from X. The original coding passes retain their original labels.

When a nonmonotone conversion invalidates reasoning about the endpoints, assign C8. Use C2 for loss of precision or range in a translated literal, C4 for incompatible physical encodings, C5 for inherited nulls, C6 for absent or inexact summaries, and C7 for partition spelling or transform values. A misaligned selection bitmap or column mapping is plumbing. Use other when a faulty predicate rewrite does not involve one of the specified mechanisms. A malformed scan with a correct metadata answer, premature LIMIT, and refresh failures alone are outside scope.

In decisions.tsv the first character is the seam, the last is the side, and the intervening string is the clause. DROP excludes a report. A blank support cell means the report or its discussion supplies the evidence. The two sides P and C are mutually exclusive in the released data. When a format explicitly permits lossy storage, the consumer is responsible for widening an interval before relying on it. Snapshot state and time to closure use closing.json rather than the earlier collection-time state in final.jsonl.
