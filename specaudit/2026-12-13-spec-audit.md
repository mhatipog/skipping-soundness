# Spec audit: does each format write down the skipping contract?

Specs read at pinned commits (`specs/PINS.txt`, copies in `specs/`):
Parquet format `66d99f6` (parquet.thrift, LogicalTypes.md, PageIndex.md, README.md), ORC `b168428` (ORCv1.md),
Iceberg `f875c6d` (format/spec.md), Delta `260694f` (PROTOCOL.md). Line numbers below refer to those copies.

Grades: **E** explicit (a reader and a writer can both check themselves against the text), **A** ambiguous or
underdetermined (text exists but admits two readings, or the spec's own rule fails at an edge), **S** silent.
Hive-style directory layouts have no specification at all.

## Matrix

| Clause | Question | Parquet | ORC | Iceberg | Delta |
|---|---|---|---|---|---|
| C1 float | NaN in min/max | **E since 2026-05-26** (nan_count, IEEE754TotalOrder, compatibility rules; thrift 313-318, 1150-1230) | S (DoubleStatistics has min/max/sum only; 301-311) | E (bounds exclude NaN, nan_value_counts; 1086, 939) | S (minValues "smallest valid value") |
| C1 float | signed zero in bounds, equality and partition values | E since 2026-05-26 (write +0.0 as max, -0.0 as min) | S | A: bound order explicit (-0.0 precedes +0.0, 1086), equality in predicates and identity partition values not stated | S (partition value is "the string representation of the number") |
| C2 grid | bound precision vs column and vs predicate literal | E for bounds (column unit); S for literal translation | A: timestamp stats in milliseconds whatever the column precision, no rounding rule (354-358) | E for bounds; **A for transforms**: the spec's own truncate formula `v - (((v % W) + W) % W)` overflows at INT_MIN (708-722) | S (JSON stats precision for timestamps and decimals unstated) |
| C3 calendar | which calendar dates and timestamps use | S ("days from the Unix epoch", LogicalTypes 276) | S ("days since the UNIX epoch", 343) | S ("calendar date", 289) | S (`{year}-{month}-{day}`) |
| C3 time zone | zone of stats and partition values | E (isAdjustedToUTC) | E after ORC-135, legacy local-time fields remain (354-366) | E (separate tz types) | **A**: partition timestamps may be local time of "the system which wrote to the table" or UTC (partition value serialization) |
| C4 order | sort order per type | E (ColumnOrder per logical type; thrift 1116-1160) | **S** (string min/max order not defined) | A (single-value serialization given, comparison order for strings/binary not stated; 2326) | S |
| C4 truncation | may bounds be truncated, in which direction | E (compact values allowed, is_min/max_value_exact; PARQUET-2352 2023) | S in ORCv1 text | E (bounds only need to enclose values; 941-942, 1080) | A (tight vs wide bounds defined for deletion vectors only) |
| C5 nulls | null counts for a field whose ancestor struct is null | A ("count of null values in the column") | A (hasNull: "any null values", 266-269) | A (null_value_counts: "number of null values in the column", 938) | A (nullCount "number of null values for this column") |
| C5 nulls | NULL partitions under negated predicates | n/a | n/a | A: inclusive projection is stated (1412+), three-valued residual handling is not | S |
| C6 exactness | missing vs zero counts; exact vs bound | E (MUST distinguish absent null_count; absent nan_count means NaNs possible; 288-289, 313-316) | S (hasNull absent in pre-Hive-1.1 files) | E (missing equals null; 1080) | A (numRecords required with deletion vectors; tightBounds; missing nullCount unstated) |
| C7 spelling | partition values and transforms at type extremes | n/a | n/a | E for transforms and serialization, A at extremes (truncate overflow) | A (numeric and decimal spelling unstated) |
| C7 spelling | Hive-style `col=value` directories | no spec | no spec | n/a | n/a |

Of 40 graded cells (excluding n/a and "no spec"; a mixed cell counts as its weaker grade except Parquet C2, graded E
for its bounds): **E 12, A 14, S 14**. Only the time-zone row is explicit in three of four specs; no clause is explicit in all four.
The calendar is silent in all four; nested null counts are ambiguous in all four.

## Wrong results and the questions they raise

| Bug | Question |
|---|---|
| IN (iceberg#19064), ON (ORC-2238) | C5 nested null counts: A in Iceberg and ORC |
| NP (iceberg#19110) | C5 NULL partitions under negated predicates: A in Iceberg |
| G (SPARK-61739) | C3 calendar: S in Parquet |
| S (ORC-2237) | C4 string order: S in ORC |
| DN (delta-rs#5074), DZ (delta-rs#5078) | C1 NaN and signed zero: S in Delta |

These seven of the twelve wrong results link directly to a graded question. The other five arise outside the four texts:
A1 (arrow#55618) in the physical encoding of nested values, X1 (datafusion#27455) and X2 (datafusion#27456) in directory
layouts, Z1 (SPARK-61738) in the translation of a predicate literal, SQ (SPARK-60319) in query planning. The truncate
overflow (iceberg#19023), reported earlier, falls under C2 and C7 at the type's extremes: A in Iceberg.

## What the corpus adds

- **Written late.** Parquet's NaN and signed-zero rules arrived on 2026-05-26 (PARQUET-2249). Files written before that
  date remain in tables.
- **Written but unchecked.** Parquet's sort order per type has been explicit for years, yet order and encoding (C4) is
  the clause with the most cross-project bugs in the corpus: 26 of 34.
- **Not written.** Calendar, nested null counts and Hive-style partition spelling have no explicit text anywhere.

## Suggested spec changes

1. All four: state the calendar (proleptic Gregorian) for dates and timestamps in data, statistics and partition values.
2. All four: define null counts for fields under a null ancestor (count the row as null for every descendant).
3. ORC and Delta: adopt Parquet's NaN and signed-zero rules.
4. ORC: state the string order of min/max (UTF-8 byte order).
5. Iceberg: give a truncate definition that is total over the type range, and state that residual predicates keep
   three-valued semantics when a filter is pushed fully into partition pruning.
6. Delta: fix one spelling for numeric, decimal and timestamp partition values.
