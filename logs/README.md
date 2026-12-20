# Console output of the experiments

Program output of the completed run of each experiment on a Linux arm64 machine. Dependency-installation output is omitted and
machine paths are shortened. `FINDING` marks a difference, `table same` an agreement, `SUMMARY` the totals.

| Log | Script | Paper |
|---|---|---|
| `br_tm.log` | `probes/br_tm.py` | Table 11, truncate overflow, both writers |
| `br_in.log` | `probes/br_in.py` | Table 11, nested null counts. DuckDB cannot read ORC and is shown as `--` |
| `br_a1.log` | `probes/br_a1.py` | Table 11, struct under struct |
| `br_dn.log` | `probes/br_dn.py` | Table 11, NaN-free bounds. Trino DML on Delta is disabled on a local file system |
| `br_esc_G.log`, `br_esc_S.log` | `probes/br_esc.py` | Section 6, G and S |
| `replay_parquet_1.log` to `_4.log` | `probes/replay_parquet.py` | Table 14, Polars, pyarrow, DuckDB and delta-rs. Parts 2 to 4 repeat cases whose historical environment failed to install or whose file needed another decoder; the last part holding a case is the one reported |
| `replay_iceberg_1.4.3.log`, `replay_iceberg_1.12.0.log` | `probes/replay_iceberg.py` | Table 14, Iceberg |
| `parquet_current_writers.log` | `probes/run_parquet_o9.py` | Section 9, 8,112 checks on current writers, no violation. `bloom_decode error` marks Boolean Bloom filters, a type the checker does not test. The DuckDB V2 file is excluded because pyarrow cannot decode it (duckdb#27454) |

In the replay logs `null_page` marks pages that hold only NaN and that historical Polars releases flag as null pages.
