# Report and test index

Status snapshot for Table 10 on 20 December 2026. A merged change need not be in a released binary. The project is identified by the report link. Open means a proposed fix existed at the snapshot. An independent reproduction counts as confirmed.

| ID | Tracker | Evidence | Test source |
|---|---|---|---|
| IN | [19064](https://github.com/apache/iceberg/issues/19064) | [Open #19065](https://github.com/apache/iceberg/pull/19065) | br_in |
| ON | [ORC-2238](https://issues.apache.org/jira/browse/ORC-2238) | [Open #2742](https://github.com/apache/orc/pull/2742) | br_in |
| A1 | [55618](https://github.com/apache/arrow/issues/55618) | Reported | br_a1 |
| NP | [19110](https://github.com/apache/iceberg/issues/19110) | [Open #19111](https://github.com/apache/iceberg/pull/19111) | repro_ice_null_partition |
| G | [SPARK-61739](https://issues.apache.org/jira/browse/SPARK-61739) | [Open #60523](https://github.com/apache/spark/pull/60523) | br_esc |
| Z1 | [SPARK-61738](https://issues.apache.org/jira/browse/SPARK-61738) | [Open #60522](https://github.com/apache/spark/pull/60522) | PR |
| S | [ORC-2237](https://issues.apache.org/jira/browse/ORC-2237) | [Open #2746](https://github.com/apache/orc/pull/2746) | br_esc |
| DN | [5074](https://github.com/delta-io/delta-rs/issues/5074) | [Merged #5220](https://github.com/delta-io/delta-rs/pull/5220) | br_dn |
| DZ | [5078](https://github.com/delta-io/delta-rs/issues/5078) | [Independent reproduction](https://github.com/delta-io/delta-rs/issues/5078#issuecomment-7077335444) | Report |
| X1 | [27455](https://github.com/apache/datafusion/issues/27455) | [Open #27539](https://github.com/apache/datafusion/pull/27539) | probe_hive_spelling_types |
| X2 | [27456](https://github.com/apache/datafusion/issues/27456) | [Open #27561](https://github.com/apache/datafusion/pull/27561) | Report |
| SQ | [SPARK-60319](https://issues.apache.org/jira/browse/SPARK-60319) | [Open #59445](https://github.com/apache/spark/pull/59445) | PR |
| TD | [32153](https://github.com/trinodb/trino/issues/32153) | [Merged #32160](https://github.com/trinodb/trino/pull/32160) | Report |
| C2 | [32155](https://github.com/trinodb/trino/issues/32155) | [Merged #32188](https://github.com/trinodb/trino/pull/32188) | Report |
| W1 | [12265](https://github.com/apache/arrow-rs/issues/12265) | [Merged #12266](https://github.com/apache/arrow-rs/pull/12266) | Report |
| N1 | [SPARK-61740](https://issues.apache.org/jira/browse/SPARK-61740) | [Open #60524](https://github.com/apache/spark/pull/60524) | PR |
| N2 | [SPARK-61741](https://issues.apache.org/jira/browse/SPARK-61741) | [Open #60525](https://github.com/apache/spark/pull/60525) | PR |

For a script name, run `python probes/NAME.py` in the matching environment described in the README. For G and S set QP_PART to the report ID. Scripts test the relevant mechanism and may include other inputs. For Report or PR use the upstream reproduction or regression test in the linked discussion or changed files. These links require network access.

The [truncate propagation case](https://github.com/apache/iceberg/issues/19023) is outside the 17. See the [earlier report](https://github.com/apache/iceberg/issues/9767) and run `python probes/br_tm.py`. For NP the new finding concerns SELECT. [The earlier DELETE report](https://github.com/apache/iceberg/issues/18605) provides context.
