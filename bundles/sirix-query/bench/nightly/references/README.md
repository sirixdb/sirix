# Reference answers of the nightly query legs

Every query leg of the nightly set compares each query's answer with the file here, through the kit's
own differential, and records a query whose answer differs as rejected
([CONV-305 Query legs](../../../../../spec/CONV-conventions.md#conv-305--nightly-benchmark-set-and-the-document-read-benchmark)).
The answers come from DuckDB, an engine independent of SirixDB, over the same data SirixDB loads.

| Directory | Leg | Data | Computed with | Compared by |
|---|---|---|---|---|
| `jsonbench-1m/` | `JsonBench.query`, Q1-Q5 | the cleaned 1M-event Bluesky corpus `bluesky-1m-clean.ndjson` (`download-data.sh 1m`, `clean-corpus.py`), SHA-256 `7beb29f6c036fe784754ff34d68d1f216c6cc89de12155da06f725bdf5c8536e`, pinned in `nightly_queries.py` | DuckDB 1.5.2, [`jsonbench-1m.sql`](jsonbench-1m.sql) | [`jsonbench/compare-results.py`](../../jsonbench/compare-results.py), which reads them as it reads ClickHouse's TSV answers |
| `clickbench-synthetic-1m/` | `ClickBench.query`, Q0, Q2, Q4, Q7, Q12, Q15, Q20, Q23, Q29, Q36 | 1,000,000 synthetic `hits` rows of seed 42: `ClickBenchGenerateMain hits.json 1000000 42` writes the rows the loader's `generate:1000000:42` loads | DuckDB 1.5.2, `clickbench/duckdb_reference.py --source hits.json --format json --only 0,2,4,7,12,15,20,23,29,36` | [`clickbench/compare-results.py`](../../clickbench/compare-results.py) |

To recompute them (for instance after a query of the set changes):

```bash
W=/var/tmp/refs; mkdir -p $W
bundles/sirix-query/bench/jsonbench/download-data.sh 1m $W
bundles/sirix-query/bench/jsonbench/clean-corpus.py $W 1m         # sha256sum must print the value above
(cd bundles/sirix-query/bench/nightly/references && ln -sf $W/bluesky-1m-clean.ndjson . \
  && duckdb < jsonbench-1m.sql && rm bluesky-1m-clean.ndjson)
java -cp <the :sirix-benchmarks JMH jar> io.sirix.query.bench.clickbench.ClickBenchGenerateMain $W/hits.json 1000000 42
bundles/sirix-query/bench/clickbench/duckdb_reference.py --source $W/hits.json --format json \
  --out $W/cb --tries 1 --only 0,2,4,7,12,15,20,23,29,36
cp $W/cb/.clickbench-result-format $W/cb/q{00,02,04,07,12,15,20,23,29,36}.jsonl \
  bundles/sirix-query/bench/nightly/references/clickbench-synthetic-1m/
```

When they were committed (2026-12-09), SirixDB's answers equalled every one of them, the JSONBench Q5
spans equalled the ClickHouse values `JsonBenchQueries` records (813007, 811404 and the fourth, 811016),
and no LIMIT query had a tie at its boundary: the tenth and eleventh rows of ClickBench Q12, Q15, Q23 and
Q36 and the third and fourth of JSONBench Q4 and Q5 differ in their ordering key, so a correct engine
cannot return a different row set. A query added to the set needs the same check.
