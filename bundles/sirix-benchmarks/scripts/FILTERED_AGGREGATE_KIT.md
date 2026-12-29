# Filtered aggregates, one commit against another

`filtered-aggregate-kit.sh` compares two commits on whole queries that filter and aggregate one number
field without a projection index
([QRY-903 to QRY-907](../../../spec/QRY-query-execution.md#qry-903--both-routes-give-the-same-answer)).
It also runs the two neighbours that must not get slower: the unfiltered sum and the filtered count.

```bash
kit=bundles/sirix-benchmarks/scripts/filtered-aggregate-kit.sh
$kit build /tmp/fa          # one jar for each arm, each from a clone at its commit
$kit count /tmp/fa          # bytes and storage reads per query; no timing, any machine
export SIRIX_BENCH_LEDGER="${XDG_STATE_HOME:-$HOME/.local/state}/sirix-bench/ledger.jsonl"
export SIRIX_BENCH_TIER=gate
$kit time /tmp/fa           # quiet machine only
$kit judge /tmp/fa          # exit 1 on a regression
```

Every stage can be started alone; it needs the files of the stages before it. The variables are listed
at the head of the script. Both arms run the same source file,
[`FilteredNumberAggregateBenchmark`](../src/jmh/java/io/sirix/benchmark/FilteredNumberAggregateBenchmark.java),
which is copied into each tree before it is built, because an older commit lacks it.

## What is measured

| Parameter | Values |
|---|---|
| `query` | `sum0`, `sum1`, `sum50`, `sum100`: the filter selects that share of the values, in per cent. `min50`, `count50`: half of them. `sumAll`: no filter |
| `values` | `small`: ten bits a value, packed. `wide`: 62 bits, stored as verbatim longs |
| `state` | `warm`: a new executor, over what the previous run of the same query left cached. `cold`: the page caches are empty; the operating system still has the file |
| `records` | three members a record, about 256 records a page |

In the state `warm` the record route finds its record pages in the shared cache, while the column route
reads its columns from storage again, because an executor keeps them for itself. A server's compile
chain reuses its executor; `warm` is therefore the column route's unfavourable case.

The filter of `sum0` lies between the smallest and the largest value, so a page's bounds cannot answer
it. Before anything is measured each query's answer is compared with a plain loop over the values.

`count` prints, for every query, the bytes that all threads allocate and the read calls and bytes of
the process, each as the median of nine runs after a warm-up, with one worker. Each query has a process
of its own, because what the compiler saw of another query decides which objects it removes from this
one. These are the bytes left after its escape analysis. `-Xbatch` keeps them repeatable: compiled in the
background, the same commit gave 204 KB in one process and 211 KB in the next. They are not the allocation legs
of [CONV-302](../../../spec/CONV-conventions.md#conv-302--timed-acceptance-verdict); the absolute
budgets are the tests `FilteredNumberAggregateAllocationBudgetTest` and
`NumberRegionFilteredAggregateAllocationTest`.

`time` runs one fresh process for each arm and pair and changes their order from pair to pair. With a
ledger and the tier `gate` it stops by the rule of CONV-302. A full pair takes about ten minutes.

## Trying the kit

```bash
export RECORDS=2000 PAIRS=1 COUNT_RECORDS=100 COUNT_QUERIES="sum50 count50" COUNT_FLAGS="-Dcount.warmup=5 -Dcount.repeats=3"
export JMH_ARGS="-p values=small -p query=sum50 -wi 1 -w 50ms -i 1 -r 50ms"
$kit count /tmp/fa && $kit time /tmp/fa
```

Such a run shows that the stages work. Its times mean nothing.
