# HOT leaf read and allocation gate

Use the same benchmark sources for both arms of `HOTLeafCodecBenchmark`,
`HOTLeafPostingBenchmark` and `HOTLeafCodecAllocationBenchmark`. Each arm holds the same keys and
values and uses its own build's writer and reader: a 1.0 engine reads one leaf form, so no build can
run both arms.

Build `:sirix-benchmarks:jmhJar` separately against each arm's production classes. Run
`encoding=RAW` only against main, whose leaves are slots behind a u16 directory, and
`encoding=ENCODED` only against the candidate, whose leaves are the sections of
[FMT-233](../../../spec/FMT-disk-format.md#fmt-233--hot-leaf-sections). Every fixture checks its
envelope during setup, so a build with the wrong label stops before it measures.
Run `HOTLeafCodecBenchmark` with `keyBytes=1,8,9` (any width from 1 to 9 is accepted): one and
eight bytes are projection keys of at most one word, nine bytes have an eight-byte shared page
prefix and one-byte suffixes. Run `HOTLeafPostingBenchmark` for the value index: its keys, its
ordinals per posting and the lookup, read and scan of postings.
Run `HOTLeafCodecAllocationBenchmark` with `keyBytes=1,9`.
Check GC-profiler JSON with `python3 bundles/sirix-benchmarks/scripts/check-hot-leaf-allocation.py
baseline.json encoded.json`. Each fixture is identified by benchmark, content and `keyBytes`;
RAW and ENCODED must contain exactly matching fixture sets without duplicates.
Full materialization and uncached selection each require ZERO and REPEATED results for
both `keyBytes=1` and `keyBytes=9`. Output labels include the key width so an allocation
regression identifies its cohort. Missing or mismatched widths must fail the check.
For the protocol's single-shot (`ss`) allocation runs, JMH reports allocation per
batch. The checker must divide every fork sample by the positive integer
`measurementBatchSize` before comparing bytes per logical operation; the two
arms may use different batch sizes. Ordinary unbatched records retain their
reported units. The one-byte profiler-noise allowance applies per logical
operation, including when batches contain 100,000 operations.
Measure cold full and compact lookup,
uncached selection, warm cached leaf key and value lookup, warm projection-image lookup, and
allocation with JMH's GC profiler. Include an eight-byte key on the cache
routing path, in addition to variable-key cases. No fork with foreign
benchmark or busy JVM work enters the scored population.

The broader paired native gate compares warm lookups, fresh processes
with a resident OS cache and age-controlled device-cold reads against
the recorded main baseline. The scored latency and allocation verdicts follow
[CONV-302](../../../spec/CONV-conventions.md#conv-302--timed-acceptance-verdict), with run and
condition records under
[CONV-303](../../../spec/CONV-conventions.md#conv-303--results-ledger-and-conditions-record).
Run allocation profiling in separate forks using that protocol's JVM and batch settings;
do not score time from profiler forks.
After reads pass, compare the same datasets' total allocated and per-kind
logical bytes. Record the raw measurements, the image heads, and the
compiled shape for key comparison, leaf value lookup and posting ordinal reads.
