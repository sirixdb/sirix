# HOT leaf read and allocation gate

Use the same paired raw and default-writer fixtures for
`HOTLeafCodecBenchmark` and `HOTLeafCodecAllocationBenchmark`. Each arm owns
the same key/value results and uses the same reader and configuration.
The raw control is constructed without candidate-only production helpers,
so it can run against the baseline with the same benchmark classes. The
candidate frame is emitted by the current kind-12 writer.

Build `:sirix-benchmarks:jmhJar` separately against each arm's production classes, using the
same benchmark sources. Run `encoding=RAW` only against the pre-u16 baseline and
`encoding=ENCODED` only against the candidate, for ZERO and REPEATED slot contents.
RAW constructs the retired i32 directory as a benchmark control; the candidate's
1.0 reader deliberately rejects it. Do not run both encodings against one build.
Run `HOTLeafCodecBenchmark` with `keyBytes=1,8,9`
to cover the contiguous projection word layout (any width from 1 to 8 is accepted, e.g.
`-p keyBytes=1,4,8`; FMT-217 keeps every one of them in mode zero), plus a
nine-byte cohort with an eight-byte shared page prefix and one-byte suffixes.
Run `HOTLeafCodecAllocationBenchmark` with `keyBytes=1,9`: retain the original mode-zero
cohort and add the same nine-byte key shape. Both benchmarks check the candidate's envelope
during setup; all default-writer cohorts use mode zero with the u16 directory and no mode
byte (FMT-217). The RAW controls retain the same logical keys and values.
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

## Single-byte lookup fast-path gate

`hot-leaf-fastpath-gate.sh` was designed to guard `HOTLeafBody.findValueRef`'s single-byte fast path,
which only latency can observe: with it disabled, every result, error and probe count is unchanged.
Its current fixtures do not reach that path (see below). The script
builds the working tree (candidate) and the committed `HEAD` (reference), runs
`HOTLeafCodecBenchmark.uncachedImageLookup` (keyBytes=9, ZERO and REPEATED) in five
alternating fork pairs with the fork settings above, and exits 1 when the candidate's paired mean is
more than **10 %** slower than the reference for either content. It measures wall-clock time, so it
never runs in CI or in a test suite (CONV-301); run it only on a quiet machine with nothing else
running. Before timing, the script invokes the candidate benchmark's `--verify-packed`
entry point: all keys of both content fixtures must select matching values.

Since FMT-217's 1.0 writer emits every leaf in mode zero, the `ENCODED` fixtures are mode-zero
leaves with the u16 directory, and this gate no longer reaches the packed single-byte path. Point
it at a fixture written under a packing writer policy before relying on it again.

Margin derivation (written before first use). A timed counterfactual on 2026-11-21 (five alternating
pairs, these settings, every pair admitted by the foreign-load protocol) compared the code with the
fast path disabled against the code with it:

| content | per-pair slowdown without the fast path | mean | 95 % interval |
| --- | --- | ---: | --- |
| ZERO | +30.9, +22.8, +27.5, +22.0, +17.5 % | +24.0 % | [+20.3, +28.1] % |
| REPEATED | +22.5, +24.2, +25.4, +24.7, +22.7 % | +23.9 % | [+22.9, +24.9] % |

The per-pair spread is at most 0.042 in log ratio (ZERO), so a five-pair mean has a standard error of
about 0.019. A 10 % margin (0.095 in log ratio) is about five standard errors above zero, so two
builds of the same code essentially never fail it, and about six standard errors below the smallest
mean effect (+23.9 %, 0.214), so a build without the fast path essentially always fails it.

The table above records the earlier one-byte-key cohort. FMT-217 now writes those keys in
mode zero, so that record does not establish detection for the packed nine-byte cohort.
Keep the **10 %** margin; re-take the counterfactual record on `keyBytes=9` in a granted timing
slot before relying on this gate as current packed-fast-path evidence. No replacement timing
record has been taken as part of this fixture correction.
