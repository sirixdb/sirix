# Cursor move gate

`cursor-move-gate.sh` compares the moves of a node cursor between a reference commit and this
checkout. It serves [JAPI-121](../../../spec/JAPI-java-api.md#japi-121--a-cursor-holds-the-page-of-its-record);
results are in [CURSOR_PAGE_LOOKUP.md](../../../docs/CURSOR_PAGE_LOOKUP.md).

Both arms run the same workload, `CursorMoveBenchmark`, which uses the public API only. The stage
`build` lays it over the reference commit.

The operations are the moves (`moveTo`, first child, both siblings, parent, a key without a node) and
reads of a record. `LIFECYCLE` in `TRANSACTIONS` stands for two more, which `counts` and `allocation`
run in a process of their own: opening a cursor, one move and closing it (`open`), and a commit of 64
changed texts (`commit`). `time` runs these two with `TRANSACTIONS=READ`, its default.

Each arm creates its own store first, outside callgrind.

| Stage | Answers | Needs |
| --- | --- | --- |
| `build` | | git, Gradle |
| `counts` | instructions and simulated cache misses per operation, compiled code | valgrind |
| `allocation` | bytes per operation as the code is written: no second compiler, exact counter | |
| `time` | alternating pairs of fresh JMH processes | a quiet machine |
| `judge` | the verdict of [CONV-302](../../../spec/CONV-conventions.md#conv-302--timed-acceptance-verdict) over these pairs | ten pairs or more |

```bash
export JAVA_HOME=/path/to/jdk-25
kit=bundles/sirix-benchmarks/scripts/cursor-move-gate.sh
$kit build /tmp/moves
$kit counts /tmp/moves
$kit allocation /tmp/moves
$kit time /tmp/moves          # quiet machine only
$kit judge /tmp/moves
```

A tiny run that shows that every stage works, not a measurement:

```bash
export RECORDS=1000 FORMATS=JSON VERSIONINGS=FULL TRANSACTIONS=READ PAIRS=2 WARMUP=5 BATCHES=2 \
  OPERATIONS='move|text' JMH_FLAGS='-wi 1 -w 100ms -i 1 -r 100ms'
$kit all /tmp/moves-tiny
TRANSACTIONS=LIFECYCLE WARMUP=20 $kit counts /tmp/moves-tiny
```

Opening a cursor needs these 20 rounds. After five it is not compiled to the end in either arm, and the
arm that calls a method less often per opening gets its fast version later, so a count that starts
there marks the wrong one. To see what the first openings cost, count from the start: `WARMUP=0`.

The full matrix of `counts` takes hours; with `WARMUP=20 BATCHES=10 RECORDS=4000` a process takes
about 90 seconds.

## Reading the output

- `counts` adds up all threads but those of the JIT compilers, which work at their own pace and would
  make a commit differ by a tenth. It subtracts a loop that does nothing, the same figure from both
  arms, and marks a row `MORE`, and exits 1, when the candidate executes over 1 % more instructions. A
  row that is above by less is marked `above`: it has a cause as well, and navigation must not get
  slower. Two runs of one jar differ because the JVM's other threads are counted as well and the
  compiler does not always inline the same; repeat a marked shape before believing it. The caches are
  simulated ones, and no time follows from them.
  A garbage collection inside a count would add tens of instructions per operation to one arm by
  chance, so the heap is cleared before each count, the young generation is large, and a count that a
  collection ran into is refused.
  The report also compares the size of both stores after the last commit: a larger one is marked, since
  no stored byte may be added.
- `allocation` marks any growth. The counter is exact, so there is no tolerance.
- `time` follows the [benchmark protocol](../../../docs/DEVELOPMENT.md#the-benchmark-protocol): it
  stops by the protocol's rule unless `PAIRS` fixes the number. With `SIRIX_BENCH_LEDGER` the run also
  goes to the results ledger, and only then are its numbers protocol results. Below ten pairs `judge`
  prints differences without a verdict.
