# TXN-908 write-path gate

The timed comparison the descendant-count implementation must pass before it merges
([TXN-908](../../../../spec/TXN-transactions-durability.md#txn-908--write-path-timed-acceptance)),
judged under [CONV-302](../../../../spec/CONV-conventions.md#conv-302--timed-acceptance-verdict) and
recorded under CONV-303. Written from the specification before the implementation exists; nothing here
has been run against it yet.

**Planned / pending baseline arm (TXN-908 benchmark 2, ROLLING, JSON and XML):** on current
main, imports of 1,500,000 items exhaust the fixed 256 MiB `FrameSlotAllocator` during post-import
hash reconstruction (exit 1, no measurement). JSON also fails with record-page and fragment caches
reduced to 8 MiB and 4 MiB. This is tracked as a
[separate baseline bug](../../../../docs/postmortems/2026-11-txn908-baseline-memory.md).
The later 2 GiB smoke runs completed, but are not a CONV-302/303 timed comparison and do not close
this acceptance gap. The gate remains a runnable definition; no timed run is recorded. Keep the
eight-epoch, 1,500,000-item workload and every required case and verdict when the comparison runs.

| File | What it is |
|---|---|
| [`DescendantCountWriteBenchmark`](../../../sirix-benchmarks/src/jmh/java/io/sirix/benchmark/DescendantCountWriteBenchmark.java) | The JMH benchmarks: single-insert commits, bulk import, scalar and 1,000-record subtree deletes, for JSON and XML |
| `txn908_gate.py` | The gate's plan, written before the run: arms, cases, required verdicts, allocation legs; and the acceptance of a judged run |
| `test_txn908_gate.py` | Its tests; they time nothing (`python3 -B -m unittest discover -p 'test_*.py'` in this directory) |

## What is compared

* **baseline**: the product built from the `main` commit the implementation branches from, resources on
  its defaults (`hashKind` NONE, no counts stored or maintained).
* **candidate**: the implementation, resources on its defaults (`descendantCounts` true, `hashKind` NONE).

Both arms run the same benchmarks with the same parameters, so the gate pairs them series by series.
`model` is `JSON` or `XML`; `variant` is `default`, `countsOff` (the candidate with
`descendantCounts(false)`; the baseline runs its defaults) or, for the bulk import only, `rolling`
(`hashKind` ROLLING on both arms). Every fork names its arm with `-Dsirix.bench.txn908.arm=baseline` or
`=candidate`; a candidate build without `ResourceConfiguration.Builder.descendantCounts(boolean)`, or a
baseline build that already has it, fails at setup.

| Case | Required verdict |
|---|---|
| every benchmark, JSON and XML, `default` and `countsOff` | `unchanged` or `improvement` |
| `bulkImport`, JSON and XML, `rolling` | `improvement`: the candidate no longer reads imported pages back |
| every case | CONV-302's allocation check passes |

A `regression` refuses the change. An `unstable` case is not acceptance: open the benchmark issue under
CONV-302 and answer it by a new run. If benchmark 1 or 3 cannot pass, TXN-902's per-operation design is
reconsidered with the captain (option Q1 B). No bound is widened.

The bulk import's corpus fills at least eight storage-epoch bounds: setup fixes the bound at 512
record pages through `NodeStorageEngineWriter.setStorageEpochLogEntryCountForTesting` on both arms
and imports 1,500,000 items of three record slots each. The fork separately fixes
`-Dsirix.allocator.maxSize=2G` so the baseline's post-import hash repair can finish without exhausting
the allocator. This extra memory does not change the epoch bound. Setup refuses a configured
`sirix.asyncFlush.maxLogEntries` floor that makes the corpus smaller than eight bounds.

## Running it

`python3 txn908_gate.py plan` prints the plan and the exact JMH command lines per arm. A driver builds
one JMH jar per arm (`./gradlew :sirix-benchmarks:jmhJar` on each commit) and records through the run
directory of [`../common/bench_ledger.py`](../common/README.md#judging-a-change):

```bash
L="python3 bundles/sirix-query/bench/common/bench_ledger.py"
G="python3 bundles/sirix-query/bench/descendant-counts/txn908_gate.py"
INCLUDE='.*\.DescendantCountWriteBenchmark\..*'
mkdir -p "$RUN"                     # OLD: the main commit the implementation branches from; NEW: the implementation
JUDGED=$($G plan | python3 -c 'import json,sys; print(" ".join("--benchmark " + b for b in json.load(sys.stdin)["judged_benchmarks"]))')
$L begin --out "$RUN" --tier gate --kit jmh $JUDGED \
   --arm "baseline,commit=$OLD,binary=jvm,java=$JAVA" --arm "candidate,commit=$NEW,binary=jvm,java=$JAVA"
for PAIR in $(seq 1 20); do         # alternate fresh processes, baseline first
  java -jar baseline.jar  "$INCLUDE" -f 1 -rf json -rff "$PAIR-baseline.json"  -jvmArgsAppend -Dsirix.bench.txn908.arm=baseline
  java -jar candidate.jar "$INCLUDE" -f 1 -rf json -rff "$PAIR-candidate.json" -jvmArgsAppend -Dsirix.bench.txn908.arm=candidate
  $L import-jmh --run "$RUN" --json "$PAIR-baseline.json"  --arm baseline  --pair "$PAIR" --position 1 --process "$PAIR"
  $L import-jmh --run "$RUN" --json "$PAIR-candidate.json" --arm candidate --pair "$PAIR" --position 2 --process "$PAIR"
  [ "$($L stop --run "$RUN" | tail -1)" = stop ] && break
done
# Allocation legs: the four commands per arm under "commands.<arm>.allocation" of `$G plan`, then
#   $L import-jmh --run "$RUN" --json alloc-<benchmark>-<arm>.json --arm <arm> --process <n> --allocation-leg
$L judge --run "$RUN"               # CONV-302 verdicts, appended to the ledger
$G accept --run "$RUN"              # TXN-908: 0 accepted, 1 refused, 3 unstable (rerun), 2 invalid input
```

A pair rejected for outside load is recorded with `--rejected "<reason>"` on both imports and replaced
by a new pair number, as the shared README describes. Record the run's conditions under CONV-303 before
the first timed process; `begin` refuses a machine that has no conditions entry.

The allocation legs run in a collector that never collects (`-XX:+UseEpsilonGC`), so their heap must
hold every operation of the leg. The plan's heaps (8 GiB for the commit and delete legs, 48 GiB for the
two-iteration import leg) are first estimates; confirm on the measuring machine before the run and use
the same value on both arms. Changing them is not a change of any judged bound.

Allocation legs use `io.sirix.benchmark.OperationAllocationProfiler`, which samples the JVM's total
thread allocation immediately before and after the import/insert/delete and its commit. Resource
creation and deletion-fixture insertion stay outside those samples. It exports the ledger's
`gc.alloc.rate.norm` byte metric and requires one thread, single-shot mode and batch size one.
The ordinary GC profiler's iteration-wide allocation includes invocation fixtures and cannot serve
as the operation allocation figure for this gate.
