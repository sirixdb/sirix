# Bug: incomplete draining of allocation measurement paths

- Initial observation: no code or test repair had been retained. Observed on the submitted
  `77b3df33647404733bbcd4765f384663a322e2ac`, Linux x86-64, Oracle GraalVM 25.0.3.
- Contract: CONV-306. Zero remains the bound in every measured window; genuinely allocating paths
  must be reported rather than admitted by a tolerance or a selected measurement.
- Symptom: with `CompileThresholdScaling=0.05`, the complete drained fork failed
  `HOTLeafLookupAllocationTest.cachedLookupsAllocateNothing`, discriminative bits 17:
  its 18-entry fixture measured 896 bytes in N window 4. The isolated lookup class instead failed
  its first, 32-entry fixture with 232 bytes in N window 0. Both Gradle commands exited 1.
- Root-cause evidence: an isolated diagnostic run reproduced the 232-byte failure with allocation
  stacks inside `Workload.run`. These were eight Vector API fallback objects: one 24-byte lambda,
  four 16-byte objects (two vectors, a comparison lambda and a mask), and three 48-byte backing
  arrays (232 bytes total). The paths include
  `ByteVector.broadcast`, `ByteVector.fromArray`, and `ByteVector.compare`, called by
  `HOTLeafPage.simdEqualitySearchBytes`. This allocation is not the loader's string-resolution
  mechanism alone; the allocating vector fallback actually executes inside the measured lookup.
- A separate full-fork recording, with a tentative control warm-up, recorded ten strings and ten
  backing arrays totaling 896 bytes under `sun.management.ThreadImpl.getThreadAllocatedBytes`.
  In that recording the event fell in an unmeasured read of a bounded HOT commit test, and the
  recording run passed. The compilation log placed the counter wrappers' first top-tier
  compilations at about 267 reads. This is diagnostic evidence of another late compilation
  mechanism, not a passing verification of the submitted implementation.
- Why simpler checks missed it: the default forks passed, and isolating the lookup class changes
  compilation profiles and the cumulative counter-read count. A successful isolated run does not
  establish that the complete drained fork satisfies its contract.
- Regression: the existing lookup allocation test, run both alone and in the drained fork using
  the effective JVM override below. Its zero assertions already reject the observed behavior.
- Earlier repair attempts: two zero-only warm-up calls moved the focused failure into the
  single-object control (248 bytes). Warming the allocating variant made the isolated lookup pass
  but left the complete fork's 896-byte failure. Warming the enabled-status query also left that
  failure. Excluding `sun.management.ThreadImpl` from compilation exposed a different 496-byte
  lookup failure. None was a verified repair, so all tentative implementation, specification and
  regression-test changes were reverted. No assertions, allowances or comparison budgets changed.
- Follow-up reproduction on `db8c304f9`: the five default tasks again passed (92 passed, three
  planned skips). The complete low-threshold fork again failed the 18-entry lookup with 896 bytes
  in N window 4 (exit 1). Excluding both `sun.management.ThreadImpl` and
  `com.sun.management.internal.HotSpotThreadImpl` from compilation exposed 232- and 496-byte
  lookup failures (exit 1). Combining those exclusions with unmeasured warm-up of both control
  modes still failed the 9-entry lookup with 496 bytes (exit 1). This combined approach is therefore
  also not a repair; its code, specification changes and JVM overrides were removed.
- Lesson: verify the entire affected allocation fork after attributing its allocations, including
  the measurement API and the control path; see [Lessons](../LESSONS.md).
- Vision check: reporting the failed counted-cost contract preserves the vision's strict
  allocation requirement. A measurement redesign needs review; no product default changed here.

## Focused reproduction

Use this temporary Gradle init script. Applying the override at task-graph readiness avoids the
project's later fork-option copying overwriting it. The comparison test is outside CONV-306 and
is excluded to isolate the exact-zero failure.

```groovy
gradle.taskGraph.whenReady { graph ->
    graph.allTasks.findAll { it.path == ':sirix-core:topTierAllocationBudgetTest' }.each { task ->
        task.jvmArgs = task.jvmArgs.findAll { !it.startsWith('-XX:CompileThresholdScaling=') }
        task.jvmArgs "-XX:CompileThresholdScaling=${System.getProperty('allocation.scaling', '0.05')}"
        task.filter.excludeTestsMatching 'io.sirix.page.HOTLeafCodecAllocationTest.encodedPathsAddNoAllocation'
    }
}
```

```bash
./gradlew --no-daemon --console=plain -x verifyNullMarkedPackages \
  --init-script <temporary-init-script> -Dallocation.scaling=0.05 \
  :sirix-core:topTierAllocationBudgetTest --rerun
# Add --tests io.sirix.index.hot.page.HOTLeafLookupAllocationTest for the isolated reproduction.
```

On the submitted code the five default allocation tasks passed: 92 tests passed and the three
planned compact-image tests were skipped. Scaling 25 passed all 25 selected drained tests, with
132 zero-byte windows. The standing one-byte injections rejected 24 bytes in each of six windows;
invalid controls were rejected, and forcing the no-top-tier instrument to stop level 4 failed its
JVM precondition as expected. These are executed test-infrastructure interfaces, not an application
UI flow. The low-threshold exact-zero failure remained unresolved in those runs.

Diagnostic recordings and build outputs were temporary and removed after extracting these
initial observations. That investigation claimed no mutation result because it retained no
helper-code change.

## Repair: drain method entries and the instrument as well as loop back edges

The focused command above reproduced the 18-entry lookup's 896 bytes in window 4 (exit 1).
The warm-up had treated invocation thresholds as counts of loop operations: at scaling 0.05,
one 8,192-operation helper call met its 6,000-operation requirement. An OSR compilation of that
loop does not establish that the normal method entry is compiled. Nor did a zero-only warm-up
exercise the control branches. The allocation counter's status-query path was also outside the
declared drain, leaving its declaring class's string resolution to a later counter read.

CONV-306 now distinguishes helper invocations from back edges. Before reading allocated bytes,
the instrument exercises the enabled-status query at the live invocation threshold's safety
multiple, warms all three helper modes with whole batches, then exercises short helper calls
through both planting branches at that same invocation multiple. Each call receives its own
preparation; none of this warm-up reads or discards an allocated-byte count. The existing warm-up
operation cap includes the additional helper calls and control batches. The measured windows,
their zero assertions, and the 16-byte single-object control bound are unchanged.

Warming only the status query was insufficient: the complete fork instead failed its first
32-entry lookup with the previously attributed 232-byte vector fallback (exit 1). With both
drains, the same complete scaling-0.05 fork passed all 25 selected tests (exit 0): every measured
window was zero and every single-object control was 16 bytes. The existing
`HOTLeafLookupAllocationTest.cachedLookupsAllocateNothing` is the regression: it executes both
lookup interfaces against the JDK's unsigned-order oracle and rejects both observed allocations.
The unchanged comparison budget remains excluded only in the scaled diagnostic runs, in accordance
with the maintainer's accepted limitation.

Focused verification used `--no-daemon --console=plain -Dorg.gradle.jvmargs=-Xmx2g
-PtestHeapMin=256m -PtestHeapMax=2g -x verifyNullMarkedPackages` with the Gradle wrapper:

| Check | Result |
|---|---|
| Default `topTierAllocationBudgetTest`, all four affected classes | 29 passed; exit 0 |
| `hotLeafNarrowVectorAllocationTest`, both affected classes | 16 passed; exit 0 |
| `zeroAllocationBudgetTest --tests io.sirix.budget.ZeroAllocationBudgetTest` | 7 passed; exit 0; each one-byte injection was rejected at 24 bytes |
| Complete drained fork at scaling 0.05 after restoring the mutations | 25 passed; exit 0; 132 zero-byte windows and 22 single-object controls at 16 bytes |
| Isolated lookup class at scaling 0.05 | 8 passed; exit 0 |
| Complete drained fork at scaling 25, using the init script above | 25 passed; exit 0 |
| Lookup class at scaling 100, using the same init script | All 8 fixtures refused the rounded 39,003,840-operation warm-up before measurement; cap 16,000,000; expected exit 1 |

Manual mutation of the changed test utility (outside PIT's production-class targets): removing
the helper/control drain while retaining counter initialization failed at 232 bytes; removing
counter initialization while retaining the helper/control drain independently restored the
18-entry lookup's 896-byte failure. Both mutants were killed by the existing behavior test in
the complete scaling-0.05 fork (exit 1). Neither mutation is retained.

Vision check: this repairs measurement of the counted-cost contract without widening a bound or
changing a runtime default. Contract class: test instrument; CONV-306 clauses 1, 3 and 5.

## Follow-up: observe the compiled state instead of estimating it

The complete scaling-0.05 fork reproduced the 18-entry lookup's 896-byte fourth N window again
(exit 1), despite the earlier passing repair runs above. The threshold-based repair remained a
measurement defect: HotSpot scales the live tier thresholds at startup, so an earlier-compiling
JVM received a shorter warm-up. Neither a count of back edges nor a count of invocations proves
that the measured method has reached the top tier.

The instrument now records completed `jdk.Compilation` events during warm-up. It requires a
successful level-4 normal-entry compilation of the workload's `run` method and a subsequent whole
warm-up round with no further successful level-4 compilation. Earlier observations of the same
workload class are retained for repeated fixtures in the isolated JVM. Each round exercises whole
zero, single-object and per-operation batches, short calls through both planting branches, and
the allocation counter's status query. The 16-million-operation cap bounds the total warm-up work;
if compilation or quiescence cannot be established, the failure names the missing precondition.
No allocated-byte reading is made during warm-up, and no measured window is discarded or retried.

The cold vector fallback is a different mechanism from the counter's late string resolution.
With ordinary object headers, the three vector call sites allocate eight objects totaling 256
bytes, as detailed in the [original write-up's follow-up](2026-12-loader-budget-compile-request-strings.md#follow-up-the-rule-for-every-exact-zero-allocation-budget).
The earlier 232-byte attribution used a different header layout. No deoptimization event named
`findEntry` in the later attribution: those vector operations had not yet been intrinsified.
CONV-306 now explicitly states that its zero describes compiled, steady-state execution; the
pre-existing incubator Vector API fallback has no non-allocating form before the top tier.

Vision check: the change restores measurement of the counted-cost contract, preserves every zero
and control bound, and changes no runtime default. Contract class: restore (test instrument).

The observation initially refused forwarding lambdas as well: the normalizer's batch method was
hot while its tiny forwarding entry could remain in C1. The normalization and spine-refresh
workloads now contain those same batch loops directly in their `run` entries, so the observed
compilation belongs to the method that performs the measured operations. Their operations,
controls and zero assertions are unchanged. Hidden lambda names are normalized to the dotted
class names used by Flight Recorder.

The readiness protocol has a requirement-derived behavior test,
`readinessRequiresSuccessfulNormalEntryCompilationAndAQuiescentRound`: unsuccessful, C1, OSR and
unrelated-method events cannot establish an entry; its compiling round cannot be accepted as
quiescent; compilation elsewhere in a round prevents readiness; an observed entry remains known
for repeated fixtures. The existing allocation suites remain the end-to-end regression tests.

Nine manual mutations of this new protocol were independently rejected by that behavior test
(each executed one test, failed with an assertion, and exited 1):

| Mutation | Rejected behavior |
|---|---|
| Ignore compilation level | C1 establishes the normal entry |
| Ignore compilation success | a failed compilation establishes the normal entry |
| Accept OSR as a normal entry | only the loop, rather than the next invocation, is compiled |
| Accept another method of the class | a compiled preparation method establishes the workload entry |
| Drop entry evidence | an unseen entry is accepted |
| Drop quiescence | the compiling round is accepted |
| Do not reset the round | a later quiet round is rejected |
| Ignore compilation of other methods | a compiling counter wrapper is treated as quiescent |
| Clear entry history each round | repeated fixtures lose completed compilation evidence |

The threshold-derived warm-up and its old mutation dispositions are superseded by this observed
precondition; none of those threshold calculations remains in the instrument.

Observation granularity matters as well as the readiness predicate. The first observed design used
8,192 short-call iterations per round. At scaling 25 it accepted a quiet gap before a newly reached
short-vector branch had finished compiling: the 10-entry lookup then read 1,310,848 bytes in an N
window (exit 1). Requiring every profiled callee to obtain its own top-tier entry instead refused
valid inlined code, including segment offsets and vector accessors. Those tentative callee guards
were removed. A complete observation round now includes 262,144 short-call iterations in addition
to the three whole batches. This fixed granularity is independent of JVM thresholds; reaching its
work count never establishes readiness. The recorded normal-entry compilation and a subsequent
whole round without further top-tier compilation remain mandatory, under the same total-work cap.

With compilation of the lookup workload's `run` entry explicitly excluded, the 18-entry lookup
refused measurement at the cap and named the missing compiled entry (one test failed, exit 1),
without opening any measured window. The same fixture with compilation allowed passed (one test,
exit 0), with six zero-byte windows and a 16-byte single-object control.


### Final focused verification

Linux x86-64, Oracle GraalVM 25.0.3. All Gradle runs used the wrapper with `--no-daemon
--console=plain -Dorg.gradle.jvmargs=-Xmx2g -PtestHeapMin=256m -PtestHeapMax=2g
-x verifyNullMarkedPackages` and reran the selected allocation tasks only.

| Check | Final result |
|---|---|
| Core `zeroAllocationBudgetTest`, `topTierAllocationBudgetTest`, `hotLeafNarrowVectorAllocationTest`; query `zeroAllocationBudgetTest`, `bitemporalLoaderAllocationTest` | Exit 0; 93 passed, three planned compact-image skips; all 330 non-instrument windows zero, all 55 single-object controls 16 bytes |
| Complete drained fork, scaling 25, using the override above | Exit 0; 25 passed; all 132 windows zero, all 22 single-object controls 16 bytes |
| Complete drained fork, scaling 0.05, using the same override | Exit 0; 25 passed; all 132 windows zero, all 22 single-object controls 16 bytes |
| `ZeroAllocationBudgetTest`, including the new readiness test | Eight passed; every one-byte injection rejected at 24 bytes; missing, excessive and oversized controls rejected |
| Force no-top-tier budgets into default-top-tier or untiered JVMs; force drained budgets into a no-top-tier or background-compiling JVM | Each selected test exited 1 with its explicit lane refusal |
| Exclude the lookup workload entry from compilation | One selected test exited 1 at the warm-up cap; no measured window opened; the compilation-enabled control passed |
| Nine readiness-protocol mutations, with the original instrument as a passing control | All nine killed by assertion failures; no surviving new mutant |

The codec comparison budget stayed unchanged and excluded only from the scaled runs. No product
source changed, no zero assertion or control allowance changed, and no failed window was retried
or discarded. Temporary recordings, launchers, caches, native binaries and build outputs were
removed after extracting the results.
