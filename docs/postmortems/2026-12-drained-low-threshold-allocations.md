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
