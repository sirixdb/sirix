# Bug: a compile request allocated inside a zero-allocation window

- Fix / issue: this change; no issue was filed. Two earlier repairs,
  [#1426](https://github.com/sirixdb/sirix/pull/1426) (a clean fork with blocking compilation) and
  [#1352](https://github.com/sirixdb/sirix/pull/1352) (a warm-up of short calls), stopped the
  failures without identifying the allocation; their write-ups are
  [store-feature-ci-gate.md](store-feature-ci-gate.md) and
  [bitemporal-allocation-warmup.md](bitemporal-allocation-warmup.md).
- Symptom: `BitemporalLoaderBudgetTest.scratchAndNativeSlotsAreReusedAndFailureClosesOwner` read
  1,360 allocated bytes in a window that must read zero, on the macOS query lane of runs
  43205741111 (2026-11-12), 43621022969 (2026-11-14), 43736954290 (`main`, 2026-11-15) and
  43765735357 (2026-11-15). None of those changes touched the loader or the test. Each failure was in
  window 4, the first of the two windows the test asserted. The same 1,360 bytes are in the logs of
  lanes where the test passed, in a window nothing asserted: window 3 on macOS in three runs and
  window 1 on Windows in three runs.
- Trigger: the measuring thread asks for the first top-tier compilation of a method of the test
  class, here the measured helper `replaceRepeatedly`, while a window is open.
- Root cause: before HotSpot queues a C2 or JVMCI compilation, the thread that requests it
  resolves every string constant of the class that declares the method
  (`CompileBroker::compile_method` calls `ConstantPool::resolve_string_constants` when the compiler
  is C2 or JVMCI; C1 requests skip it). Each constant not yet interned becomes a `String` and its
  byte array, allocated by the requesting thread and counted by its allocated-bytes counter. The
  failing test class carried 24 string constants, most of them assertion messages no bytecode had
  executed yet. The request is made when a counter overflow is noticed, after the lower tier's code is
  installed and with thresholds that scale with the length of the compile queue, so its position
  among the windows follows compiler load: window 1 on the Windows runners, window 3 or 4 on the
  three-core macOS runners. The loader allocates nothing: the read/replace/write cycle and the
  parser read zero bytes in every window with the top tier disabled and under the interpreter.
- Why tests missed it: the test measured six windows and asserted the last two, on the assumption
  that four unasserted windows let the JVM settle. That made the outcome depend on where an
  asynchronous event fell, and it hid the event whenever it fell early. Neither repair recorded the
  allocated objects of the failing JVM configuration with their requester: the first write-up says
  the attribution "could not be recovered", the second saw "23 strings and 23 backing byte arrays"
  at the helper's loop back-edge and ascribed them to the installation of on-stack-replacement
  code. Both repairs worked by making the request arrive before the asserted windows, which left the
  mechanism in place: on `main` before this change, the test fails again as soon as the compile
  thresholds are scaled (see the table below).
- Regression test: `BitemporalLoaderBudgetTest`, run by `:sirix-query:bitemporalLoaderAllocationTest`
  with `-XX:TieredStopAtLevel=1`
  ([CONV-306](../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets)).
  `allocationBudgetsRunWithoutATopTierCompiler` fails in the lane's former configuration and passes
  in the new one; the two budgets now assert every post-warm-up window at N and 2N, with
  unmeasured warm-up and same-helper allocation controls. Evidence below.
- Lesson: attribute failing allocations with stacks before changing warm-up; measure every
  exact-zero budget on the one instrument of
  [CONV-306](../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets).
  See [Lessons](../LESSONS.md)
  (see the [fragment convention](../../changelog.d/README.md)).

## The allocation, object by object

The mechanism alone, in [a class](evidence/loader-budget-compile-request-strings/CompileRequestStrings.java.txt)
with a hot loop and eight 41-character literals in a method that never runs
([output](evidence/loader-budget-compile-request-strings/mechanism-probe.txt)): the loop's window in which the top-tier compilation is requested reads 816 bytes; with
the literals resolved first it reads 112, the class's other unresolved constants. The difference is
8 × 88 bytes, a 24-byte `String` and a 64-byte array per literal. With `-XX:TieredStopAtLevel=1`
every window reads zero; without tiered compilation, where the stop level is ignored, the bytes are
back.

The test itself. Flight Recorder with `jdk.ObjectAllocationOutsideTLAB` enabled and `-XX:-UseTLAB`
records every allocation with its stack. In the failing window of the unchanged test it shows 23
`java.lang.String` and 23 `byte[]`, all with `replaceRepeatedly` at its loop line as the top frame
and no frame of the loader. 23 is the class's 24 string constants less the empty string, which the
JVM has interned already.

The sizes reconstruct every figure seen, from the constant pool of the test class as it was before
the first repair (24 constants, 1,848 bytes as `String` plus array under the default collector):

| Run of that class | Bytes in the one non-zero window | Is |
|---|---|---|
| the test method called alone, C2 | 1,808 | 1,848 less the empty string (40) |
| the whole class through JUnit, C2 | 1,568 | less the two messages (240) of `replacementAllocationBudgetRequiresZeroInBothWindows`, which JUnit runs first |
| the shared CI fork, macOS and Windows | 1,360 | less another 208 bytes of the class's literals that the fork had interned earlier; the fork was not replayed, so which literals is not shown |

The first row is also the 1,808 bytes the second write-up measured. Under ZGC, where a reference is
eight bytes and a `String` 32, the same 23 constants read 1,992 bytes.

## Before and after

`main` is the test and lane as they were before this change; N is 40,000 operations. All runs are
fresh JVMs on Linux x86-64, GraalVM JDK 25, C2 selected with `-XX:-UseJVMCICompiler` where a top
tier is on.

| Arm | Test of `main` | Test of this change |
|---|---|---|
| former lane flags (`-Xbatch`), `-XX:CompileThresholdScaling=25` | fails: 1,808 bytes in window 5 | refuses the JVM: the three tests under CONV-306 name the precondition |
| `-XX:TieredStopAtLevel=1`, thresholds scaled by 25 and by 0.05 | not applicable | passes: windows 0 to 5 read 0 |
| `-XX:TieredStopAtLevel=1` under G1, ZGC, Serial, Parallel, without TLABs, with compact object headers, without compressed class pointers | not applicable | passes: windows 0 to 5 read 0; the single-object control reads 16 bytes (8 with compact headers) |
| loader with `new byte[1]` planted once, in the call that falls into window 3 | passes: window 3 reads 24 bytes and is not asserted | fails: 24 bytes at 2N |
| loader with `new byte[1]` planted every 100,000th call | fails: 24 bytes in window 5 | fails: 24 bytes in window 0 |
| loader with `new byte[1]` planted in every call | fails: 960,000 bytes at N | fails: 960,000 bytes at N |
| reader with `new byte[1]` planted once, in the third of the six parser passes | passes: only the last two passes are asserted | fails: 24 bytes in the second measured pass |

The scaled thresholds stand in for the load-dependent thresholds of a busy fork; they put the
helper's first top-tier request after the warm-up, and the test of `main` then fails in every
fresh JVM, with C2 and with the Graal compiler, with and without blocking compilation. The planted
allocations are in disposable copies of `BitemporalIntervalStore.Intervals.replace` and
`BitemporalEventReader.advance`; no production source changes in this repair. The raw lines are in
[arms.txt](evidence/loader-budget-compile-request-strings/arms.txt).

Before the parser follow-up below, the same fork through Gradle
(`:sirix-query:bitemporalLoaderAllocationTest`) passed its eight tests; with the lane's former
flags restored (`-Xbatch`, top tier on) the three tests under CONV-306 failed on the precondition.

## Mutations of the test's own logic

No production logic changes, so PIT has nothing to mutate. The assertions this change adds were
mutated by hand, one at a time, and the class run in the lane's JVM:

| Mutation | Detected by |
|---|---|
| the top-tier check ignores a JVM without tiered compilation | `topTierCompilerDetectionRejectsDefaultAndUntieredJvms` |
| the top-tier check accepts stop level 4 (`>` for `>=`), or accepts every JVM | `topTierCompilerDetectionRejectsDefaultAndUntieredJvms` |
| only the last pair of windows is asserted, as before this change | `everyMeasuredWindowIsAssertedAndNoControlWindowIs` (window 0) |
| only the first pair of windows is asserted | `everyMeasuredWindowIsAssertedAndNoControlWindowIs` (window 2) |
| the control windows are asserted too | `everyMeasuredWindowIsAssertedAndNoControlWindowIs`, `scratchAndNativeSlotsAreReusedAndFailureClosesOwner` |
| the N assertion, or the 2N assertion, is removed | `replacementAllocationBudgetRequiresZeroInBothWindows`, `everyMeasuredWindowIsAssertedAndNoControlWindowIs` |
| the controls plant nothing | `scratchAndNativeSlotsAreReusedAndFailureClosesOwner`: the single object is not counted |
| the single-object control plants two objects | `scratchAndNativeSlotsAreReusedAndFailureClosesOwner`: 32 bytes exceed one minimal object |
| `allocationBudgetsRunWithoutATopTierCompiler` checks nothing | not in the lane, whose JVM satisfies the precondition; in a JVM with a top tier the two budgets still fail on it |

The logs at hand of cross-platform query lanes run since the second repair merged are those of
lanes that failed for other reasons (2026-11-17 to 2026-11-29: six macOS, nine Windows and two
Linux arm64). In all 17, every one of the six windows read zero, so the repairs did hold under the
default thresholds.

## What changed

- The lane runs the class with the top compilation tier disabled. No compile request then reaches
  the string-constant resolution, and the counter reads allocation as the code writes it, without
  what escape analysis removes in one compilation and not in another.
- The class reads the JVM's `TieredCompilation` and `TieredStopAtLevel` and fails in a JVM that has
  a top tier, instead of measuring something else there.
- Both budgets warm up without reading the counter and then assert every window: six for the
  interval cycle (three at N, three at 2N), ten for the parser (five pairs at N and 2N). Parsing N
  consumes one complete 4,776-event stream; 2N consumes two independent complete streams, both
  prepared outside the measured window. Concatenating two inputs into one stream would violate
  the ordering and cardinality contract.
- Both helpers have a control that allocates one escaping object in a whole 2N window and requires
  the counter to show it, alone, and the budget to reject it; their per-operation controls must
  show a positive slope.

## Parser follow-up: complete CONV-306 evidence

The first repair asserted five parser passes of a single size, but discarded its warm-up
counter reading and lacked parser-specific positive controls. The follow-up explicitly runs
the same helper without either counter read, then measures five pairs of complete canonical
streams. The two-stream window does not include fixture construction, assertions or closing
the readers. Every stream's cardinality, final table, reusable payload and end-of-input are checked.

The isolated Gradle task passed all nine tests, both with and without coverage: all ten parser
windows read zero, the single-object control read 16 bytes and the per-event controls read 76,416
and 152,832 bytes at N and 2N. JUnit executions on G1 with compile thresholds at 25 times and
0.05 times (the latter without TLABs), and with compact object headers, also passed. In a disposable copy of the actual reader, an escaping `new byte[1]` on the
33,440th invocation of `advance` passes the earlier parser test (which ends before that call)
and fails the extended parser test at 2N with 24 bytes. Separately planting a one-byte array on
the first event of the second stream in the test helper fails the 2N assertion (24 bytes).
Neither plant is in the shipped code.

There is no changed production code for PIT. Seven manual mutations of the parser harness
were all rejected by its behavior assertions:

| Mutation | Observable failure |
|---|---|
| Single-object control plants zero or two objects | control reads 0 or 32 bytes, not one minimal object |
| 2N per-event control plants only one object | control reads 16 bytes against 76,416 at N; slope fails |
| Second stream omitted | expected 9,552 parsed events, got 4,776 |
| N or 2N zero assertion removed | `parserAllocationBudgetRequiresZeroInBothWindows` rejects the missing assertion |
| Equal nonzero windows accepted | `parserAllocationBudgetRequiresZeroInBothWindows` rejects the equal nonzero pair |

## Reproduction

```bash
# The fixed lane
./gradlew :sirix-query:bitemporalLoaderAllocationTest

# The mechanism in the unchanged test: check out the parent of this change, build the query test
# classes, and run the class through the JUnit console launcher with the query test runtime
# classpath and
#   --enable-preview --enable-native-access=ALL-UNNAMED -XX:-UseJVMCICompiler -Xbatch \
#   -XX:CompileThresholdScaling=25
# Add -XX:-UseTLAB and
#   -XX:StartFlightRecording:filename=window.jfr,jdk.ObjectAllocationOutsideTLAB#enabled=true,jdk.ObjectAllocationOutsideTLAB#stackTrace=true
# then `jfr print --events jdk.ObjectAllocationOutsideTLAB window.jfr` lists the 46 objects.
```

## Limits

- No macOS machine was available. The macOS evidence is the CI logs above and, for this change,
  the macOS query lane of its own pull request.
- The 208 bytes that separate the CI figure from the local one were not attributed literal by
  literal.
- The macOS evidence for the repository-wide follow-up below is again the CI lanes of its own pull
  request.

## Follow-up: the rule for every exact-zero allocation budget

The mechanism is not loader-specific, so CONV-306 now governs every exact-zero allocation budget in
the repository, and all of them are measured on one instrument,
[`ZeroAllocationBudget`](../../bundles/sirix-core/src/test/java/io/sirix/budget/ZeroAllocationBudget.java).
Fourteen suites were found by searching for the thread allocated-bytes counter and for assertions of
exactly zero bytes; the fifteen suites CONV-306's inventory now lists are those plus the
instrument's own. Budgets with a tolerance, a slope or an arm-to-arm comparison were left alone:
they are not exact zeros, and their figures legitimately depend on what the top tier removes.

Measuring every one of them without a top tier is not possible, and the search found why: four of
them read megabytes in that lane, because the path's zero is a property of the compiled form.

| Suite | Bytes in the no-top-tier lane, with the pre-change assertions | Why |
|---|---|---|
| `HOTLeafLookupAllocationTest` | 2.0 to 6.0 MB per 4,096-probe window, 7 of 8 cases failing | the lookup's `jdk.incubator.vector` operations are allocation-free only as top-tier intrinsics |
| `HOTLeafCodecAllocationTest` | 1,245,184 bytes per window, all 4 cases failing | the same, through the leaf writer and the cached lookup |
| `HOTCommitAllocationBudgetTest` | the three exact zeros hold; 5 of its bounded fold and publication budgets fail | those budgets count one owned graph per fold, which the top tier scalar-replaces |
| `FrameReuseAllocationBudgetTest` | the exact zero holds; its two relative reuse budgets fail at 1,441,792 against 1,310,720 bytes | the handle allowance is what the top tier removes |

So CONV-306 has two lanes. The default has no top tier. The second keeps one and drains it:
background compilation is disabled, and the instrument now observes completed top-tier compilation
of the workload entry followed by a whole warm-up round without further top-tier compilation.
The earlier warm-up estimate used live tier thresholds, which HotSpot scales at startup. At
`CompileThresholdScaling=0.05`, this shortened warm-up enough to admit non-intrinsified vector
operations and later counter-wrapper compilation. Threshold arithmetic did not establish the
compiled steady state; the new precondition fails closed under a fixed work cap instead.

The allocation attribution also defines the scope of the zero: a cold `findEntry` call through
`pextSearch` reaches three vector operations in `HOTLeafPage.simdEqualitySearchBytes`. With the
lane's ordinary object headers, the fallback objects are:

| Call site | Objects | Bytes |
|---|---|---|
| `ByteVector.broadcast` | species lambda (24), backing `byte[]` (48), `Byte256Vector` (24) | 96 |
| `ByteVector.fromArray` | `Byte256Vector` (24), backing `byte[]` (48) | 72 |
| `Byte256Vector.compare` | comparison lambda (16), `Byte256Mask` (24), backing `boolean[]` (48) | 88 |

These eight objects total 256 bytes per fallback call. No recorded deoptimization named
`findEntry`: the operations had not yet been intrinsified in that window. This is pre-existing
incubator Vector API behavior, with no non-allocating fallback before the top tier. CONV-306
specifies the compiled, steady-state hot path; cold execution is outside this requirement and
this repair. No product implementation or codec comparison allowance was changed.

The drained lane was checked against the same stress arm as the fix: with
`-XX:CompileThresholdScaling=25`, where the old `HOTLeafLookupAllocationTest` design depended on the
request falling before pass 11, the earlier threshold-derived instrument ran 367 warm-up rounds instead of 15 and all eight
cases read zero in every window. This historical result did not establish the low-threshold
precondition, which is why the instrument now observes compilation instead. `-XX:MaxVectorSize=16 -XX:-UseJVMCICompiler`, the narrow-vector
fork's configuration, also reads zero in every window.

The planted-allocation proof is now standing rather than one-off: the instrument's single-object
control plants one escaping object in a whole 2N window of the suite's own measured helper, requires
the counter to show it alone (16 bytes, 8 with compact headers), and requires the budget to reject
it. Every suite runs that control on every run, and one minimal object is smaller than the one-byte
array the earlier arms planted. The instrument also counts the plants, so a control that plants
nothing, or twice, fails rather than passing on a figure of zero.

### Mutation evidence for the instrument

Everything this change adds is test code, and the PR mutation lane mutates only the production
classes its target list names, so it has nothing to report on this diff. The instrument's earlier
threshold-derived logic was mutated by hand instead, each mutant compiled over the suite's classes
and the test run below rerun against it. The outcomes and survivor rationales are recorded below.
The [observed-compilation repair](2026-12-drained-low-threshold-allocations.md#follow-up-observe-the-compiled-state-instead-of-estimating-it)
supersedes the threshold calculations and their mutation dispositions (M3–M5), and owns the later
mutation evidence.

| # | Mutant | Verdict |
|---|---|---|
| M1 | `hasTopTierCompiler`: `stopAtLevel >= 4` becomes `> 4` | killed (`ZeroAllocationBudgetTest`, 1 failure) |
| M2 | `hasTopTierCompiler`: an untiered JVM reports no top tier | killed (4 failures) |
| M3 | the drained warm-up takes the smaller of the two tier thresholds | killed (`HOTLeafLookupAllocationTest` under `-Xbatch -XX:CompileThresholdScaling=25`, 1 failure) |
| M4 | the drain safety factor becomes 1 | killed (same suite and flags, 2 failures) |
| M5 | the warm-up round count floors instead of ceils | **survived**: at any threshold where one round would matter the `Math.max(1, …)` floor already returns 1, so the mutant can only ask for one round of 2N operations fewer than the demanded units, which the 3× safety factor covers |
| M6 | the budget stops asserting the 2N window | killed (3 failures) |
| M7 | every measured window is N, never 2N | killed (1 failure) |
| M8 | a measured window may plant | **survived**: a plant allocates a whole object, so the window's own zero assertion fails anyway; the plant count only names the cause instead of reporting 16 unexplained bytes |
| M9 | the single-object control may read any figure | killed (1 failure) by `aControlThatAllocatesMoreThanItsOneObjectIsRejected`, which states clause 5's isolation claim: a control that allocates beyond its one object is rejected |
| M10 | the per-operation control need only not shrink | **survived**: the plant count is checked first, and every plant allocates the same object, so a control whose figure fails to scale has already failed its count |
| M11 | a control need not plant exactly what it was asked for | **survived**: the single-object guards catch every wrong count that changes the figures; a workload that reaches this check alone would have to plant correctly in one control and not in another |

The surviving plant/control guards (M8, M10 and M11) are kept: each states one property of clause 5
or 3 and gives its precise failure message. Their recorded dispositions are in the table above.
