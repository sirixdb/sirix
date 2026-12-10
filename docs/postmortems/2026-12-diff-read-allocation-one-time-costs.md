# Bug: one-time thread and JVM costs failed the diff-read allocation comparison

- Fix / issue: this change; no issue was filed. The test came with
  [the output-allocation fix](2026-12-diff-read-output-allocation.md).
- Symptom: `DiffReadWorkBudgetTest.additionalCollapsedChildCostsOnlyItsOutput` failed at its last
  assertion (`expected: <true> but was: <false>`, line 735) in the `offlineTest` task of the
  "Test query, Kotlin, and PIT tooling" job, always for `[1] FILE_CHANNEL`, in five of the 47
  completed runs of that job between 2026-12-06 and 2026-12-09: on `main` in 47657317481 (the
  merge of [#1552](https://github.com/sirixdb/sirix/pull/1552), which added the test), 47690290477
  and 48376478719, and in pull-request runs 48350108481 and 48392199624. None of the changes after
  #1552 touched the diff read; the next `main` run after 48376478719 passed.
- Trigger: one request in the asserted window pays a cost that belongs to its worker thread or to
  the JVM. The test compared a single window of `[0,[7],[7]]` with a single window of `[0,[7]]`
  and allowed only the output's growth, 316 bytes, on a request that allocates about 225 KB.
- Root cause: a window counts everything the request's server worker allocates, and the request
  runs on whichever thread of the coroutine IO pool picks it up. Recorded with Flight Recorder
  (`jdk.ObjectAllocationOutsideTLAB`, `-XX:-UseTLAB`, full stacks) and compared, window by window,
  with a window of the same request that did not pay it, three costs land in some window once:
  the first sidecar read on a thread fills the JDK's per-thread temporary direct-buffer cache
  (`sun.nio.ch.Util$BufferCache`, a 4,112-byte array and its buffers; about 5.8 KB in all); the
  first time the revision-root Caffeine cache schedules its maintenance from a thread,
  `ForkJoinPool` gives that thread a submission queue (2,064 + 312 = 2,376 bytes); and after a
  fixed number of calls the JDK compiles a customized form of the method handle behind
  `MessageDigest.getInstance("SHA-256")`'s provider constructor, inside whichever request makes
  that call (31,824 bytes). With a top-tier compiler, compile requests and changes in escape
  analysis add more of the same kind. Each is paid once, adds bytes and never removes any, and
  none depends on the number of records. Eight unmeasured requests per width did not help: they
  warm the thread they run on, not the thread a later request runs on, and the JVM-wide thresholds
  count calls from every earlier test in the fork, which is why only the first parameter failed.
- Why tests missed it: the assertion read one window per width, so the outcome depended on where
  an unrelated one-time event fell, and most of the time none fell into the asserted window: five
  of 47 CI runs failed, and 3 and 1 of 200 local repetitions. The test was added with the fix it
  guards, and its failure on that merge was not investigated.
- Regression test: the same test, which now measures the two widths alternately in eight pairs
  after eight warm-up pairs and compares each width's least window. Evidence below: run 200 times,
  the former test failed 3 and 1 times and the new one never; a planted one-time allocation in the
  last window fails the former test and passes the new one; a planted allocation per record fails
  the new test on both storage types, while the former one missed it on `FILE_CHANNEL`.
- Lesson: extended the existing warm-up and one-time-allocation entry in
  [Lessons](../LESSONS.md) in place, which is what the
  [fragment convention](../../changelog.d/README.md) asks for a recurring failure mode: before
  tightening or loosening an allocation comparison, attribute the failing window's objects with
  their stacks; compare one-sided noise by the least of interleaved windows, not by a single
  window. That entry's earlier case, the
  [compile-request write-up](2026-12-loader-budget-compile-request-strings.md), is the same family:
  a cost paid once fell into the one asserted window. The remedy differs because
  [CONV-306](../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets) leaves "a
  budget that compares one arm with another" outside its no-top-tier instrument, so this comparison
  takes the least of interleaved windows instead of that lane, although the no-top-tier arm below
  shows its marginal cost to be a deterministic 16 bytes.

## Measurements

All on Linux x86-64, the module's `offlineTest` JVM flags, through Gradle. "Window" is the
allocated-bytes figure of one request; "least delta" is the least `[0,[7],[7]]` window minus the
least `[0,[7]]` window of one repetition; the output grows by 316 bytes.

Where the outliers came from, probing the former shape (nine windows per width) many times in one
JVM:

| Arm | Repetitions | Windows more than 200 bytes above their width's least | Former rule fails | Least delta (bytes) |
|---|---|---|---|---|
| default compiler | 150 | 120 of 2,700 | 7 | -448 to 160 |
| `-XX:TieredStopAtLevel=1` | 120 | 28 of 2,160 | 2 | 16 in every repetition |

Without a top tier the request's own marginal cost of one more collapsed child is 16 bytes in
every repetition. Its outliers include the three one-time costs named above, each at the request
where it is first paid (5,760 bytes at the first request a newly used thread served and 2,376 a
few requests later, 31,824 bytes at the 113th request of the fork); the remaining ones, 744 to 1,680
bytes within a thread's first few hundred requests, were not attributed. In two of the arms each
window's garbage collections were counted too; none of the outliers had one.

The new shape (eight measured pairs after eight warm-up pairs), 100 repetitions per arm; "thread
switches" sends 16 concurrent unobserved requests first, so that later requests land on
different pool threads:

| Arm | Former rule (last window) fails | New rule fails | Least delta (bytes) |
|---|---|---|---|
| default compiler | 0 | 0 | -120 to 56 |
| default compiler, thread switches | 1 | 0 | -176 to 56 |
| no top tier, thread switches | 0 | 0 | 16 in every repetition |

The test itself, its method run 200 times (`FILE_CHANNEL`) in one JVM:

| Arm | Test before this change | Test after this change |
|---|---|---|
| all cores | 3 failed | 0 failed |
| two cores (`taskset -c 2,3`) | 1 failed | 0 failed |

## Planted allocations

A disposable copy of `DiffReadSerializer` allocated a `byte[4096]` once, in the n-th call of
`serialize()`, or a `byte[512]` (528 bytes) in every `record(...)`, one class run per row; no
production source changes in this repair.

| Plant | Test before this change | Test after this change |
|---|---|---|
| 4 KB once, in the 18th request (the former test's last `[0,[7],[7]]` window) | `FILE_CHANNEL` fails | passes |
| 4 KB once, in the 32nd request (the new test's last window) | not applicable | passes |
| 528 bytes per emitted record | `MEMORY_MAPPED` fails, `FILE_CHANNEL` passes | both fail: least delta 544 bytes |

The former test missed the per-record allocation on `FILE_CHANNEL`. It prints no figures; a miss
needs its `[0,[7]]` window to read at least 229 bytes (544 less the allowed 316) more than that
width's usual figure while its `[0,[7],[7]]` window does not, and the new test's message for the
same plant shows `[0,[7]]` windows of one run 232 bytes apart. A single window could thus both
fail without a regression and pass with one. That message also shows a 31,728-byte one-time cost,
the size of the method-handle customization, in the fifth `[0,[7],[7]]` window, where it does not
move that width's least figure.

## Not changed

`collapsedSubtreeHasNoSizeTerm` compares single windows the same way (`<= 256` bytes); it is
disabled until the large-subtree allocation prototype exists and should adopt the same paired
measurement when it is enabled.
