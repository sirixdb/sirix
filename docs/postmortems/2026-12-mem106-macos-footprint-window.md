# Bug: MEM-106 macOS release footprint windows

- Fix / issue: `fm/sirix-mem106-macos-flake`; the failing check came with #1545.
- Symptom: `PlatformReleaseSemanticsTest.macRechargeOfAnUntouchedRunRaisesTheFootprintOnFirstTouch`
  failed `the populated run's release lowers the footprint by at least its size` on most macOS
  `core-non-index` runs from 2026-12-05 (main push run 47547540686 and unrelated pull requests),
  turning every pull request red. Before the macOS release code or the test oracle changed, the
  same test failed 1 of 25 executed macOS runs from 2026-12-03 to 2026-12-05 10:33Z. With the #1545
  test it failed 12 of 17.
- Trigger: macOS arm64 (`macos-26-arm64` runner image), a 4 MiB run filled and then released with
  `MADV_FREE_REUSABLE`. The test sampled `proc_pid_rusage` `ri_phys_footprint` before and after the
  release and required the difference to be at least 4194304 bytes. #1545 added a `mincore`
  residency sample between the first footprint sample and the release.
- Root cause: `ri_phys_footprint` belongs to the whole process and moves in whole 16 KiB pages. The
  check gave every byte of a window's change to the run, with no allowance. Work inside the window
  grew the process by one or more pages and failed a complete release:
  - #1545's `mincore` sample cost 16 KiB to 196 KiB: an `Arena` allocation, and on its first call
    the linking of the downcall.
  - JIT and GC threads grew the process by up to 64 KiB between two adjacent samples.

  The trigger was #1545's added call. The underlying fault was demanding an exact delta from a
  process-wide counter (the lesson recorded for the earlier re-charge oracle follow-ups was not yet
  applied to the release step).
- Evidence: diagnostic macOS run 47573652236 (instrumented copy of the test, 8 full `core-non-index`
  jobs and 10 fresh single-class JVMs; see below).
  - `mach_vm_page_range_query` reported all 256 pages of the run as `PRESENT|REUSABLE` (`0x801`)
    after the release and none reusable after `MADV_FREE_REUSE` in all 18 observations. The release
    primitive works.
  - In the warm `core-non-index` JVM, a footprint window holding only the release dropped by exactly
    4194304 bytes in 8 of 8 jobs. Windows that also held other work dropped by 4145152 to
    4177920 bytes.
  - In fresh JVMs the same release-only window dropped 16 KiB short in 2 of 10. Two consecutive
    footprint samples differed in 6 to 10 of 300 pairs (up to 64 KiB) in fresh JVMs, and in 1 to 2
    of 300 pairs in the warm lane JVM.
- Why tests missed it: #1545's review checked the oracle's logic against simulated footprint
  values in `MemTestOracleRegressionTest`. Real macOS behaviour is visible only on the macOS lane,
  and #1545's own two macOS runs happened to pass.
- Regression test: `MemTestOracleRegressionTest.releaseOracleBoundsUnrelatedFootprintGrowth`
  accepts a complete release measured with the observed two pages of unrelated growth, and growth
  up to the allowance. It rejects one page beyond the allowance, a half release and a no-op release.
  On macOS, `macRechargeOfAnUntouchedRunRaisesTheFootprintOnFirstTouch` now:
  - takes every residency sample before the footprint window, runs each call the window makes once
    beforehand, and checks nothing until after the second sample;
  - requires every page of the released run to be reusable or reclaimed, and no page to stay
    reusable after the re-charge, both per page through `mach_vm_page_range_query`;
  - bounds the footprint drop by the run size minus an eighth of it.

  Before the fix it failed 12 of 17 macOS runs on main and pull requests and every one of 18
  instrumented observations. After the fix (run 47589422280): 0 failures in 10 full macOS
  `core-non-index` jobs and in 30 fresh single-class JVMs, for MEM-106 (1) and (5) alike. In 4 of
  those 40 observations the release-only window of (5) dropped 16 KiB short of the run, so the
  former exact check would have failed them. Linux x64 and arm64 run the two classes unchanged (the
  macOS method is skipped there).
- Lesson: [Lessons](../LESSONS.md) via
  [the fragment](../lessons.d/mem106-macos-footprint-window.md): when the measure is process-wide,
  keep everything but the operation out of the sampling window, bound the delta with a stated
  allowance for other memory owners, and add a witness that belongs only to the object under test.

## What macOS showed on the way

A page released with `MADV_FREE_REUSABLE` and then written again does not count toward the
footprint until `MADV_FREE_REUSE` runs. The diagnostic loop that rewrote and released the same run
300 times saw a footprint drop only on its first release. Without the re-charge advice, reused
memory goes unaccounted. This is the behaviour MEM-106's re-charge row exists for.

## MEM-106 (1) carried the same exposure

`MEM-106 (1)` (`residencyDropsByAtLeastTheRunSizeBeforeAnyAccess`) samples the process footprint
the same way. It never failed on a `core-non-index` run, where the JVM is warm. Run alone in a fresh
JVM it failed 30 of 30 times (validation run 47579206468), with drops 32 to 96 KiB short of the run.
Run 47584118736 split that shortfall: two adjacent samples before the window were equal in 30 of 30
JVMs, and a second release window, run after the first, dropped by exactly 4194304 bytes in 30 of
30. The shortfall was this thread's first-call work inside the window. Warming the release
primitive and the footprint reader beforehand did not remove it (run 47584569567: still 30 of 30
short). The rest was the precondition check between the two samples: Java evaluated its message,
`"... was " + before`, eagerly, and the first string concatenation of that shape in a fresh JVM
bootstraps `StringConcatFactory` and defines classes inside the window. Both windows now run their
calls once beforehand, on a granule of a run neither measures, and hold nothing between their two
samples but the release; every check runs after the second sample. With that, MEM-106 (1) passed
30 of 30 fresh JVMs and 10 of 10 lane jobs with its requirement and exact bound unchanged.

In fresh JVMs, adjacent sample pairs taken after the test still differed in 3 to 10 of 300 cases,
by up to 128 KiB, from JIT activity. That leaves a small chance that MEM-106 (1)'s exact
process-wide bound fails in a cold JVM. Bounding it the way (5) is bounded would change the exact
bound stated for item (1) of MEM-106's Verified by mapping, not the chapter's normative MUST
prose; that is an open captain decision, recorded in MEM-106's Gap/note and not part of this fix.
