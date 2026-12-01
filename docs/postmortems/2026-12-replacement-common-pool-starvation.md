# Bug: replacement starves its revision-cache loader

- Fix / issue: PR #1527, macOS `core-non-index` check at `f715a629`.
- Symptom: concurrent resource replacement stalled until the CI job's hour-long cap instead of
  publishing a complete fresh history. The macOS run also reported a missing expected restoration
  exception.
- Trigger: blocking Sirix calls from a small ForkJoin common pool, with a second replacement
  waiting on the first replacement's mutation gate.
- Root cause: a caller held resource locks while resolving the revision cache's synchronous view.
  The backing async cache used Caffeine's default common-pool executor. In addition,
  `FileChannelWriter.write` publishes revision metadata with an explicit default-executor
  `CompletableFuture.supplyAsync` at line 1230. Both FILE_CHANNEL and MEMORY_MAPPED share this
  writer. That future remains dependent on the common pool
  even when the cache itself has a direct executor, so the load needs a worker occupied by callers.
  The macOS dump showed
  `PerResourceRevisionFileDataCache.SynchronousView.get` waiting on the future while another
  worker parked on the mutation gate. Linux reproduction pins the pool to 1 and 2 workers.
- Why tests missed it: the ordinary test used the default `CompletableFuture` executor on machines
  with more available workers; no fresh-JVM test established the low parallelism before pool
  initialization. The timeout extension emitted a dump but allowed the process to remain alive
  when interruption could not release the product locks.
- Attempted correction (incomplete): give the shared revision cache `Runnable::run`, matching the
  dictionary and verdict caches. All resource views, backends, misses and synchronous consumers inherit the correction;
  hits retain their existing path. Maintenance also runs on the caller, the existing sibling-cache
  trade-off. This alone does **not** resolve the writer-supplied future: both pinned-pool children
  still deadlock after this change. The fix instructions require stopping before changing the
  prescribed design, so the writer publication correction awaits a decision. Ordinary blocking
  replacement tests use their own executor. The timeout extension
  flushes both streams and halts after its dump, bypassing potentially blocked shutdown hooks.
- Regression test: `ResourceReplacementForkedJvmTest` exercises actual common-pool replacement
  callers at parallelism 1 and 2 with a 64 MiB allocator, along with
  `failedRestorationRefusesAccessUntilReopen` and all four live publication-failure cases.
  `TimeoutThreadDumpExtensionTest` forks a child that holds a monitor and a ReentrantLock, ignores
  interrupts and registers a blocking shutdown hook; its oracle is exit status 1 and the full,
  flushed live dump. A successful child exits normally without a dump.
- Local evidence: the before-fix forked suite failed at pool sizes 1 and 2, with captured dumps in
  `build/ci-starvation-pool1-before.txt` and `build/ci-starvation-pool2-before.txt`. The same two
  cases still fail after setting the cache executor (`build/ci-regressions-executor-fixed.log`).
  The independent timeout regression passes after adding halt and flushing both streams
  (`build/ci-timeout-restoration-before.log`). At pool sizes 1 and 2 with a 64 MiB allocator, the
  existing failed-restoration test and all four publication-failure cases also pass
  (`build/ci-timeout-restoration-pool2.log` for size 2). The reported missing
  restoration exception has not been reproduced locally; no expectation or product change was made.
- Broader local check: the required `:sirix-core:test --tests io.sirix.access.ResourceReplacementTest`
  command passed all 136 cases and its allocation/storage prerequisites through the absolute
  `heavy.sh` wrapper (`build/ci-resource-replacement.log`). This does not resolve the deliberately
  failing pinned-pool regression.
- Build check: `heavy.sh ./gradlew --max-workers=2 classes testClasses spotlessCheck` passed
  (`build/ci-root-fix-build.log`). Full work-budget and PIT validation are not complete for this
  incomplete correction. The macOS check remains unresolved; no commit, push or CI rerun was made.
- Mutation-lane placement: the forked replacement suite runs in ordinary CI and has no changed-line
  PIT association. Child JVMs load unmutated classes, so running them per parent mutant adds cost
  without testing that mutant. The before/after executor counterfactual is checked separately.
- Lesson: synchronous cache views must never depend on the common pool; ordinary tests must not
  run blocking product calls on it either. See [the lesson fragment](../lessons.d/replacement-common-pool.md),
  collected into [LESSONS.md](../LESSONS.md).
