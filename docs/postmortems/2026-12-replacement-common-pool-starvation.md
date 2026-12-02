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
- Correction: give the shared revision cache `Runnable::run`, matching the dictionary and verdict
  caches, and publish the writer's already-computed revision metadata with
  `CompletableFuture.completedFuture`. All resource views, both persistent backends, misses and
  synchronous consumers inherit the correction. The writer computes only an offset, a timestamp
  conversion and a page hash from locals, with no I/O or lock acquisition; completing inline removes
  its common-pool dependency, one task object per published entry, and the first reader's scheduling
  handoff. Maintenance also runs on the caller, the existing sibling-cache trade-off. The cache
  executor alone was insufficient: the writer-supplied future independently used the common pool.
  Ordinary blocking replacement tests use their own executor. The timeout extension
  flushes both streams and halts after its dump, bypassing potentially blocked shutdown hooks.
- Regression test: `ResourceReplacementForkedJvmTest` exercises actual common-pool replacement
  callers at parallelism 1 and 2 with a 64 MiB allocator, along with
  `failedRestorationRefusesAccessUntilReopen` and all four live publication-failure cases.
  `TimeoutThreadDumpExtensionTest` forks a child that holds a monitor and a ReentrantLock, ignores
  interrupts and registers a blocking shutdown hook; its oracle is exit status 1 and the full,
  flushed live dump. A successful child exits normally without a dump.
- Publication contract: the progress regression alone permits dropping the cache entry and
  reloading metadata later, so it does not protect the warm path's retained metadata.
  `FileChannelWriterRevisionPublicationTest` checks the supplied public cache immediately after
  each of two revision writes, then reads both actual pages back. Supplied timestamps and messages,
  and the format's first data offset, are the independent oracle; real reads validate the cached
  offsets and page hashes. All three profiles (growing, preallocated synchronous records,
  preallocated lazy records) pass (`build/ci-round15-publication-test.log`). Normal test-name
  matching includes this suite in changed-line PIT, without adding the forked suite to that lane.
- Local evidence: the before-fix forked suite failed at pool sizes 1 and 2, with captured dumps in
  `build/ci-starvation-pool1-before.txt` and `build/ci-starvation-pool2-before.txt`. The same two
  cases still fail after setting the cache executor (`build/ci-regressions-executor-fixed.log`).
  The independent timeout regression passes after adding halt and flushing both streams
  (`build/ci-timeout-restoration-before.log`). At pool sizes 1 and 2 with a 64 MiB allocator, the
  existing failed-restoration test and all four publication-failure cases also pass
  (`build/ci-timeout-restoration-pool2.log` for size 2). The reported missing
  restoration exception has not been reproduced locally; no expectation or product change was made.
- Writer-publication counterfactual at `af399936`: the unchanged forked regression failed both
  pool sizes before the writer correction (`build/ci-round15-before-fix.log`, exit 1), then passed
  both after it (`build/ci-round15-pinned-pool.log`, exit 0). Each child checks all six scenarios;
  both use a 64 MiB allocator. The before/after JUnit reports are saved under
  `build/ci-round15-evidence/`. All Gradle verification and PIT execution commands ran through the absolute
  `/home/johannes/IdeaProjects/firstmate/data/tools/heavy.sh` wrapper.
- Writer-publication validation: `:sirix-core:test --tests io.sirix.access.ResourceReplacementTest`
  passed all 136 cases (`build/ci-round15-replacement.log`), and `classes testClasses spotlessCheck`
  passed (`build/ci-round15-build.log`), both with `--max-workers=2`. Every command in the
  verification guide's Work budgets block passed: query (331 tests, nine skipped), core (393 tests,
  eight skipped), and MCP (three tests). Logs are `build/ci-round15-query-budgets.log`,
  `build/ci-round15-core-budgets.log` and `build/ci-round15-mcp-budgets.log`; the isolated allocation
  prerequisites also passed. No budget or timeout bound was widened.
- Changed-line PIT closure: all 37 changed production sources were selected, including the
  uncommitted writer correction. The latest complete core report accounts for 205 mutants
  (204 killed, one gate-release timeout); query accounts for 227 (all killed); REST accounts for
  105 (71 killed, four timeouts, 30 existing reviewed equivalents). No mutant is uncovered.
  The new publication test kills deletion of `AsyncCache.put`, the sole survivor of the first core
  run. Its final report is `build/ci-round15-core-final/sirix-core/report/mutations.xml`; query and
  REST reports are under `build/ci-round15-pit/`. The official disposition check with those three
  complete reports and their censuses exits zero (`build/ci-round15-dispositions.log`), with no
  disposition edits. `build/ci-round15-evidence/final-verdict.json` records the aggregate verdict,
  source hashes and report provenance: the original full wrapper failed for the superseded writer
  survivor, and the core-only wrapper lacked REST disposition witnesses until combined checking.
- Broader local check: the required `:sirix-core:test --tests io.sirix.access.ResourceReplacementTest`
  command passed all 136 cases and its allocation/storage prerequisites through the absolute
  `heavy.sh` wrapper (`build/ci-resource-replacement.log`) before the writer correction.
- Build check: `heavy.sh ./gradlew --max-workers=2 classes testClasses spotlessCheck` passed
  (`build/ci-root-fix-build.log`) before the writer correction. The macOS check remains unresolved;
  this local correction does not substitute for that CI lane.
- CI classification: run 46767746893's Compile and package job failed resolving buildscript
  dependencies before compiling source. No dependency, CI or workflow workaround or hosted rerun
  was made for that external failure. Commit, push and fresh hosted checks belong to the outer
  executor; the macOS check remains unresolved.
- Mutation-lane placement: the forked replacement suite runs in ordinary CI and has no changed-line
  PIT association. Child JVMs load unmutated classes, so running them per parent mutant adds cost
  without testing that mutant. The before/after executor counterfactual is checked separately.
- Lesson: synchronous cache views must never depend on the common pool; ordinary tests must not
  run blocking product calls on it either. See [the lesson fragment](../lessons.d/replacement-common-pool.md),
  collected into [LESSONS.md](../LESSONS.md).
