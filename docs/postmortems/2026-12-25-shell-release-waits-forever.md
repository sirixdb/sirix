# Bug: one read that does not end keeps a failed shell query from returning

- Fix / issue: [#1636](https://github.com/sirixdb/sirix/issues/1636); specified as
  [QRY-806](../../spec/QRY-query-execution.md#qry-806--the-release-of-a-failed-query-waits-a-bounded-time)
- Symptom: a query fails in `sirix-shell` while one of its look-ahead reads hangs, for example in
  storage that does not answer. The error is not reported, the prompt does not come back, and nothing
  says why. Only ending the process helps.
- Trigger: `for $v at $i in jn:all-times(jn:doc('db','r')) return 1 idiv (2 - $i)` over a resource with
  six revisions, where opening revision 6 does not return.
- Root cause: two waits for the same read, one after the other. The failing pipeline closes the
  look-ahead axis, and `RevisionPrefetcher.close` waits up to 30 seconds for the reads in flight. Then
  `ReadTransactionScope.release` waited for every running task with
  `finishedTasks.acquireUninterruptibly(running)`, which has no limit. The wait is there for a reason:
  a reader must not be closed under a task that reads through it. The code knew only one way to keep
  that rule, which was to wait until it could close, and the scope counted its tasks without knowing
  what they were, so it could not have named one either. The end of the shell had the same choice and
  closed the stores.
- Why tests missed it: every test of the release let its task go on. None asked what happens when a
  task does not end, and the wait was specified (QRY-802) without a bound.
- Regression test: `StalledTaskReleaseTest` runs the interactive shell and holds one read of the
  look-ahead axis back. Before the fix the shell did not return within 60 seconds; after it the prompt
  returns, the read is named, and once it goes on it still finds every reader open.
  `ReadTransactionScopeTest` and `ReadTransactionScopePropertyTest` cover the scope itself.
- Lesson: a wait that protects a resource needs an answer for the case that it does not end. Hand the
  duty to the one waited for: the last task to end closes what the release had to leave. Bounding one
  wait is not enough when another one for the same thing comes before it; look for all of them. The
  permanent destination is [LESSONS.md](../LESSONS.md).
