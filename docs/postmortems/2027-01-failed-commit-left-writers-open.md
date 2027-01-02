# Bug: a failed automatic commit left the other writers open and did not say what it had saved

- Fix / issue: [QRY-816](../../spec/QRY-query-execution.md#qry-816--a-failed-automatic-commit-leaves-no-writer-and-says-what-it-saved), reported as open when QRY-812 was repaired
- Symptom: a query changed several resources, and the commit of a later one failed. The resources before it
  were saved, and the error did not say so. The writers of the failed one and of the ones after it stayed open
  on the sessions of the caller with the changes of the query: whoever wrote to such a resource next through
  the same session saved them, and a writer through another session waited and gave up.
- Trigger: an embedded caller, an updating query over two or more resources under the automatic commit
  strategy, and a commit that fails, for example because the disk is full or a hook refuses it. The server was
  not affected since REST-230: it rolls back every writer of a request that fails.
- Root cause: the release of the writers covered the application of the updates and ended before the commits.
  The commits were a plain loop over the writers, so the first failure left the loop with nobody in charge of
  the rest.
- Why tests missed it: the tests of a failed update let the application fail. None let a commit fail after
  another one had succeeded, and none asked which sessions still held a writer.
- Regression test: `FailedAutomaticCommitTest` lets the storage fail at every barrier of the commits of five
  resources (all 5 cases failed before, all pass).
- Lesson: see [the lesson](../lessons.d/failed-commit-left-writers-open.md).
