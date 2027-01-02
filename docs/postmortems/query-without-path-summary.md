# Bug: without a path summary a path through an array fails

- Fix / issue: case 24 of the [loss search](../../LOSS-SEARCH.md); QRY-940, "No path summary".
- Symptom: `jn:doc('db','r').a[1].b`, `jn:doc('db','r')[].c` and every update of such a place end with "Node couldn't be fetched
  from persistent storage!".
- What is lost: nothing. Nobody can read or change these places by a query.
- Trigger: a store made with `buildPathSummary(false)`, and a path with a name or a position after the first step.
- Root cause: `AbstractJsonPathWalker.isLastStepUnknown` opens the path summary of the resource to see whether the last name
  occurs at all, without asking whether there is one.
- Repair: without a path summary the answer is "not known to be missing", and the scan decides.
- Other places: the vectorized executor, the lookup of fields and the descendant steps ask for the setting before. The
  statistics of the optimizer open the summary and take a failure as "unknown".
- How it was found: a random history of updating queries (`UpdateQuerySearch`, seed 20).
- Since when: main opens the summary in the same class, without asking either; not run there.
- Why tests missed it: the tests without a path summary used a path with one step.
- Cost: one read of a field while a query is compiled.
- Stored bytes: unchanged.
- Regression test: `PathSummaryOffTest`, paths and updates with and without a path summary. Five of them fail without the repair.
- Lesson: a setting that takes a structure away is tested with the whole set of queries
  ([lesson](../LESSONS.md), fragment `query-without-path-summary`).
