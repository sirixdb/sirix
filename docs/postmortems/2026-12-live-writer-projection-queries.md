# Bug: queries over a live writer failed beside a projection

- Fix / issue: TXN-914, queries over an uncommitted revision.
- Symptom: an executor over an open write transaction failed queries that the document answers.
  Every count, sum, minimum and group-by with a comparison ended in `BIDY0300`, also over plain
  scalars. So did a sum, minimum, maximum or distinct count over a column that held an array, an
  object or another value that the projection does not represent, where the document reports
  `FOTY0012` or answers. A source below a name (`$doc.recs[]`) ended in `Revision must not be bigger
  than 2!`. Separately, the first check of the root failed with `Transaction is already closed!` when a
  timed commit was replacing the storage engine. No wrong value was seen on this branch in the
  histories tried. On main, before the array checks, sums and extremes over a field with arrays did
  return values.
- Trigger: `[{"a":1}]` with a projection over `a`; open a writer, insert `{"a":[1]}`, do not commit, and
  run `sum(for $r in $doc[] return $r.a)` or `count(for $r in $doc[] where $r.a eq 1 return $r)`
  through `new SirixVectorizedExecutor(writer, 1)`. For the second fault, a writer with a commit delay
  and a first query while `reInstantiate` stands between its old and its new engine.
- Root cause: three assumptions that hold for a committed revision only.
  1. A miss on a live writer was reported as `null`, in the belief that the caller goes on with the
     document. The callers take `null` for a failure of the executor, and for the group count as an empty
     result. Only a refused predicate, or a refusal by exception, leads to the document.
  2. The gate accepted every comparison on an uncommitted revision, because nothing could be proven
     about it. What cannot be proven has to be declined.
  3. The presence of a named source was asked of the path summary of a revision that did not exist yet.
  The root check moved the writer's cursor without the transaction's lock. A timed commit runs under
  that lock on a thread of its own and closes the engine below the cursor. It counts no mutation, so an
  answer read in between could have been kept as well.
- Why tests missed it: the tests of a live writer called the executor directly and asserted the `null`.
  None ran a query through the compiler and compared it with the document, and none had a second thread.
- Regression test: `LiveWriterArrayFieldRegressionTest` (fixed histories) and
  `LiveWriterArrayFieldPropertyTest` (random histories with inserts, removals, rollbacks, commits
  and reverts, every answer against the interpreter over the same
  transaction) and `TimedCommitRootCheckTest` (the timed commit held between its engines). Before the
  repair every test of the property class failed, and the root check failed or finished in the middle of
  the commit. After it all pass; the scalar-edit case also asserts that plain sums and groups are still served by the projection.
  `./gradlew :sirix-query:test --tests '*LiveWriterArrayFieldRegressionTest' --tests '*LiveWriterArrayFieldPropertyTest' --tests '*TimedCommitRootCheckTest'`
- Lesson: see [`docs/LESSONS.md`](../LESSONS.md), added through `docs/lessons.d/live-writer-projection-queries.md`.

## The other checks on a live writer

The two field checks (arrays and nulls below a compared field) and the presence of a named source read
the path summary of a revision through a transaction of their own. They never moved the writer's
cursor, so the timed commit cannot meet them. They had the opposite fault, a revision that is not there,
and a live writer no longer asks them.
