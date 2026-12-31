# Bug: two index roots were read from the file in every query

- Fix / issue: on the branch of the row form before its merge; `main` has the fault too.
- Symptom: Supply History 1 Q6, asked again with everything in memory, read 93 pages on `main` and 120 with the joined format, and took 9 to 10 % more instructions than `main`. No answer was wrong.
- Trigger: a query over several revisions that temporal aggregates answer. Each revision has roots of its own.
- Root cause: the page cache takes an index root only under a key that names the revision, because one instance for two revisions would show one of them the tree of the other. A root that is
  asked for without the revision is therefore read each time. `getTemporalAggregateIndexPage` and `getChangeLogIndexPage` were the two newest of ten such methods and the only ones that asked in that way. The inner pages hang on the
  references of the root, so they were read again too. Smaller leaves gave the trees a second level and made more of them.
- Why tests missed it: the budget test for the roots asks for valid-time roots alone, and `IndexRootPageCacheTest` states the rule of the cache and not who follows it. The work budgets of the aggregates count
  chunks and rows, not pages.
- Regression test: `TemporalAggregateCatchUpWorkBudgetTest.repeatedHistoricalPointsReadNoPage`, all versioning types: the second pass over 64 revisions loads no root and reads no page. With the fault it loads 64.
  `./gradlew :sirix-query:test --tests "*TemporalAggregateCatchUpWorkBudgetTest"`
- Lesson: a cache that refuses something without a word needs a budget for the second run of each kind that it is there for ([lesson](../lessons.d/a-cache-that-refuses-without-a-word.md)).
