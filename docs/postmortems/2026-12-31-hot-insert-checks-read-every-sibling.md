# Bug: the checks of a HOT insert read every sibling of its route

- Fix / issue: pull request 1740; [FMT-311](../../spec/FMT-disk-format.md#fmt-311--what-a-hot-insert-checks-before-its-pages-enter-the-transaction-log).
- Symptom: a commit of one record into a store of 1,500 records with temporal aggregates took 3.94 ms
  for the publication of its aggregates where `main` took 2.99 ms, in the compiled state after 600
  commits (+25.6 %, 10 accepted pairs). At 20,000 records the same publication was 12 % faster than
  on `main`. The pages read from the store by one publication grew with the number of publications
  before it: 58, 94 and 166 after 200, 800 and 2,000. Nothing was wrong in any answer.
- Trigger: an insert which makes a node (a split leaf, a new branch) in a tree whose pages are not
  in memory. Every publication opens a writer of its own, so that is every such insert. The format
  of the branch limits a leaf of the aggregate tree to 4,128 bytes, which makes such inserts about
  as many as records and gives the nodes many leaves; on `main` a leaf has 65,536 bytes and the same
  checks cost little.
- Root cause: three places read pages for which the insert had no use. After the pages of an insert
  had entered the transaction log, `validatePublishedStructuralPath` ran the writer's node check on
  every node from the root to the key, and that check resolved every child of the node, and for a
  child node the first and last leaf below it, to compare each with the child in front. The check
  of the published part did the same for every page below it, up to 32 leaves. And
  `ensurePathChildrenLoaded` resolved every child of every node of the route before an integration,
  because the primitives took the height of a new node from the pages of all its children. The
  work of an insert of one key therefore followed the number of children of the nodes on its route
  (up to 32 for each level) and not the height of the tree. The children were not changed by the
  insert and had been judged by the insert which put them there.
- Why tests missed it: the checks were written as defence in depth and judged by what they find. No
  test counted the pages one insert reads from the store in a tree it did not build in the same
  transaction; the HOT tests build and check a tree in one transaction, where every page is in the
  log. The timing of 29 December ran 60 commits for each process, in which the tree has few leaves.
- Regression test: `TemporalAggregatePublicationWorkBudgetTest` (pages read by 20 publications after
  200, 800 and 2,000 others; before the repair it fails with "20 publications read 1879 pages, against
  1152", after it 51, 51 and 65 for each publication; with the leaves of five chunks which the
  aggregate trees have since the same day (FMT-604) it fails before the repair with "20 publications
  read 1234 pages, against 863 and 10 more for each", and reads 43, 47 and 50 after it). `HOTInsertConservationTest` puts the damage in
  by hand which the old checks found and the new ones have to find without reading every child (a
  child whose partial key proves nothing is read, and no other): a
  made child in the wrong branch and in the wrong order, a lost key, two untouched children swapped,
  one dropped, one doubled, a wrong partial key of an unread child. `HOTExhaustiveStructuralChecksTest`
  proves that the property, stress and power-loss tests still run the checks which read everything.
  `./gradlew :sirix-core:test --tests 'io.sirix.budget.TemporalAggregatePublicationWorkBudgetTest'
  --tests 'io.sirix.index.hot.HOTInsertConservationTest'
  --tests 'io.sirix.index.hot.HOTExhaustiveStructuralChecksTest'`.
- Lesson: a check which runs after every operation reads what the operation changed, and proves the rest
  kept in memory; the row is in [LESSONS.md](../LESSONS.md) (fragment `docs/lessons.d/hot-insert-checks-read-every-sibling.md`).
