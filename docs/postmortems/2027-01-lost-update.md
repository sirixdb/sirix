# Bug: a change that was reported as saved was missing from the newest revision

- Fix / issue: no issue of its own; found beside
  [REST-230](../../spec/REST-api.md#rest-230--a-query-request-that-fails-saves-nothing), closed by
  [QRY-811](../../spec/QRY-query-execution.md#qry-811--an-update-never-drops-a-revision-it-has-not-seen),
  [QRY-812](../../spec/QRY-query-execution.md#qry-812--the-automatic-commit-saves-every-resource-a-query-changed)
  and [REST-228](../../spec/REST-api.md#rest-228--a-successful-change-is-in-the-newest-revision).
- Symptom: two writers changed one resource at the same time, both were told that their change was saved,
  and the newest revision held only one of them. The other stayed readable in the history. Over the
  server 237 of 240 overlapping rounds lost a change.
- Trigger: an updating query, an index function or `sdb:commit` on a revision that another writer had
  overtaken since the query read it. Two sequential cases did the same: several changes of one named JSON
  revision, and an update after a commit made through the caller's own writer.
- Where: in the query engine. Embedded callers and the command line lost updates like the server.
- Root cause: one comparison stood for two questions. Returning the resource to an older revision before
  a change is right when the query *names* that revision. The code asked instead whether the revision of
  the item was older than the newest one. That is also true for a query that wanted the newest revision
  and was overtaken, and nothing recorded which of the two had been asked for. The comparison was repeated
  in about a dozen places.
- Fix: a reader says whether its revision was asked for, set where the query's selection is known, and a
  writer says which revision its content starts from. One helper, `WriterAdmission`, takes every writer. A
  change of a named revision starts from it, once. Any other change is applied only while its revision is
  the newest when the writer is taken, and is refused with `sdb:SIRIXDBF0008` otherwise. A reader of
  unknown origin counts as one that wanted the newest revision, so a forgotten mark is a refusal and never
  a loss. The server evaluates a refused request again and takes the writers before the third attempt.
  The random concurrent test showed that a request refused at the first of two resources did not hold
  the second one's writer in that attempt and could be answered 409 without having saved anything. A
  refused change now names every resource it writes to.
- Found while proving it, same loss by another way, fixed with it:
  - A query that selects a resource twice computed a value on one revision and wrote it into the next. The
    evaluation now keeps the oldest revision it has read of each resource.
  - The automatic commit told the writers of two JSON resources apart by a number that is unique within
    one resource only. With equal numbers it skipped the second. An embedded caller lost the change when
    the session closed; the server saved it while closing the store, without message and timestamp.
- Not covered, recorded in QRY-811: what a query reads from *other* resources than the one it changes, and
  one request over several resources, whose commits come one after the other.
- Why tests missed it: every test of concurrent writers used the Java API, which begins the writer first
  and reads through it. The tests of the query engine ran one query at a time, and some pinned the return
  to an older revision without saying whether the query had named it. Tests over two resources gave them
  different histories, so the numbers differed.
- Regression test: `StaleUpdateTest` lets another caller commit between the evaluation and the writer, for
  every updating expression, index function and way to read a value. `OverlappingUpdateHttpTest` does it on
  every route, with a power failure at every barrier between the two commits. `OverlappingUpdateProperty`
  sends random rounds of concurrent requests over three resources and accepts only answers that the
  history explains. Run with `./gradlew :sirix-query:test --tests '*StaleUpdateTest' --tests
  '*AutomaticCommitTest'` and `./gradlew :sirix-rest-api:offlineTest --tests '*OverlappingUpdate*'`.
- Lesson: record what was asked for where it is asked; it cannot be read off the result afterwards
  ([LESSONS](../LESSONS.md)).
