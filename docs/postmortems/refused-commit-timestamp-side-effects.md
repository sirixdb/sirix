# Bug: a refused commit timestamp still changed the store

- Fix / issue: no issue of its own; found while [REST-223](../../spec/REST-api.md#rest-223--commit-metadata-of-an-update)
  was checked on every route that takes `commitTimestamp`.
- Symptom: an updating JSON query with a `commitTimestamp` in the future, or on a resource not configured
  for custom commit timestamps, answered 500 and yet published its changes, at the server's clock and
  without the message. `PUT` with a future or malformed `commitTimestamp` answered an error and left the
  database it had just created behind.
- Trigger: `delete json jn:doc('db','r')[1]` with `commitTimestamp=2999-01-01T00:00:00Z`; for `PUT`, the
  same parameter on a database that does not exist.
- Root cause: the timestamp was examined last. The query context applied the updates and then committed;
  the engine refused the timestamp, the writer stayed open with the changes staged, and closing the JSON
  store commits what an open writer holds. `PUT` created the database before it read the parameter.
- Follow-up root cause: validating only pending updates missed eager `jn:store` and `xn:store` effects, and skipped queries without pending updates entirely. REST now shares the update/PUT timestamp validator before evaluation on every query route, including reads. `QueryTimestampAdmissionTest` checks 400, absent databases/resources and unchanged target histories for JSON/XML store calls alone and beside updates, with GET and both POST representations on server and resource routes. Valid past timestamps still permit reads and stores.
- Remaining configuration case: whether an updated resource accepts custom timestamps is known after evaluation. Its pending updates are refused, but a resource a store function already committed in that query remains committed.
- Fix: `SirixQueryContext.applyUpdates` refuses a timestamp the automatic commit could not record before it
  opens a writer, and `PUT` reads the parameter before it touches the storage.
- Not fixed: the JSON store still commits staged changes on close when an automatic commit fails for
  another reason, such as an I/O error. The server no longer does since
  [REST-230](../../spec/REST-api.md#rest-230--a-query-request-that-fails-saves-nothing).
- Why tests missed it: tests of a refused timestamp looked at the status of the update route. None asked
  what a refused query or `PUT` left behind, and none closed the store before reading the history.
- Regression test: `QueryCommitTimestampTest` reads the history after the stores are closed, and
  `RestMethodParityTest` sends the refused timestamps through both query routes and `PUT`. All failed
  before the fix and pass after. Run with
  `./gradlew :sirix-query:test --tests '*QueryCommitTimestampTest'` and
  `./gradlew :sirix-rest-api:offlineTest --tests '*RestMethodParityTest'`.
- Lesson: validate what a commit needs before evaluation can commit side effects, and test a refusal by what the
  store holds after it is reopened ([LESSONS](../LESSONS.md)).
