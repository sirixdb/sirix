# Bug: HEAD ignored the revision range that GET serves

- Fix / issue: [#1659](https://github.com/sirixdb/sirix/issues/1659).
- Symptom: `HEAD /{database}/{resource}?start-revision=2&end-revision=2` on a resource with four
  revisions answered the token of revision 4, while the same GET answered the token of revision 2.
  For `start-revision=2&end-revision=3` GET sends no `ETag` and HEAD sent the one of revision 4. The
  timestamp pair behaved the same way, and a range GET refuses with 400 got a 200 and a token. A
  client that takes its `If-Match` value from HEAD then holds a precondition for a revision it did
  not ask about: a write based on revision 2 passes although revisions 3 and 4 changed the target.
- Trigger: a HEAD with `start-revision` and `end-revision`, or with both timestamp forms, whose GET
  serves anything but the most recent revision. JSON and XML. A HEAD with a `query` was affected in
  the same way: GET sends no token for a query result, HEAD sent one.
- Root cause: each handler read the request parameters itself. GET read six revision selectors, HEAD
  read two of them and passed those to the shared resolver, so an unknown selector was not refused
  but silently replaced by the default, the most recent revision. REST-205 asks for the token of the
  revision served, and nothing tied "served" in HEAD to what GET serves.
- Found on the way: a timestamp in none of the supported forms answered 500 on both methods, because
  the parser let `DateTimeParseException` escape. It is now a 400, as REST-203 asks of a malformed
  selection. The parser also reads `commitTimestamp`, so that is a 400 on every route that takes it.
- Why tests missed it: HEAD was tested only with the selectors its handler read. No test sent one
  request to both methods and compared the answers.
- Regression test: `RestMethodParityTest` sends each selection to GET and HEAD, for JSON and XML, and
  compares status and token with the values the requirement gives; `HeadGetSelectionProperty` sends
  random combinations with GET as the oracle; the schema check requires HEAD to declare every revision
  selector GET declares. All failed before the fix, the first row with
  `?start-revision=1&end-revision=1 HEAD -> 200 "….4"` instead of `"….1"`, and pass after. Run with
  `./gradlew :sirix-rest-api:offlineTest --tests '*RestMethodParityTest' --tests '*HeadGetSelectionProperty'`.
- Lesson: read the parameters two operations must agree on in one function, and test the operations
  against each other ([LESSONS](../LESSONS.md)).
