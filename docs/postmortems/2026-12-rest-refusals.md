# Bug: requests the REST server could not read or serve were answered as something else

- Fix / issue: found while the interface was reviewed for 1.0; REST-203, REST-207, REST-223, REST-227 to
  REST-229 and JAPI-313.
- Symptom: a read with two revision selectors, or half of a range, answered 200 with one of the
  revisions. A body that cannot be parsed answered 500. An unsupported `Content-Type` answered 404, and
  an `Accept` for the other format 500. A JSON update stored the text `nope` as a string, and a
  `PUT` of `[1] [2]` stored both values as one document, which is read back as `[1],[2]`. `DELETE` of a
  node dropped `commitMessage` and `commitTimestamp`. A windowed query dropped the plan it was asked
  for. A serializer given a node the revision does not hold wrote the whole document.
- Trigger: `GET /db/res?revision=1&start-revision=1&end-revision=2`; `PUT /db/new` with `[1,`; `PUT /db/new` with
  `Content-Type: text/csv`; `GET` of a JSON resource with `Accept: application/xml`;
  `POST /db/res?nodeId=1&insert=asFirstChild` with `nope`; `JsonSerializer.newBuilder(session, out, 2).startNodeKey(k)`
  for a `k` removed in revision 2.
- Root cause: each place knew the case and passed over it. The selector chain took the first match
  and never asked whether there was a second. The parsers' exceptions belong to no class the failure
  handler maps, and the handlers did not say that what failed was the request's body. The route table
  matches on the media type, so a mismatch fell through to the handler for unknown paths. The text
  reader for JSON is lenient by default, and the streaming parser of `PUT` reads a sequence of values. The result of `moveTo` was not read, and a failed move leaves
  the cursor at the document root.
- Why tests missed it: the tests of HEAD used GET as their oracle, so both could be wrong together, and
  the schema conformance suite recorded the 500 and 404 answers as documented ones. No test sent one
  malformed input to every route that reads it.
- Regression test: `RefusalStatusHttpTest` (one live request per case, with the history of every resource and
  the list of databases compared before and after), `SmallFaultsHttpTest` and
  `AbsentNodeSerializationTest`; `./gradlew :sirix-rest-api:offlineTest --tests '*RefusalStatusHttpTest*' --tests '*SmallFaultsHttpTest*'`
  and `./gradlew :sirix-core:test --tests '*AbsentNodeSerializationTest*'`.
- Lesson: an input that is not used is refused, and a schema that documents a 500 for a client's fault
  documents a bug. Recorded in [LESSONS.md](../LESSONS.md) through its
  [fragment](../lessons.d/exact-refusals.md).
