# Bug: requests the REST server could not read or serve were answered as something else

- Fix / issue: found while the interface was reviewed for 1.0; REST-203, REST-207, REST-223, REST-228 to
  REST-231 and JAPI-320.
- Symptom: a read with two revision selectors, or half of a range, answered 200 with one of the
  revisions. A body that cannot be parsed answered 500. An unsupported `Content-Type` answered 404, and
  an `Accept` for the other format 500. A JSON update stored the text `nope` as a string, and a
  `PUT` of `[1] [2]` stored both values as one document, which is read back as `[1],[2]`. `DELETE` of a
  node dropped `commitMessage` and `commitTimestamp`. A windowed query dropped the plan it was asked
  for. A serializer given a node the revision does not hold wrote the whole document.
  `prettyPrint=false` indented the answer, and `?plan` without a value left the plan out.
- Trigger: `GET /db/res?revision=1&start-revision=1&end-revision=2`; `PUT /db/new` with `[1,`; `PUT /db/new` with
  `Content-Type: text/csv`; `GET` of a JSON resource with `Accept: application/xml`;
  `POST /db/res?nodeId=1&insert=asFirstChild` with `nope`; `JsonSerializer.newBuilder(session, out, 2).startNodeKey(k)`
  for a `k` removed in revision 2.
- Root cause: each place knew the case and passed over it. The selector chain took the first match
  and never asked whether there was a second. The parsers' exceptions belong to no class the failure
  handler maps, and the handlers did not say that what failed was the request's body. The route table
  matches on the media type, so a mismatch fell through to the handler for unknown paths. The text
  reader for JSON is lenient by default, and the streaming parser of `PUT` reads a sequence of values. The result of `moveTo` was not read, and a failed move leaves
  the cursor at the document root. Each handler read its switches by itself: some asked only whether
  `prettyPrint` was there, the others used Kotlin's `toBoolean`, for which every text but `true` is false.
- Why tests missed it: the tests of HEAD used GET as their oracle, so both could be wrong together, and
  the schema conformance suite recorded the 500 and 404 answers as documented ones. No test sent one
  malformed input to every route that reads it. One test even sent `prettyPrint=anything` and expected 200.
- Regression test: `RefusalStatusHttpTest` (one live request per case, with the history of every resource and
  the list of databases compared before and after), `SmallFaultsHttpTest`,
  `SwitchParameterHttpTest` (every switch the schema declares, on every route that declares it) and
  `AbsentNodeSerializationTest`; `./gradlew :sirix-rest-api:offlineTest --tests '*RefusalStatusHttpTest*' --tests '*SmallFaultsHttpTest*' --tests '*SwitchParameterHttpTest*'`
  and `./gradlew :sirix-core:test --tests '*AbsentNodeSerializationTest*'`.
- A fault of the first repair: a refused `PUT` closed the import's queue but left a parser that
  back-pressure had paused as it was. Vert.x lets the request flow again after the answer, and the paused
  parser stops it at the next buffer, so a client that writes its whole body before it reads waited for
  ever. Whether the parser was paused at that moment depended on timing: the live test passed, and hung in
  one later run. The call that resumes the parser had been taken out because no test missed it.
  `ShredderBackPressureTest` now fixes the order of events. Removing a call because its removal survives the
  tests needs a proof, as an equivalent mutant does.
- Lesson: an input that is not used is refused, and a schema that documents a 500 for a client's fault
  documents a bug. Recorded in [LESSONS.md](../LESSONS.md) through its
  [fragment](../lessons.d/exact-refusals.md).

## Integration review

- Symptom and trigger: a JSON object with a Java comment in a query, revert, token or logout body
  reached the handler. A JSON upload to an XML database, or an XML upload to a JSON database, answered
  500 instead of 415. A path-summary request for an absent database or resource answered 500 instead
  of 404.
- Root cause: Vert.x enables comments in its default JSON object decoder. Multipart creation opened
  the target database directly, bypassing the format-refusal helper used for PUT. The path-summary
  reader similarly bypassed the missing-database and missing-resource helpers used by history.
- Why tests missed it: the unreadable-body cases used truncated JSON, two values and other syntax
  errors already refused by Vert.x. Multipart cases covered mixed part types and invalid documents
  within a database's own format. The path-summary 404 was deferred with the typed-response work.
- Regression tests: `RefusalStatusHttpTest.aCommentInAnOtherwiseValidJsonObjectBodyIsRefused` and
  `anAbsentDatabaseOrResourceIsNotFound`, `MultipartResourceUploadTest.anUploadInTheOtherDatabaseFormatIsRefused`,
  and the path-summary 404 case of `RestOpenApiConformance`.
- Lesson: every body reader must enforce the same syntax, and equivalent operations must share the
  database and resource opening rules. Test both outcomes of a format reversal and the existing
  and absent resource names. Refusal conformance can be activated separately from a deferred response shape.
- The Docker-backed `SirixVerticleJsonTest.testPost` still expected bare text (`foobar` and `test`)
  to be accepted as JSON strings. REST-231 requires quoted JSON strings; the fixture now sends them,
  retaining the insertion-point, token and stored-document assertions. `RefusalStatusHttpTest`
  independently checks that bare text is refused without publishing a revision.

## Selected review corrections

- Symptom: complete revision ranges on resource queries were ignored, and logout accepted a
  wrapper and token aliases instead of requiring the issued token object.
- Root cause: query context selection reused range completeness validation without rejecting
  ranges; token extraction normalized multiple formats that the 1.0 contract does not need.
- Why tests missed it: refusal tests covered conflicting and incomplete selections, while complete
  query ranges had an explicit compatibility exception. Logout tests required the extra forms.
  The resource-read schema test searched rendered map text instead of parameter declarations.
- Regression: `RefusalStatusHttpTest.aQueryRefusesEveryRangeSelectorOnGetAndHead` covers each range
  field and complete ranges on JSON/XML GET and HEAD, checking 400, no ETag and unchanged histories.
  `SmallFaultsHttpTest.theIssuedPrincipalLogsOutWithoutAuthentication` accepts the issued object
  and refuses wrappers and aliases. `RestOpenApiConformance` checks both token revocations.
  `DiffReadRequestTest` checks resolved parameter locations and names against REST-312.
- Lesson: validate whether a selector applies before resolving it; before a format freeze, require
  the one issued representation. Declarative contract tests inspect semantic declarations.
