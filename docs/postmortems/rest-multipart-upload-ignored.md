# Bug: the multipart bulk-creation route created the database and ignored every uploaded file

- Fix / issue: this pull request; found while writing the descendant-count REST conformance tests
  (#1526), which had to mark REST-216's multipart creation case planned because of it.
- Symptom: `POST /{database}` with a `multipart/form-data` body answered **201** and created the
  database, but imported **no** resource. Every uploaded file stayed in Vert.x's `file-uploads`
  directory, so a server accumulated the bodies of all bulk uploads it had silently dropped. The
  bundled OpenAPI document — the normative baseline of REST-101 — states for this operation that
  "each file becomes a resource named after its filename" and that 201 means "All resources
  created". A request without a usable part (only form attributes, or a part of an unsupported
  content type) was worse than wrong: nothing ended the response, so the client waited until its
  own idle timeout.
- Trigger: any multipart request to `POST /{database}`, with one JSON or XML part. Minimal
  reproduction over the real route: `MultipartResourceUploadTest.everyUploadedFileBecomesItsOwnResource`
  uploads two files and reads the database back through a fresh handle.
- Root cause: `AbstractCreateHandler.handle` decides what to do from the *path parameters* of the
  route, and `POST /{database}` has no `resource` parameter. Its first branch —
  "`resource == null` means a database-only route" — therefore matched every multipart request,
  created the database, wrote 201 and returned, never looking at `ctx.fileUploads()`. The broken
  invariant is that one handler inferred the request's intent from the absence of a path parameter
  while two routes shared it, one of which carries its payload somewhere else entirely. The
  ordering dates from the refactor that extracted the shared handler (0da84fc2a, PR #600,
  2023-03-29): before it, `JsonCreate.handle` tested its `createMultipleResources` flag *before*
  the `resource == null` branch and imported the uploads (3fce52c2a). #600 put the database-only
  branch first and the flag's branch after it, making the flag's branch dead; #1476 then removed
  that dead branch, leaving the route with no import path at all.
- Why tests missed it: the only test of the route,
  `PutResourceLifecycleTest.databaseCreationAndUploadDispatchPreserveExistingHistory`, asserts the
  201 and that an *existing* resource survives the dispatch — both of which the broken handler
  satisfies, because it does nothing. No test asked for the uploaded files afterwards, and no test
  looked at the upload directory, so the two observable traces of the defect — missing resources and
  retained upload files — were outside every oracle. The unreachable branch was even *documented*
  as unreachable in a source comment of `AbstractCreateHandler` (removed with the branch in #1476),
  which shows the gap was a missing assertion, not a missing insight.
- Regression test: `bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/MultipartResourceUploadTest.kt`,
  plus `RestHashKindParameterConformanceTest.supportedKindIsPersisted`, whose `POST /{database}` cases
  PR #1526 had to mark planned for exactly this reason and which now runs unconditionally.
  Command: `./gradlew :sirix-rest-api:offlineTest --tests 'io.sirix.rest.crud.MultipartResourceUploadTest'
  --tests 'io.sirix.rest.crud.RestHashKindParameterConformanceTest'`. On the branch point all
  **14** cases of the new suite fail — missing resources, 201 where a 400 is required, uploads left
  behind, and a closed connection where the unusable-part cases expect an answer — and
  `supportedKindIsPersisted` cannot run. After the fix the 14 cases pass and
  `supportedKindIsPersisted` runs its 12 creation cases (both routes, both data models, omitted /
  NONE / ROLLING) green.
- Lesson: a handler shared by several routes must be told which operation it is serving instead of
  inferring it from an absent path parameter, and a creation route needs an oracle that reads the
  created resources back — a success status proves nothing about a route whose failure mode is doing
  nothing. See [LESSONS.md](../LESSONS.md)
  (fragment convention: [changelog.d/README.md](../../changelog.d/README.md)).
