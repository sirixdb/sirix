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

## Review corrections: document completeness and creation failure

- Symptom / trigger: multipart imports of `{"kept":1} {"lost":2}` or `<kept/><lost/>` could
  commit only the first root; valid scalar JSON roots were refused by the subtree API.
- Root cause: the multipart boundary treated subtree parsing as whole-document validation. The
  subtree API deliberately accepts a container subtree and stops at its end; it neither establishes
  end-of-document nor supports scalar roots. Multipart JSON now uses a strict streaming reader,
  inserts scalar roots through the value API and checks end-of-document. XML consumes the epilog
  through end-of-document before commit. PUT import behavior is unchanged.
- Why tests missed it: fixtures covered ordinary container documents and malformed starts, but no
  valid prefix followed by invalid content, scalar root, or valid XML epilog.
- Regression tests: `MultipartResourceUploadTest.everyJsonRootKindIsImported`,
  `incompleteOrTrailingJsonIsRefused`, `incompleteOrTrailingXmlIsRefused` and
  `validXmlEpilogIsAccepted` exercise the live route, persisted serialization and upload release.
  The fix-round command is `./gradlew :sirix-rest-api:offlineTest --tests
  'io.sirix.rest.crud.MultipartResourceUploadTest'`; pre-fix execution was excluded by the
  review phase's single final-verification rule. The focused fix-round run passed all 44 cases,
  with no failures or skips.
- The database-creation failure waiver also assumed readable settings implied successful creation.
  Settings publication precedes its directory durability barrier, so that equivalence is false.
  The waiver is removed. `databaseCreationFailurePreventsImports` injects a one-shot failure at
  that boundary for JSON and XML and requires a failed response, no imported resources through a
  fresh database handle, and released uploads even though the database remains readable.
- Lesson: validate the full input contract at the upload boundary, and test failure propagation
  after publication as well as before it; readable state does not prove acknowledged durability.

## CI correction: strict syntax and exceptional reader ownership

- Symptom: the changed-source PIT check in run `46287107910` failed after the document-boundary
  correction, reporting an undetected strictness removal, an undetected XML input close removal,
  and two stale transaction-close dispositions.
- Root cause: the JSON refusal fixtures covered incomplete documents and suffixes but omitted
  nonstandard literals and unescaped control characters that Gson's compatibility mode accepts.
  The descriptor witness covered successful imports alone. The importer edits also changed the
  transaction-close instruction identities without refreshing their reviewed records.
- Regression oracles: REST-210 and JSON's grammar require lowercase literals and escaped string
  control characters for scalar, array and object roots. `nonstandardJsonSyntaxIsRefused` checks
  the real HTTP refusal, absence of a persisted resource and upload release. REST-210 also requires
  both JSON and XML imports to release upload descriptors on success and parsing failure;
  `anImportHoldsNoDescriptorOfItsUpload` checks the process descriptor table after those requests.
  `aReaderConstructionFailureReleasesItsUploadDescriptor` supplies an unsupported XML encoding:
  construction fails before an event reader can take ownership of the input. Unlike ordinary EOF
  and truncated XML, this failure does not implicitly close the input in the StAX parser.
- The transaction-close records are matched to the new identities in the complete CI artifact.
  Their ownership argument still holds: success commits before the enclosing session closes;
  failure aborts the unfinished writer when that session closes, before failed-resource removal.
- Lesson: exercise the difference between strict syntax and parser compatibility, include
  exceptional acquisition in ownership checks, and re-review exact mutation identities after
  editing the method they describe. These checks preserve the vision's strict input and immutable
  revision guarantees without adding a default or changing the import path.
- Verification: `./gradlew :sirix-rest-api:offlineTest --tests
  'io.sirix.rest.crud.MultipartResourceUploadTest' -PtestHeapMin=256m -PtestHeapMax=3g` passed
  all **53** cases with no failures or skips. The blocking changed-source run, selected against
  base `9460c86a38839873ae5619d5022f534061b46fe0`, passed with all **59** mutants analyzed,
  no uncovered or unresolved changed-line mutants and no failing dispositions. PIT's
  counterfactuals fail `nonstandardJsonSyntaxIsRefused` when strictness is removed and
  `aReaderConstructionFailureReleasesItsUploadDescriptor` when the XML input close is removed.
  Commands: `python3 .github/scripts/pr_mutation.py select --base
  9460c86a38839873ae5619d5022f534061b46fe0 --head 46c8f822341dc427e7d0bdd688ed978dafc5ee66
  --output build/ci-mutation-final`, then `python3 .github/scripts/pr_mutation.py run
  --output build/ci-mutation-final --seconds 600 --blocking`. Compile `:sirix-kotlin-cli:classes`
  too when reproducing locally: the checker validates existing CLI dispositions against compiled
  classes even though this PR mutates only REST sources.
