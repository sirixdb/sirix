# Bug: hash-kind removal left CI contracts out of sync

- Fix / issue: PR #1542; CONF-111, JAPI-113, REST-216 and CONV-204.
- Symptom: the Python integration lane expected POSTORDER creation to succeed, and the changed-source
  PIT lane failed its baseline and reported untested changed behavior and obsolete dispositions.
- Trigger: enable hash-kind step 1 and run the Python client and changed-source mutation lanes.
- Root cause: the separately checked-out client still asserted the retired hash kind, and the lane
  checked out the client's moving default branch, so neither repository could change the shared
  contract first without breaking the other's lane; PIT inherited
  configured test properties but never executed the query test task's `doFirst`, which supplies its
  clean subprocess classpath. Name-based selection missed the spec-derived hash and new XML
  authorization tests. Kotlin method edits also invalidated existing per-instruction dispositions.
- Why tests missed it: normal Gradle tests execute `doFirst`; CLI clean-process tests execute
  uninstrumented child classes, and XML denial tests did not assert authorized options-based writes.
- Regression tests: `HashKindCommandTest` executes both creation commands for both database types;
  `XmlSessionStoreOptionsTest` asserts persisted ROLLING and XML content through all four authorized
  options overloads, and rejects VIEW writes. `XmlDBCollectionCreationAuthorizationTest` verifies
  that all store overloads and named additions/imports require CREATE for fresh resources and
  MODIFY for existing ones. The client's own suite changed in its repository
  (sirixdb/sirix-python-client pull request 35: POSTORDER refused, NONE and ROLLING persisted), and
  the lane now checks the client out at that pinned commit; no client test is rewritten here. Existing spec conformance and structural-hash oracle
  tests are associated with their production classes. CI run 47450136667 is the failing baseline;
  focused Gradle tests, the pinned client's integration tests and a local changed-source PIT run
  verify the correction.
- Regression commands: `./gradlew :sirix-kotlin-cli:test --tests 'io.sirix.cli.commands.HashKindCommandTest'`
  and `./gradlew :sirix-rest-api:offlineTest --tests 'io.sirix.rest.crud.xml.XmlSessionStoreOptionsTest'`.
  The query PIT baseline runs `XmlStoreOptionsTest` and
  `XmlDBCollectionCreationAuthorizationTest`; all changed-line query mutants are killed.
- Independent metadata: the XML tests had set message and timestamp together. Exercise either
  member alone, both in the object and through the legacy arguments, so dropping either optional
  value cannot go unnoticed.
- JSON option parsing: use the sequence's canonical text directly instead of maintaining two
  equivalent textual conversions for supported string hash kinds. All JSON option consumers use
  the same factory.
- Mutation isolation: REST filesystem witnesses scan shared staging/temp directories. Two PIT
  minions could mistake one another's uploads for writes by a refused request, even detecting
  generated null-check mutants whose failure arms are unreachable. Serialize REST PIT workers
  at the runner boundary and scope their JVM temporary directory to the module build directory;
  retain both workers for other modules and keep every assertion.
- Ordinary-runner follow-up: CI run 47468154494 failed one of 725 REST tests because
  `unsupportedKindAgainstAnExistingTargetChangesNothing` counted Docker's unrelated
  `/tmp/runc-process2284785789` as a leaked upload. The prior correction isolated only PIT;
  ordinary and offline test JVMs still observed host-wide temporary files. Configure a private
  Gradle task temporary directory for every REST `Test` task and use the standard test's directory
  for PIT too. Gradle exposes `java.io.tmpdir` in effective JVM arguments rather than the
  `systemProperties` map, so PIT must still forward it explicitly. This covers hash-kind and
  descendant-count rejection witnesses for JSON/XML, PUT/multipart and absent/existing targets
  without filtering files or weakening REST-216. Multipart staging remains in the existing
  isolated tests' `file-uploads` directory.
  Regression verification runs the existing hash-kind conformance suite while an external process
  continuously creates unrelated files in a simulated host temporary directory (selected with
  `TMPDIR`). An init script sets `offlineTest`'s `java.io.tmpdir` to that shared directory for the
  counterfactual; the corrected run omits the override. Both execute
  `./gradlew :sirix-rest-api:offlineTest --tests io.sirix.rest.crud.RestHashKindParameterConformanceTest
  --tests io.sirix.rest.crud.MultipartHashKindValidationTest`. The multipart positive controls
  still require a staged file during an unfinished accepted upload and verify persisted content.
  The shared-directory replay fails 46 of 72 cases; the corrected run passes all 72 despite
  concurrent unrelated file creation. The complete offline suite passes (527 passed, 53 planned
  cases skipped). A check of Gradle's effective JVM arguments confirms task-owned directories
  for `test`, `offlineTest` and `nativeImageSmokeTest`, plus exactly one matching PIT argument.
- Counted work: the existing hash-write budgets detect omitted hash persistence; associate these
  as well as result oracles so mutation analysis checks the cost contract without changing bounds.
- Dispositions: delete obsolete instruction identities, reconfirm the two unchanged suspend-entry
  and named-route checks, and document the router and creation-result non-null checks against their API contracts.
  The shared REST hash parser uses the request's first-value lookup directly, avoiding an
  intermediate list and its generated assertion for all JSON, XML and multipart callers.
- Local result: the combined mutation verdict accepts all 113 changed-line mutants (zero uncovered;
  six individually justified equivalents). Query work budgets and their isolated allocation checks
  pass. The Python client cases run in the CI lane, against the pinned client commit and a
  Keycloak-backed server.
- Fragment follow-up: CI run 47463623301 rejected the changelog fragment with exit code 2 because
  both this fix's changelog and lesson fragments were plain prose without required front matter.
  Application and mutation tests do not consume these files; the fragment check was omitted from
  local verification. Add `section: Fixed` and `kind: note` respectively, preserving both bodies.
  The regression acceptance check is
  `python3 .github/scripts/changelog_fragments.py check --base-sha 01680c31aa1be8805e71aeb3b1509a0706ccef9c`:
  it reproduces the reported failure before the correction and must pass afterward. Existing
  `ParseFragment.test_missing_front_matter_is_rejected` covers the rejection contract; the
  fragment suite also covers collection into changelog sections and lesson notes. Validate both
  fragment directories, since the first invalid file masks later failures.
- Vision check: preserves the specified single hash-kind domain and tests persisted behavior without
  changing defaults, storage format or node-maintenance behavior.
- Lesson: [fragment](../lessons.d/hash-kind-ci-contracts.md); collected into
  [LESSONS.md](../LESSONS.md).
