# Bug: REST property fixtures reused stopped clients in PIT

- Symptom: the first REST mutation partition exceeded its 2400-second budget; the final
  REST verdict also rejected an equivalence disposition contradicted by a detected mutant.
- Trigger: execute the same HTTP property twice in one JVM, as PIT does for covering tests.
- Root cause: RouteTerminationProperty, FlatDiffReplayTest and XmlLimitedReadProperty created
  their endpoint/probe and stop signals in static initializers. After the first container stopped,
  the next start could neither replace the published client nor wait on an uncompleted stop signal.
  The invariant is that each container run owns fresh signals and a live server until its stop.
- Why tests missed it: the ordinary test task ran each property container once. A sibling fixture,
  SharedOfflineServer, already documented repeated execution but these three paths retained the
  static initialization pattern.
- Regression test: PropertyFixtureLifecycleTest uses the real JUnit launcher to run each
  fixture’s bounded HTTP readiness example twice and requires both executions to answer through a live server. The independent oracle is the
  per-run lifecycle contract in docs/VERIFICATION.md; stale clients or premature shutdown fail it.
- Additional repair: remove requireReadable's unused non-engine-session fallback and its
  disposition; both engine session implementations
  provide assertAccess, for ordinary and query-context HEAD reads, JSON and XML.
- Verification: the original static initialization fails all three lifecycle cases on run 2
  with IllegalStateException from a stopped client (Gradle exit 1); fresh signals pass all three
  (exit 0). The sequential HEAD/GET, route-completion, REST work-budget and full-property
  lifecycle run passed 61 checks. Commands: `:sirix-rest-api:offlineTest --tests
  "*PropertyFixtureLifecycleTest"`; the broader run also selects `*HeadGetSelectionProperty`,
  `*RouteTerminationTest` and `io.sirix.budget.*`. Focused PIT killed all four retention-check
  mutants. A separate run with the repaired RouteTerminationProperty and GetHandlerFormatTest
  measured SURVIVED for isReadAsXml’s throwOnFailure mutant at instruction 211. The earlier
  detection was a fixture failure, so its existing equivalence disposition is retained. The other
  survivor in the retention-focused report removes a Kotlin checkNotNull intrinsic, excluded
  from the CI domain by KOTLINGENERATED (K1).
- Lesson: [lesson fragment](../lessons.d/rest-pit-property-fixture-reuse.md).
