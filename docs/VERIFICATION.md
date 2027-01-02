# Verifying correctness (especially of AI-generated code)

SirixDB is a temporal storage engine: a subtle bug does not just crash — it can silently corrupt
data and only surface revisions later. This document maps the verification layers the project
uses, what class of bug each layer catches, and how to run them. The layers are ordered by how
well they catch the characteristic failure mode of AI-generated (and, frankly, human) code:
*plausible-looking, locally correct, wrong about an invariant the author couldn't see*.

## Layer map

| Layer | What it proves | Where |
|---|---|---|
| Property-based tests (jqwik) | Round-trip fidelity and revision immutability hold for **arbitrary generated documents**, with automatic shrinking to a minimal counterexample | `sirix-core/src/test/java/io/sirix/property/JsonRoundTripPropertyTest.java` |
| Model-based oracle | Random operation sequences produce **semantically identical** results in SirixDB and a trivially-correct in-memory model | `sirix-core/src/test/java/io/sirix/property/JsonModelBasedOracleTest.java` |
| Structural-invariant fuzzing | Every mutation keeps sibling/parent/child links, childCount, descendantCount and hashes mutually consistent | `sirix-core/src/test/java/io/sirix/access/node/json/JsonStructuralFuzzTest.java` |
| Fixed-corpus sweeps | Adversarial shapes (control chars, astral pairs, 2^128 numbers, …) round-trip and serialize valid metadata | `JsonCorrectnessSweepTest`, `JsonUnicodeTest`, `JsonNumberEdgeCaseTest` |
| Concurrency invariant harnesses | Eviction watermark safety, slot-allocation exclusivity, guard/close protocol, cache weight accounting and page-to-key cache ownership under contention | `RevisionEpochTrackerWatermarkSafetyTest`, `ShardedPageCacheInvariantStressTest` |
| Damaged stores | What each read answers after one bit of one place of a store is flipped, by region of the file: refused, declined, a wrong answer, an endless loop, a large allocation. A tool that reports and asserts nothing; results in the [format freeze audit](FORMAT_FREEZE_AUDIT.md) | `sirix-core/src/test/java/io/sirix/fuzz/FormatDamageFuzz.java` |
| Nothing is lost | Every revision of a random JSON or XML history equals a model outside the store after every commit, by the cursor and by each declared index, for four versioning types and restore windows 1, 2, 3 and 8; and again after a power loss at every write and sync | `StoredHistoryDifferentialTest`, `StoredXmlHistoryTest`, `ExactOrRefusedTest`, `StoredHistoryPowerLossTest` in the default lane. Longer: `./gradlew :sirix-core:test --tests 'io.sirix.durability.*' -Dsirix.history.seed=100 -Dsirix.history.count=3 -Dsirix.history.steps=12`, `-Dsirix.history.records=500`, and `--tests '*StoredHistoryPowerLossTest' -Dsirix.history.crashes=100000 -Dsirix.history.seed=11`. A failure names its seed. [Results](FORMAT_INTEGRATION.md#proof-that-nothing-is-lost) |
| No key of a long list is lost | Stores whose lists pass 64 keys, grow over two chunks, shrink and grow again, with splits, joins, revert, truncation, rollback and overlapping commits, equal a model outside the store through the path, CAS, name and valid-time index in every revision with empty caches after every commit, for four versioning types and restore windows 1, 2, 3 and 8; again after a power loss at every write and sync; and no changed bit of the file gives other keys | `LongListStoreTest`, `LongListPagesTest`, `StoredHistoryPowerLossTest.longPostingListsAreWholeAfterACrashAtAnyWrite` in the default lane. Longer: `./gradlew :sirix-core:test --tests '*LongListStoreTest' -Dsirix.lists.seed=100 -Dsirix.lists.histories=5 -Dsirix.lists.damages=1000`, and the crash run of the row above. [Results](PACKED_GAPS.md#proof-that-nothing-is-lost) |
| A damaged or exchanged page never answers | Each fragment that a read needs, the newest and the older ones of a chain, with a changed byte, replaced by another fragment of the same page and by a valid page of another place: every read ends with the corruption error (FMT-249) | `FragmentReplacementTest`, `OlderFragmentChecksumsReadTest` in the default lane. Longer: `-Dsirix.replacement.damages=12`. [Counts](FRAGMENT_CHECKSUMS.md#proof-that-nothing-is-lost) |
| Crash recovery | Acknowledged revisions survive, visible revisions are complete, and derived indexes recover | `PowerLossSimulationTest`, `CrashRecoveryInjectionTest`, `DerivedIndexCrashRecoveryTest` in [durability.yml](../.github/workflows/durability.yml) |
| Bitemporal soak | Long-running bitemporal workloads stay within the heap growth bound | `BitemporalSoakStressTest` in [stress.yml](../.github/workflows/stress.yml) |
| Work-budget tests | A load or query does **no materially more work** than it should (leaves read, route taken, pages left pinned), where its answer would be identical either way | `sirix-query/src/test/java/io/sirix/query/budget/`, `sirix-core/.../index/projection/*WorkBudgetTest.java`; rules in `sirix-core/src/test/java/io/sirix/budget/README.md` |
| Mutation testing (PIT) | The tests **assert** on behavior instead of merely executing it — a surviving mutant is a code change no test noticed | `:sirix-core:pitest`, `verification.yml` workflow |
| REST authorization guards | Engine-boundary query authorization and server-file refusal follow [REST-226](../spec/REST-api.md#rest-226--a-querys-rights-are-decided-where-the-engine-writes); the user-facing permission contract is in the [OpenAPI specification](../bundles/sirix-rest-api/src/main/resources/openapi.yaml). Tests exercise unknown mutating functions, registered library functions against disposable fixtures and a local listener, and unchanged state after refused mutations | `sirix-rest-api/src/test/kotlin/io/sirix/rest/**` (`QueryRightsHttpTest`, `QueryMutationAuthorizationTest`, `PermissionCheckingQueryTest`; a failed request saves nothing, [REST-230](../spec/REST-api.md#rest-230--a-query-request-that-fails-saves-nothing): `FailedQueryRequestHttpTest`, `FailedQueryRequestProperty`; no successful change is lost, [REST-231](../spec/REST-api.md#rest-231--a-successful-change-is-in-the-newest-revision): `OverlappingUpdateHttpTest`, `OverlappingUpdateProperty`; what a failed request had saved, [REST-232](../spec/REST-api.md#rest-232--a-failed-request-that-has-saved-something-says-so): `UpdatingQueryAnswerHttpTest`), `sirix-query/.../function/QueryLibraryFileAccessTest.java`; `:sirix-rest-api:offlineTest` selects tests needing no Docker or Keycloak, and `gradle.yml`'s `TestRestApi` job gates `:sirix-rest-api:test` |
| JUnit framework consistency | Query test classes do not mix standard JUnit 4 and Jupiter annotation markers, including inherited fixtures | `sirix-query/src/test/java/io/sirix/query/JUnitFrameworkConsistencyTest.java` (owns the guard's scope) |
| Specification traceability | Which MUSTs no test cites, which citations lead nowhere, and which requirements only an opt-in lane verifies | [`spec_trace.py`](../spec/tools/spec_trace.py), [report-only CI job](#specification-traceability) |
| Document references | Documents that cite code by line number, cite a symbol that does not exist, or link to nothing | [`doc_references.py`](../.github/scripts/doc_references.py), [blocking CI step](#document-references) |
| Frozen format corpus | Inventory coverage of the 1.0 format and stores whose content, indexes and history a reader still answers as recorded | [Frozen format corpus](#frozen-format-corpus) |
| First program | The copied example compiles and prints the expected history with Maven and Gradle, against its named release and this build; the build works with `sirix-query` alone and without logging overrides | [`first-program.sh`](../tests/examples/first-program.sh); `FirstProgram` in [gradle.yml](../.github/workflows/gradle.yml), selected for changes to core, query or the example's build inputs |
| Public API manifest | The committed list of the public Java API is the one the compiled classes give, and no build breaks a frozen release | [`tools/api-manifest`](../tools/api-manifest), [Public API manifest](#public-api-manifest) |
| Error Prone + NullAway | Compile-time rejection of bug patterns and nullness-contract violations in `@NullMarked` code | Main CI, release, stress and deep verification; local `-PerrorProne` |
| SonarCloud / Checkstyle | Static analysis and style rules | [SonarCloud analysis](#sonarcloud-analysis), `checkstyle.xml` |

### Durability release checklist

- [ ] Check the latest **Commit durability** run. Investigate any failure before releasing.
      It runs on Sundays at 05:17 UTC. Use **Run workflow** to check a candidate branch or tag.
- [ ] Require a successful **Crash recovery (TXN-302 and TXN-303)** job on the exact release
      commit. [release.yml](../.github/workflows/release.yml) calls the same workflow before
      signing or publishing on tag pushes, release branches and manual releases. A previous
      weekly pass cannot substitute for this run.
- [ ] If the job fails, inspect the uploaded reports. Missing or skipped cases block release,
      including an absent opt-in flag. Fix the issue and rerun the gate before publishing.

To reproduce the job locally with JDK 25, run both commands from the repository root.

```bash
./gradlew --no-daemon --max-workers=4 --no-build-cache :sirix-core:durabilityTest --rerun -Dsirix.crash.run=true
python3 .github/scripts/durability.py bundles/sirix-core/build/test-results/durabilityTest
```

The [report checker](../.github/scripts/durability.py) defines the required harnesses and
minimum case counts. These tests remain opt-in in the normal test task and exercise specific
recovery scenarios. The remaining coverage gaps are listed
under [TXN-302 and TXN-303](../spec/TXN-transactions-durability.md#txn-302--revision-record-commit-point-and-acknowledgement).

### Release artifacts checklist

[release.yml](../.github/workflows/release.yml) builds every artifact, stages it where the public is
not pointed at it, runs [`tests/release/smoke.sh`](../tests/release/smoke.sh) against what it
downloads from there, and only then publishes
([OPS-101 to OPS-106](../spec/OPS-operations.md)).

- [ ] The build depends on no snapshot. Consumers resolve the jars from Maven Central alone, so
      [`release-dependencies.gradle`](../gradle/release-dependencies.gradle) refuses to publish a
      release with a snapshot dependency, and the jar smoke test would block it too.
- [ ] Rehearse on the release commit: **Actions > Release > Run workflow**, `tag_name`
      `sirix-<version>` as in `gradle.properties`, and `rehearse`:
  - [ ] `pass`: the run is green, and **Publish what was tested** ran and published nothing.
  - [ ] one of `break-cli`, `break-rest`, `break-image`, `break-jars`: that **Smoke test** is red
        and the other three are green, **Publish what was tested** is skipped, and
        **Rehearsal verdict** is green. The run as a whole is red; that is the proof.
        Rehearse all four after a change to the workflow or to the smoke test.
- [ ] Release: push the tag, or run the workflow with `rehearse` = `no`.

A rehearsal publishes nothing and reads no publishing credential. `rehearse` defaults to `no`, so
check the field before you start one.

When a real release is blocked, the Maven Central deployment is dropped. The draft GitHub release
and the untagged image stay for inspection and are not public; delete the draft, or let the next
run for the same tag replace its files. When **Publish what was tested** itself fails half-way, use
**Re-run failed jobs** on the same run: it completes the promotion of the same artifacts. Do not
start a new run, because Maven Central has the version already and cannot be undone.

The smoke test takes any artifact, local or published:

```bash
tests/release/smoke.sh sirix-cli-1.0.0-linux-x64.tar.gz
tests/release/smoke.sh bundles/sirix-rest-api/build/libs/sirix-rest-api-*-fat.jar
tests/release/smoke.sh image:sirixdb/sirix:1.0.0
tests/release/smoke.sh maven:1.0.0
```

For jars that are not on Maven Central yet, publish them into a directory
(`./gradlew publishToMavenLocal -Dmaven.repo.local=/tmp/jars`) and set
`SMOKE_REPOSITORY=file:///tmp/jars`; while the build depends on a snapshot, also set
`SMOKE_EXTRA_REPOSITORY=https://central.sonatype.com/repository/maven-snapshots/`.
Local publication skips signing by default and needs no GPG key. To rehearse signed publication
as the release workflow does, add `-PsignLocalPublication=true` and provide a local GPG signing key.

The scripts have their own tests, with stand-in artifacts that each misbehave in one way, and the
workflow's own steps are run against stand-in tools that record what they are asked to do.
`maven_central.py` is mutation-tested with mutmut, and each check of `smoke.sh`,
`package-native.sh`, `train-profile.sh` and `break-artifact.sh` is neutralised in turn, under the
rules of
[CONV-201](../spec/CONV-conventions.md#conv-201--mutation-disposition-record);
the per-mutant record is
[`MUTATION_DISPOSITIONS_RELEASE.md`](../.github/scripts/tests/MUTATION_DISPOSITIONS_RELEASE.md). Locally:

```bash
python3 -B -m unittest discover -s .github/scripts/tests -p 'test_release_*.py'
python3 -B -m unittest discover -s .github/scripts/tests -p 'test_maven_central.py'
shellcheck -x tests/release/*.sh && actionlint .github/workflows/release.yml
# Needs a JDK and Gradle; the `Build` job of gradle.yml runs it on every change.
python3 -B .github/scripts/tests/release_build_contract.py
```

### Diff-annotated resource read

The REST offline suite runs the byte-compatibility check and the available conformance cases.
`DiffReadFeature.implemented()` is enabled, and the cases that need the independent CONF-110
count option run since the count-source integration.
The existing large-subtree HTTP allocation prototype remains gated; the core
scoped-work budgets and the dedicated UTF-8 writer allocation fork run independently.
Rename operations run unconditionally, in the generated histories and in the two
rename-specific tests.
For request-level counters and holds, bind the test-only `DiffReadObservation` to real server
events. The tests fail if enabled without a binding.
`positionsByRevisionAndPurpose` retains each positioning's revision; `positionsByPurpose`
aggregates the same events across revisions for checks that need no side. The binding's purpose
attribution contract is documented in
[DiffReadObservation.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadObservation.kt);
the work bounds and direct-list length reuse rule are owned by
[REST-309](../spec/REST-api.md#rest-309--work-response-size-and-allocation-budgets-of-the-diff-read).
The budget tests reconcile the purpose partition with total positions and record reads and use
a plain expanded read as a serialization counter control. Their endpoint oracles enumerate
physical links outside the measured request. This counted-work evidence does not establish the
separate timed acceptance of REST-311.

The side-qualified range contract and moved-key drilling example are owned by
[REST-307](../spec/REST-api.md#rest-307--scope-subtree-root-root-side-and-child-range).

Additional enabled conformance cases exercise the public core serializer boundary without HTTP:
[CoreDiffReadConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/CoreDiffReadConformanceTest.java),
[CoreDiffReadWorkTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/CoreDiffReadWorkTest.java)
and
[CoreDiffReadCancellationTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/CoreDiffReadCancellationTest.java),
each case marked with the requirements it verifies and enabled by
[CoreDiffReadFeature.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/CoreDiffReadFeature.java),
the core counterpart of `DiffReadFeature.implemented()`. They bind the boundary by name, so they
compile against a build without it and a case enabled without it fails naming the missing type
rather than passing on nothing. Their oracles walk the stored nodes themselves and read no stored
count. These are contract cases: the aggregated order and old side, the counts, the cap, the
budget, the runs, the side-qualified ranges, the identical result of a composed and of a computed
comparison, the reported purpose partition and the per-side direct-list recovery of REST-309 clause 3,
and the engine-counted cancellation interval of REST-310. The suite measures document positionings
independently of the implementation observer with `EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS`
around each serializer call alone and reconciles the two exactly. Process-global captures run in
`@Isolated` classes. The feature evidence status is recorded in
[REST-309's gap note](../spec/REST-api.md#rest-309--work-response-size-and-allocation-budgets-of-the-diff-read).
The enabled [CoreDiffReadOracleTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/CoreDiffReadOracleTest.java)
checks the harness independently of the feature gate; it provides no runtime feature acceptance.
`CoreDiffReadPayloadTest` checks inherited insertions and ghosts across JSON kinds, hash modes
and stored-child-count settings; `CoreDiffReadFlatWorkTest` checks observed cursor motion and
flat-diff cancellation. `DiffReadWireTest` runs wire spelling and numeric boundary assertions in
the ordinary and PIT lanes; the exact-zero `DiffReadWireAllocationBudgetTest` stays in its
dedicated JVM lane, where ASCII, multibyte and escape-heavy values, short and repeated long,
exercise the writer's scalar emitter; the diff writer reaches no vector prescan.
For the harness regressions and the history of its recovery, accounting and cancellation evidence,
see the [diff-read oracle postmortem](postmortems/diff-read-test-oracles.md).

The authoritative requirement-to-test inventory and conformance plan are in
[REST-301 through REST-311](../spec/REST-api.md#rest-301--diff-annotated-read-request-and-envelope).
For the separate REST-311 harness and its dedicated timing-slot setup, follow the
[HTTP timing protocol](../bundles/sirix-benchmarks/src/test/python/DIFF_READ_PROTOCOL.md).

## Why these layers, specifically

**Property-based testing** states the invariant once ("any document shreds and serializes back to
itself"; "no commit ever changes an earlier revision") and lets the framework hunt for the
counterexample. You do not have to anticipate the edge case the code's author missed — which is
precisely the blind spot when the author is an LLM. On failure, jqwik shrinks to a minimal
counterexample and prints a seed; re-run with `@Property(seed = "...")` to reproduce.

**Model-based oracle testing** catches semantic divergence that structural checking cannot: an
operation that lands in the wrong place, drops a sibling, or mutates the wrong record still
produces a *well-formed* tree — only an independent, trivially-correct implementation notices the
document is now *wrong*. The oracle test replays the same random operations against SirixDB and a
plain `LinkedHashMap`/`ArrayList` model and compares serialization after every commit, plus every
historical revision at the end. It found a real bug on its first run (see below).

**Concurrency invariant harnesses** verify the properties the structures actually promise, using
a generation-stamped publication protocol so assertions are sound under concurrency (a checker
only asserts when it can prove the observed state spanned the whole read). Framework
linearizability checkers (Lincheck/jcstress) were evaluated and deliberately not adopted: the
custom concurrent structures here either expose *by-design eventually-consistent* reads
(`RevisionEpochTracker.minActiveRevision` is a lock-free scan) or hand out identity-based
resources (pages, buffers), both of which break the deterministic sequential specification those
tools require. The hand-rolled harnesses check exactly the contracts the code documents.

**Work-budget tests** cover the one regression class every layer above is blind to: the engine doing
more work for the same answer. A projection query that stops being served from a summary, a load
whose intent log stops spilling, a batch read that stops coalescing all return exactly what they
returned before, so result checks, oracles and invariants stay green while a large database slows
down or a large load dies. These tests capture counters around one operation — almost always figures
the engine already maintains — and assert a budget on them; the budget package's README owns the
exceptions and the rules for adding one. They deliberately assert no wall-clock time: a threshold on
a shared runner is flaky and cannot say what changed, where a counter is exact on any machine and
names the path that grew. The [budget README](../bundles/sirix-core/src/test/java/io/sirix/budget/README.md)
owns the inventory and its mutation evidence.

They are the first of two layers, not the whole of performance regression testing. A budget only
sees a change in the amount of counted work; it is blind to anything that makes the same work
slower, such as a slower call path or a native-image build setting, which is how two benchmark
queries once lost 150 ms each with every counter unchanged. That is the job of a separate, timed
baseline harness run on one known machine under the
[benchmark protocol](DEVELOPMENT.md#the-benchmark-protocol) (ClickBench's 43
queries, the 100M JSONBench numbers, later the bitemporal benchmark), which is deliberately not part
of these suites. That harness judges a change by a paired difference that must exceed both a 4%
floor and the benchmark's own measured noise threshold, reports a benchmark too noisy to judge as
unstable, and writes every run to a results ledger
([CONV-302](../spec/CONV-conventions.md#conv-302--timed-acceptance-verdict),
[CONV-303](../spec/CONV-conventions.md#conv-303--results-ledger-and-conditions-record)); a nightly
trend tier reports slow drift
([CONV-304](../spec/CONV-conventions.md#conv-304--nightly-trend-tier)). The analysis that decides
those verdicts is itself tested in the main workflow, with the kit scripts driven by stub engines;
[its README](../bundles/sirix-query/bench/common/README.md) says how to run a gate. A green budget
suite means the engine did not start doing more work on the guarded paths; it does not mean nothing
got slower.

**Mutation testing** guards the tests themselves. AI-generated tests tend to assert too little —
they run the code and check something trivially true. PIT mutates the production code and reports
which mutants the tests fail to kill. The weekly core task's scope is deliberately curated (see
the `pitest` block in `bundles/sirix-core/build.gradle`); a whole-module run would take hours.
The separate [PR lane](#pr-mutation-testing) and its
[scheduled full-scope report](#scheduled-full-scope-mutation-report) select changed sources.
Every task's `targetTests` must contain only DETERMINISTIC tests: PIT requires a suite that is
green without mutation, and a randomly-seeded run (jqwik defaults,
`JsonModelBasedOracleRandomTest`) can legitimately fail by
discovering a real, previously unknown bug — which aborts the whole mutation analysis. When a
random run finds a failing seed, add it to the fixed-seed regression list and PIT inherits the
coverage.

**Error Prone** rejects bug patterns at compile time (bad equals/format strings/self-assignment
and ~500 more); **NullAway** checks nullness contracts against the JSpecify annotations already
used in the codebase. Local builds opt in with `-PerrorProne`. The main PR/push CI workflow sets
`ORG_GRADLE_PROJECT_errorProne=true` on its `Compile and package` job, which compiles all
main, test and JMH benchmark source sets, and on `MutationTesting` so its compiler inputs match
the cached producer output (see [compilation reuse below](#pr-mutation-testing)). The release
workflow runs the same gated compile before importing signing credentials or publishing, covering
tag pushes, release branches and manually selected refs. The stress workflow enables the gate on
its core test compile, including
manual runs against refs outside main CI's branch filters. Deep verification gates its dedicated
core and MCP compile with `-PerrorProne`. The mutation consumer retains the gate when compilation
is needed; other jobs, including Sonar, do not enable it. Error Prone errors fail compilation;
NullAway also runs at `ERROR`, with `NullAway:OnlyNullMarked=true`. Every MCP main/test package
and the query shell's main/test packages have a JSpecify `@NullMarked` package default.
Legacy unmarked core and query packages are outside NullAway checking, even where individual
nullable contracts are annotated.
Test compilation models AssertJ/JUnit assertion checks without adding runtime guards.

`verifyNullMarkedPackages` checks package defaults for every Gradle Java compilation, including
main, test and JMH, using the JDK parser. It runs before gated Java compilation and from `check`.
A new `io.sirix` package must have its own `@NullMarked` `package-info.java` in each compilation
source group.
The checked-in baseline is `gradle/nullaway-unmarked-packages.txt`; entries may only be removed,
never added. The task rejects obsolete entries and any growth along the first-parent Git history,
including uncommitted additions (the first committed list establishes the baseline). Migrating a
legacy package requires marking all its compilation source groups and removing its entry.
Generated build sources are excluded. Run the gate with JDK 25 and a full-history checkout containing `origin/main`.
`StringConcatToTextBlock` alone is disabled because its generated-literal crash persists through
Error Prone 2.51.0 ([upstream bug](https://github.com/google/error-prone/issues/6208)).

## SonarCloud analysis

The `Run Sonarqube` job in [`gradle.yml`](../.github/workflows/gradle.yml) runs on pushes to
`main` and eligible pull requests targeting `main`, after the Linux x86 core lanes and the query/Kotlin
lane succeeded or were left out by [the rule for pull requests](#which-jobs-a-pull-request-runs);
the coverage of a lane that was left out is absent. It does not run when one of them failed or was cancelled. The core lanes upload raw JaCoCo probes and test results; the query/Kotlin lane uploads
reports and test results. The scanner restores the same run's compiled modules and reports and never
reruns tests. The checkout matches the producing
lanes (the PR merge ref on pull requests), so coverage probes and analyzed bytecode use the same sources.
It waits for the quality gate, so a successful upload alone cannot make the check green.
The required quality-gate policy is **no new bugs or vulnerabilities on new code**;
configure its conditions in SonarCloud.
PR analysis uses GitHub Actions' automatic PR parameters and a full-history checkout.
Fork and Dependabot PRs skip this secret-dependent job; their normal CI still runs.
Never build untrusted PR code with secrets through `pull_request_target`.
Scheduled and release-branch CI do not run Sonar. Instrumentation, coverage reports, coverage uploads,
and the additional MCP/offline REST tests run only for Sonar-eligible events, using the shared
`Build` job's `sonar-enabled` output. The REST integration suite remains outside the
coverage handoff. The query lane also runs the MCP tests and the offline REST authorization tests
that the former serial Sonar build ran; offline REST needs neither Docker nor Keycloak, and its
JaCoCo execution data feeds both the REST and query reports. The query lane also generates the
PIT plugin's JaCoCo XML and uploads it as `coverage-pit-tooling`. The same lane runs the benchmark
module's profiler tests and includes its JaCoCo XML and test results in `coverage-query`; Sonar
requires that report alongside the engine reports. Sonar restores the PIT tooling report to
`tools/pit-changed-lines/build/reports/jacoco/test/jacocoTestReport.xml`, the module's default
import location, and requires it alongside the engine reports before analysis. The API manifest
tool (`tools/api-manifest`) runs in the same lane and hands its report over the same way, as
`coverage-api-manifest`.

The independent `Python mutation tooling` job discovers all `test_*.py` suites under
`.github/scripts/tests/` and `spec/tools/tests/`, covering mutation tooling, changelog/lesson
fragments, specification traceability and the release tooling of the
[artifacts checklist](#release-artifacts-checklist) above, with branch coverage (85% minimum) and
uploads `coverage-python`. Sonar requires this lane, downloads its XML to
`build/reports/python/python-coverage.xml`, verifies the report exists, and imports it
through `sonar.python.coverage.reportPaths`. The root Python test directories
`.github/scripts/tests`, `tests/release` and `spec/tools/tests` are explicitly classified with
`sonar.tests` and test-inclusion patterns that also preserve module Java/Kotlin tests, and the
traceability tests' fixture repository is excluded from analysis, being parser input rather than
code of this repository. Python production source remains in analysis; tests are analyzed as tests
and do not count toward production coverage. This small Python lane does not change the existing
test lanes' dependencies or run a local JVM: a suite that needs a JVM belongs in a Gradle-capable
job instead, as
[`tests/release/test_release_dependencies.py`](../tests/release/test_release_dependencies.py) does.
That suite runs one step of the `Compile and package` job, which already pins JDK 25 and caches
Gradle; it builds a throwaway two-module fixture against
[`release-dependencies.gradle`](../gradle/release-dependencies.gradle) and asserts the guard's own
refusal message and that nothing was published. It contributes no coverage to the Python lane's
85% branch-coverage minimum, which measures `.github/scripts` and `spec/tools`. Run it locally
with:

```bash
python3 -B -m unittest discover -s tests/release -p 'test_*.py'
```

Linux x86 collects `coverage-core-<lane>` for `hot-property`, `remaining-index`, `storage`
and `non-index`. Only `non-index` runs the isolated prerequisites. With `-PexcludeHeavyTests=true`,
the other platforms keep `index` and `non-index`, including storage in the latter. Pull requests
run only the latter on macOS. Run `./gradlew :sirix-core:verifyCoreTestLanes` to check compiled
classes against both [partitions](CI_CORE_HEADROOM.md#linux-storage-lane-2026-12-29).

The core XML report merges all core lanes' raw execution data, including the isolated test forks,
using `:sirix-core:jacocoMergedReport`. Merging probes before generating XML preserves the union of
branch coverage when multiple lanes visit the same method. Missing lane/fork data or module reports fails
the job instead of silently reducing coverage. The isolated forks' agent-handling
safety invariant is documented beside the fork-option copy in
[`bundles/sirix-core/build.gradle`](../bundles/sirix-core/build.gradle).

To check the analysis-only task graph locally after restoring coverage artifacts:

```bash
./gradlew :sirix-core:jacocoMergedReport sonar --dry-run
```

It must contain only the merge and scanner/resolver tasks, with no compilation or test tasks. When
changing this handoff, record Linux lane durations (including report generation), scanner duration, and end-to-end duration
from the workflow jobs API. Compare SonarCloud's `coverage` and `new_coverage` measures with the former
`build jacocoTestReport -x :sirix-rest-api:test` flow at the same source head; a different head is not
a coverage-equivalence check. Preserve the quality-gate wait and fork/Dependabot secret boundary.

Review issues against the low-latency requirements in `AGENTS.md`. Prefer clean code when it
costs no hot-path performance. Any rule exception must name the specific rule and scope, with
a short reason explaining the performance cost; do not weaken allocation or work-budget tests.

## Which jobs a pull request runs

`Compile and package` in [gradle.yml](../.github/workflows/gradle.yml) decides once, with
`ci_scope.py plan`, which jobs of the run the changed files can affect; every other job asks that
decision. The rule is
[CONV-501](../spec/CONV-conventions.md#conv-501--the-jobs-a-pull-request-runs) and its table is
`JOBS` in [ci_scope.py](../.github/scripts/ci_scope.py). The job summary lists each job with the
reason. CONV-501 owns the selection rules, including documents and scripts consumed by tests and
the event restrictions of individual jobs. The rule can be asked locally:

```bash
python3 .github/scripts/ci_scope.py plan --event pull_request --base-sha "$(git rev-parse origin/main)"
```

A new job, a renamed check or a further module in a job's Gradle command needs a change of the
table; `RepositoryTest` in `.github/scripts/tests/test_ci_scope.py` fails until both agree.

**Reading the result**
([CONV-502](../spec/CONV-conventions.md#conv-502--left-out-passed-and-not-judged-are-different-results)).
GitHub shows `skipped` for a job the rule left out and also for one whose prerequisite failed, and a
matrix job that was left out appears once, as `Test sirix-core (${{ matrix.lane }})`. The last job,
`CI verdict`, tells these apart: it lists every check by its full name as passed, left out, failed or
not judged. Failure and cancellation of mutation checks remain advisory unless `MUTATION_BLOCKING`
is `true`; CONV-502 owns the verdict policy. A script that merges reads the conclusion of the check
`CI verdict` on the head commit, or the `ci-verdict` artifact of the run
(`{"passed": …, "checks": {"<check name>": {"job", "state", "reason"}}}`). It must not wait for
each check name on its own, because a check that was left out never reports under that name.
The checks of other workflows, `DCO sign-off` and the native-library checks among them, are not
part of the verdict; `DCO sign-off` is never left out.

**Superseded runs**
([CONV-503](../spec/CONV-conventions.md#conv-503--a-new-push-ends-the-older-run-of-its-pull-request)).
A new push to a pull request cancels the older runs of that pull request. No run for `main`, a release
branch, a tag, the schedule or a dispatch is cancelled.

## PR mutation testing

`PIT changed-source mutation testing` in [gradle.yml](../.github/workflows/gradle.yml) runs
independently of the test lanes after `Build` and the `Python mutation tooling` job,
and reuses that run's compiled output. It adds no dependency to the test, Sonar or deploy lanes.
It analyses every module except `sirix-rest-api` (`run --skip sirix-rest-api`). REST has a job of
its own, `PIT changed-source mutation testing (REST with Keycloak)` (`run --only sirix-rest-api`):
its Keycloak-backed tests are selected like any other, and Gradle starts the module's Docker Compose
Keycloak before PIT and stops it afterwards
([CONV-204](../spec/CONV-conventions.md#conv-204--lane-test-associations)). Each disposition entry
is judged by exactly one job, the one that analyses the module whose compiled classes hold the
entry's class; the job that skips REST also judges entries whose class no module compiles. The pull
request needs both verdicts.
Each job's **55-minute job limit** outlives its analysis with margin; within a job, PIT processes share a **40-minute execution budget**, leaving
room for setup and report upload. Each module may use all the time still left except a
`MIN_MODULE_SECONDS` floor for every module after it. Modules run in name order; a module that
finishes early donates its remainder to those that follow. If the remaining budget cannot
provide that floor for every pending module, it is divided equally among them.

Large changes are **divided** under the limits defined by CONV-207
([CONV-207](../spec/CONV-conventions.md#conv-207--a-mutation-analysis-divided-over-jobs)): `Build`
lists the parts (`pr_mutation.py parts`), one job `PIT analysis of a divided change (<lane> <k>/<n>)`
analyses each (`run --part K/N`, with the whole 40-minute budget), and the mutation job downloads
their evidence and gives the one verdict (`judge --parts DIR`). CONV-207 owns the part ceiling,
overflow rules, complete per-module test selection and evidence-completeness requirements.
To judge a large change locally, run
`select`, then `run --part K/N --output DIR/pr-mutation-part-K` for every part on a copy of the
selection, then `judge --parts DIR --output ORIGINAL_OUTPUT`. Keep its requirement-test
selection identical to the one supplied to each part.

CONV-207 also owns the controller, Gradle and minion memory limits. REST uses one minion;
other modules use two. The configured heap and direct-memory limits total 14 GiB for non-REST
modules, leaving the rest of the 16 GiB Linux runner for JVM native memory and the OS. The
controller terminates on heap exhaustion. The Build job asks the configured PIT task for its
memory settings in
[pr_mutation_build_contract.py](../.github/scripts/tests/pr_mutation_build_contract.py).

A deadline kills the
launcher's process group and detached descendants, then waits for their termination before
artifact reads or the next module. Every invocation uses `--no-daemon`: its fresh, single-use
Gradle daemon is a descendant of that invocation's launcher. Daemon reuse was tried and dropped
because a reused daemon could perform work outside the terminating launcher's ownership, including
before publishing its identity during startup. The statuses of every class analysed before the kill
survive: the lane's controlling-JVM agent drains PIT 1.30.2 analysis units in completion order,
then its `STREAM` listener flushes each delivered class. Without that adapter, PIT waits for
earlier submitted units before invoking any result listener, even when later units have finished.
Result interceptors and listeners still run serially on the reporting thread; the module remains
incomplete analysis. The real-PIT `StreamingDeadlineTest` holds the leading unit open and verifies
that a later killed mutant reaches disk before terminating the run. A stream the reporter cannot
read leaves the deadline as the module's state
and is reported beside it, rather than replacing it. A large diff may need
follow-up focused runs; timeouts and missing evidence are never a clean score. Preserved statuses
still contradict equivalent claims and supersede out-of-lane claims when a test detected the
mutant. A preserved `SURVIVED` status from an unfinished run cannot authorize a disposition:
added matches are reported as not judged and contribute to neither dispositioned count,
including when valid XML was written before a failed or timed-out run ended.

Scope comes from `git diff --diff-filter=ACMRT <base>...<head>`: added, modified and renamed
main Java/Kotlin sources only, excluding deleted files, tests, docs and package/module descriptors.
Both diff revisions must be full hexadecimal commit IDs; option-like values are rejected
before Git runs. Diff paths must be canonical relative paths and selected sources must exist in
the head commit. Literal pathspecs follow `--`; source symlinks cannot escape the module. Every
subprocess uses an argument list with `shell=False`.

A Java source in that diff whose edits are **only comments and white space** is left out of the
**pull-request lane's** selection: it is not mutated and selects no test, so a documentation edit
cannot widen an analysis
([CONV-205](../spec/CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope)). The selector
compares the tokens of the file at the merge base with those of the working tree. White space
inside a string, character literal or text block is part of its token, Unicode escapes are
translated first, and an added, renamed, unreadable or lexically incomplete source counts as
changed code, as every Kotlin source does. One changed token keeps the whole source selected with all
its tests. A comment edited at the end of a code line therefore no longer brings that line's
existing mutants into the verdict, unless the file also changes code. Its dispositions entries are
judged exactly as before, except that only a class whose generated set this run completed can be
told its mutant is gone: neither an entry of a class the lane did not mutate nor one of a module
whose evidence the run rejected is directed to remap or delete it (rule 5 of
[CONV-202](../spec/CONV-conventions.md#conv-202--pr-mutation-verdict-with-dispositions)). The job
summary lists each comment-only source with its number of changed lines, and a module with no other
changed source is not analysed. The
[scheduled full-scope report](#scheduled-full-scope-mutation-report) keeps mutating such a source,
so its pre-existing debt stays measured.

Changed **lines** come from a second diff, `git diff -U0 --merge-base <base> -- bundles/`, whose
base side is the merge base of `<base>` and the checked-out revision and whose new side is the
**working tree** - the exact content `Build` compiled and PIT mutates - so every mapped line
number describes the file that was actually mutated. Rename detection runs over the whole
`bundles/` diff rather than per path, so a renamed-and-edited file contributes only its edited
lines and a pure rename contributes none; deleted lines contribute no new-side line, and a deleted
file (`+++ /dev/null`, excluded from the selection anyway) contributes nothing. Hunks are
attributed through their `+++ b/<path>` header and kept only for already selected sources; a hunk
that precedes any file header, an unparsable hunk header and a path Git had to quote all fail
selection instead of silently reporting a file as untouched. `selection.json` records `modules`
(what to mutate), `changed_lines` (what to judge, one entry per selected source and per
comment-only source, which `modules` omits), `not_built` (the changed sources of bundles the build
does not include, absent when there are none) and `dispositions_base` (the dispositions file at the
merge base, or null when absent); `run` refuses a manifest that does not map every selected source
rather than judging nothing.

The checkout is the PR merge revision, matching `Build`. JVM `SourceFile` attributes map source
files to **exact compiled class names**, including nested/anonymous classes, extra top-level
classes and Kotlin file facades. No prefix glob or whole-module fallback broadens mutation scope.
Unmapped sources fail analysis explicitly (for example a file with no emitted bytecode); justify
these individually in the PR. New Gradle modules need an entry in `MODULES` in
[pr_mutation.py](../.github/scripts/pr_mutation.py): a changed main source of a bundle that
`settings.gradle` builds but `MODULES` does not name fails selection. A changed main source of a
bundle that `settings.gradle` does not name outside its comments, such as `bundles/sirix-gui`, is
never compiled. It fails nothing: `selection.json`, `results.json` and the job summary list its
path as not built, not mutated ([CONV-205](../spec/CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope)).
The lane reads `settings.gradle` only for a source outside `MODULES`, and fails selection when it
cannot read the file or the file names no directory under `bundles/`. Any mention of the directory's
whole name counts as built, whatever the spelling, so `settings.gradle` must spell each directory it
builds and not compute its name.

Test selection is resolved **per changed source** and is never widened to the module suite.
PIT's coverage phase has to execute every class in `targetTests`, and Sirix test classes open
databases during JUnit 5 discovery, so whole-module coverage collection can exhaust the budget
before mutation analysis starts. Explicit `LIFECYCLE_TESTS` associations select dedicated ownership,
worker-fence and callback regressions instead of unrelated package histories.

Test identities come from declared top-level Java/Kotlin type
names and packages, not source
filenames or directories. Discovery does not require compiled test classes. For a source `Foo`
in package `p` the first matching step wins:

1. `p.FooTest` or `p.FooTests`.
2. Any test in the module whose simple name starts with `Foo` - or with `Foo` minus a leading
   `Abstract` or trailing `Impl` - at a word boundary and ends with `Test`, `Tests` or `IT`
   (so `KeyValueLeafPage` reaches `KeyValueLeafPageSlotTest`, but `Page` never reaches
   `PagerTest`).
3. Tests in `p` and its subpackages ending with `Test`, `Tests` or `IT`, only when there are at
   most `PACKAGE_TEST_LIMIT` of them.
4. Otherwise the source is **unmapped**.

Tests that verify the changed source's requirements join these candidates
([CONV-406](../spec/CONV-conventions.md#conv-406--requirement-derived-test-selection)): before the
analysis, `spec_trace.py select` writes `requirement-tests.json` from the chapters' *Code* links,
the `spec: <ID>` tags of the source and the `@Verifies` annotations of the module's tests. A
regression test that cites its requirement therefore needs no association. Derived tests count
toward the same selection cap, so a union above it leaves the source unresolved. The step is
advisory: an input the tool refuses leaves the lane without the file, and the lane then derives
nothing rather than stopping.

To select an existing behaviour test that the name-based rules miss, add an association in
[`.github/mutation-test-associations.toml`](../.github/mutation-test-associations.toml).
[CONV-204](../spec/CONV-conventions.md#conv-204--lane-test-associations) owns the schema,
declared-class ownership rules, validation, test-cap rules and PIT baseline exclusions. The file
also owns the reviewed association inventory. The runner augments selection with its
`CONTRACT_TESTS` release-contract mappings; those mappings count toward the same selection cap.

Mutants are generated **only on the PR's own lines**. The lane writes each module's changed-line
map and activates `+CHANGEDLINES(file[...])`, the interceptor in
[`tools/pit-changed-lines`](../tools/pit-changed-lines) on PIT's tool classpath, which removes
every mutant of the analysed classes whose source file and line that map does not list. The
feature takes that one parameter: CONV-205 derives the census location (`census.jsonl`, beside
the map) rather than configuring a second one, so reporter and interceptor share one path. PIT
1.30.2's parser reads comma-separated feature parameters, and a test pins that behaviour; the
feature still does not take a census parameter. It runs before any sampling - PIT sorts a compound
interceptor pipeline by `InterceptorType` and runs its `CLASSLIMIT` limit as a `FILTER`, and a
test asserts that ordering against the pinned release - and the lane configures no per-class limit
at all, so every mutant on a changed line is analysed and the changed-line counts are a complete
measurement rather than a sample.
[CONV-205](../spec/CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope) owns these rules.

Inspect `report/uninstrumented.tsv` in each module's artifact directory for the class names and
causes recorded by the lane's Java agent.
[CONV-205](../spec/CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope) owns the rules for
the frame-operation limit, unmeasured changed lines and missing instrumentation evidence.

The interceptor records what it removed in `census.jsonl`, beside the map - identity, class,
source file and line, never a status. A record the reporter cannot read names the field at fault
and fails the module, because the interceptor wrote it. The reporter re-derives each census entry's attribution from its own changed-line
index and **fails the run** when one of them is on a changed line, so a defect in the interceptor
cannot silently drop a mutant the verdict reads. Dispositions entries are matched against the
census as well as the report, which keeps existence, staleness and re-identification after a
refactor judgeable without running a single unchanged-line mutant (CONV-202).

**Compiler-generated Kotlin instructions** are not part of the mutation domain. The lane also
activates `+KOTLINGENERATED(file[...])`, a second interceptor in the same tool module, which removes
the mutants of a closed list of instruction shapes the Kotlin compiler emits as null-safety and
coroutine machinery: null-check intrinsic calls (K1), a state machine's entry `throwOnFailure` (K2),
the `COROUTINE_SUSPENDED` comparison after a suspending call (K3) and a returned `Unit.INSTANCE`
(K4). [CONV-205](../spec/CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope) owns the
table and its limits. It removes a mutant only in a class compiled from a `.kt` source and only when
every instruction of the mutant's identity lies on one listed shape, so the close call of `use`, the
unlock of `withLock` and a `throwOnFailure` after a resumption all stay. It runs after the changed-line
restriction and writes every mutant it removes, with its shape, to `generated-census.jsonl` beside
the restriction's census. The reporter lists those mutants per module and per shape, never as
detected or as a score, and fails the run on a record that names no listed shape or a class not
compiled from Kotlin. A dispositions entry that matches such a mutant disposes of nothing: it is
stale, and the action names the shape. `KotlinGeneratedInterceptorTest` compiles fixture sources
with the build's pinned Kotlin release and mutates them with PIT's own engine. It asserts that each
shape is removed and each neighbouring source construct is kept.

This replaced per-class sampling, which cost almost the whole budget on mutants no verdict reads:
on [PR 1353](https://github.com/sirixdb/sirix/pull/1353) 1,098 of 1,132 test-case executions served
unchanged-line mutants, and three surviving return-value mutants on unchanged `commit()` default
methods took 959 of them, while a killed mutant costs about 1.3 test cases. To obtain every mutant
of a class, including those on unchanged lines, omit `-PprMutationChangedLinesFile` from a
focused Gradle rerun using the artifact's `targets.txt`, as in the example below; `prMutationMaxMutations` still
limits such a rerun per class if you ask for it.

A source that resolves to nothing never changes the scope chosen for the other changed sources;
the union of their per-source selections is not truncated. Each source keeps the named, then
related, then package-fallback resolution rules; `PACKAGE_TEST_LIMIT` bounds package fallback,
and a source whose own candidate set exceeds `SOURCE_TEST_LIMIT` is marked `over-limit`,
including named matches and associated tests. The former union cap is removed so collecting
coverage once preserves the tests selected by the former partitions; it no longer bounds coverage
at the cost of dropping another source's tests. Selected names receive a
trailing `*` to include nested classes; other classes sharing that prefix can also match.
When any tests are selected, all classes of the part's assigned sources remain in `targetClasses`;
mutants without coverage from those tests report `NO_COVERAGE`. A source without its own mapping may still be
covered by tests selected for another source. `results.json` records unresolved sources
(`unmapped` or `over-limit`) and every source's resolution kind; the job summary lists unresolved
sources. A module where nothing maps reports state `unmapped` instead of running PIT without a
baseline. This focused selection can omit integration assertions; if a survivor is
already killed by a broader deterministic test, rerun with that test included and link the report.
HTTP property fixtures selected by the lane must support repeated execution in one JVM: each
container start creates fresh completion signals and a live client, and each stop releases that run.
`PropertyFixtureLifecycleTest` executes each affected fixture’s HTTP readiness example twice through the JUnit launcher;
both executions must serve a response from their live server.
Random jqwik/property exploration, the random model oracle, HOT structural properties, soak
suites and methods tagged `benchmark` are excluded from the PR mutation baseline; keep exploration in its normal test lane and
promote discovered seeds to deterministic regressions. The reporter passes the excluded tags to
Gradle (`-PprMutationExcludedTags`) and names them, and any service the module's analysis started,
in each module's summary. No other tag is excluded: REST's Keycloak-backed tests run against the
Keycloak its Docker Compose fixture starts. The weekly curated core PIT task is unchanged.

The `pr-mutation` artifact (`pr-mutation-rest` for the REST job) contains source selection with its changed-line map, exact targets and
test filters, every undetected mutant in `results.json`, HTML/XML reports, logs and `summary.md`.
The job summary lists the comment-only sources left out of the analysis and shows, per module, the
state, the number of mutated classes and test patterns, the unmapped sources, the changed-line
counts that decide the outcome (changed lines, mutants on them, killed, survived, no coverage), the
whole-report killed/total separately from PIT's detected/total score (which includes timed-out
mutants), status counts, up to 100 failing changed-line mutants and - separately and never as a
score - how many mutants the restriction removed, with a pointer to the
[scheduled full-scope report](#scheduled-full-scope-mutation-report) that measures them; the
artifact retains the full census. `results.json` holds `modules` (one
result per module, with that split under `changed` and `unchanged`, its `generated` per-shape counts,
`excluded_tags` and `services`), `dispositions` (with `elsewhere`, the entries the other job judges),
`associations`, `comment_only` (changed-line counts of the sources left out, per module),
`not_built` (the changed sources of bundles the build does not include) and
`partition` (the modules this job analyses, or null for an unsplit run); each module's `changed` lists its `failing`, `dispositioned_equivalent` and
`dispositioned_out_of_lane` mutants. Each module's `unattributed` counts mutants whose source file
never mapped to a changed source (normally zero, since `targetClasses` holds only changed classes).
Setup failures, malformed XML, timeouts and unexplained empty or missing reports are incomplete,
not 100%; the empty-scope evidence rules are defined by
[CONV-205](../spec/CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope).

### Blocking criterion: the PR's own lines

[CONV-202](../spec/CONV-conventions.md#conv-202--pr-mutation-verdict-with-dispositions)
owns the clean-run criterion, including reviewed dispositions; association validation is
specified by [CONV-204](../spec/CONV-conventions.md#conv-204--lane-test-associations).
A mutant sits on a changed line when its `<sourceFile>` and the package of its `<mutatedClass>`
match a changed source and its `<lineNumber>` is in that file's changed-line set; nested,
anonymous and extra top-level classes and Kotlin file facades are therefore attributed to the
file they were compiled from. Use the [disposition helpers below](#reviewed-dispositions) to
inspect claims alongside a local report.

Mutants on **unchanged** lines of the same classes are no longer analysed here: they are generated,
listed in the census and removed before any test runs. They were always advisory - pre-existing
test debt the PR did not introduce, never a reason to fail the job - and they were also where the
budget went, because an undetected mutant has to run every covering test to the end. On
[PR 1354](https://github.com/sirixdb/sirix/pull/1354) all 17 changed-line mutants were killed
while 348 survivors and 2,828 uncovered mutants sat on unchanged lines of the same classes; a
whole-class criterion leaves every larger PR red however completely its own change is tested. That
debt is now measured by the [scheduled full-scope report](#scheduled-full-scope-mutation-report)
and reduced in dedicated work, never by widening a PR. Disposition validation still applies to
entries matching censused mutants (CONV-202).

Incomplete analysis still fails on its own, independently of any line. Empty or missing reports
require the positive completion evidence defined by
[CONV-205](../spec/CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope); an eligible empty
scope judges zero mutants and claims none as killed. The Gradle `mutationThreshold`/`coverageThreshold`
stay at 0, so PIT itself never decides the outcome.

**Known limitation.** Sampling can no longer hide a changed line, since the lane applies no
per-class limit and judges every mutant it generates on one. What remains is that PIT generates no
mutant at all for some changed lines - a declaration, a line its own equivalence filters remove -
so a module can still report `0` mutants judged out of many changed lines. The summary prints a
module's changed-line count beside its changed-line mutant count and its census count, so that
case stays visible rather than silent. Mutant-level staleness of an entry whose mutant sits on an
unchanged line is also outside this lane's reach: the census proves the mutant still exists, and
whether it still survives is answered by a focused rerun omitting
`-PprMutationChangedLinesFile` or by the scheduled full-scope report.

### Scheduled full-scope mutation report

The debt the PR lane stopped analysing is measured once a week instead, by
`PIT full-scope unchanged-line report` in
[verification.yml](../.github/workflows/verification.yml) - the deep-verification workflow, whose
only triggers are its Sunday 04:00 UTC cron and a manual dispatch. It never runs for a pull
request and never decides an outcome;
[CONV-206](../spec/CONV-conventions.md#conv-206--scheduled-full-scope-mutation-report) owns the
rules.

It reuses the lane's selection and reporting with the changed-line restriction disabled and no
per-class limit: its base is the last first-parent commit on the default branch before the window
(`--window-days`, 7 by default), its head is `HEAD`, so its scope is the sources the branch changed
in that window, resolved by exactly the rules above, except that a comment-only source stays in
scope here and is mutated with its tests. Its budget is its own and the PR lane's limits
are untouched. The job summary and the `full-scope-mutation` artifact carry, per class, the mutants
no test detected, and - advisory only - the dispositions entries this complete report proves stale,
which the PR lane's restricted scope cannot judge. A run that did not finish says so; an incomplete
report is not a clean debt report. The weekly curated `:sirix-core:pitest` job in the same workflow
is a different measurement (three correctness-critical classes against their own suites) and is
unchanged.

### Reviewed dispositions

Resolve mutants under [CONV-103](../spec/CONV-conventions.md#conv-103--specification-before-implementation).
For a reviewed disposition, edit
[`.github/mutation-dispositions.toml`](../.github/mutation-dispositions.toml), which includes an
example entry. [CONV-201](../spec/CONV-conventions.md#conv-201--mutation-disposition-record)
owns the schema, equivalence standard and counterfactual evidence requirements;
[CONV-202](../spec/CONV-conventions.md#conv-202--pr-mutation-verdict-with-dispositions)
owns the acceptance and re-confirmation rules, and the one case in which an uncovered mutant may
have an entry: a removed call that ends the JVM, proven by a named test that runs the program in
its own process. Review each added claim in the job summary under
[CONV-203](../spec/CONV-conventions.md#conv-203--disposition-review-abuse-limits-and-refactoring).

After compiling the selected modules and generating PIT reports, use the local helpers below.
Check and remap read the reports without changing files. Counterfactual temporarily applies a
patch and runs the supplied test command before restoring the sources; its supported patch
operations are defined by CONV-201. CI never runs these helpers, and none writes the
dispositions file.

```bash
# Judge entries against local PIT reports as the lane would (stale, re-confirmation, unconfirmed).
python3 .github/scripts/pr_mutation.py dispositions --check --base "$(git rev-parse origin/main)" \
  --report /tmp/pr-mutation/sirix-core/report/mutations.xml \
  --census /tmp/pr-mutation/sirix-core/census.jsonl \
  --census /tmp/pr-mutation/sirix-core/generated-census.jsonl
# Propose new identities for entries a rename, move or edit left stale; review before using.
python3 .github/scripts/pr_mutation.py dispositions --remap \
  --report /tmp/pr-mutation/sirix-core/report/mutations.xml
# Evidence for killed-out-of-lane: the test passes, fails with the injected mutant, and the
# sources are restored byte-identically (SHA-256 checked). Prints the [mutant.evidence] table.
python3 .github/scripts/pr_mutation.py counterfactual --patch mutant.patch -- \
  ./gradlew :sirix-core:test --tests 'io.sirix.SomeAllocationBudgetTest'
```

Pass `--sampled` to `--check` when the reports came from a rerun with a per-class limit, and
`--census /tmp/pr-mutation/sirix-core/census.jsonl` to judge entries whose mutants the lane
removed off the diff exactly as the lane judges them. Census validation failures are printed and
fail the checker; invalid evidence never proves a complete generated set. Valid census-only classes
are included when checking staleness.

Keep the lane artifact layout intact when checking its reports: `results.json` at the output
root, `<module>/report/mutations.xml`, and `<module>/census.jsonl`. The shared evidence loader
reads the matching module's completion and sampling state from that existing manifest. Failed,
timed-out, partial or unknown runs cannot authorize a disposition, and cannot prove a complete
generated set. Standalone XML without matching completion metadata is reported as unknown and
fails the check; its detected statuses still contradict or supersede entries, and remap can
still propose identities. A per-class mutant limit withholds completion-based judgements, including survivor
acceptance and absence-based staleness. Target membership is loaded together
with completeness from each module's saved `targets`, including classes that emitted no mutant;
it is never reconstructed from XML or census identities alone.

Run completion and loaded-evidence completeness are distinct. The helper keeps one module
value recording supplied reports/censuses, whether each was read completely and validly,
and recorded census failures. Report and census paths are resolved against the working
directory before deduplication and grouping, so mixed absolute/relative spellings share one
module value. Its named rejection facts control acceptance, both dispositioned counts, staleness,
empty-scope eligibility and status provenance for rule 1. Census violations reject all
those claims even when PIT exited zero; rule 4 still uses preserved statuses. A restricted run's nonempty report and census must both be supplied;
report-only or census-only input cannot prove an absent identity stale. A missing helper path
is not a supplied empty artifact. The lane can record a known zero count because it clears
artifacts before running; that saved zero count attests that a component contributes no missing
identities. Otherwise omitted components remain unproven. Recorded census failures still fail
the checker even when its census argument is omitted. Missing evidence alone leaves an unmatched
existing entry not judged, without failing it; a changed-line survivor still cannot be accepted
from incomplete evidence. `--sampled` withholds completion-based judgements as well.

Measured churn of pure refactors (PIT 1.25.5 on a four-method sample class whose six surviving
mutants were taken as reviewed entries): a line shift, an extract-method and a method reorder
touch no entry; a rename leaves two entries stale, each remapped to one candidate marked as
keeping its instruction indexes; an instance-to-static move leaves two stale with two
same-mutator candidates each, chosen by line; an edit inside a method requires re-confirming
that method's three entries, and remap re-identifies them. After applying the proposals no
entry fails in any of the six cases.

The reporter itself is mutation-tested with mutmut under the same rules; its per-mutant record
of equivalent survivors is
[`.github/scripts/tests/MUTATION_DISPOSITIONS.md`](../.github/scripts/tests/MUTATION_DISPOSITIONS.md),
including the limits of the historical aggregate after review corrections. A test of the reporter
has to load it under the module name `pr_mutation`: mutmut forwards a call to the mutant only when
the active mutant's module matches the loaded module's, so a file that loads the same script under
another name measures nothing and reports its mutants as surviving.

The job runs on normal `pull_request` events, including forks and Dependabot, with only
`contents: read`, no secrets, no persisted checkout credentials and read-only Gradle caches.
Never use `pull_request_target` or add credentials to run untrusted PR code. Reports are artifacts
and job summaries, so reporting needs no PR write token.

**Required or advisory:** the job is **advisory** by decision. It has `continue-on-error`, so it
reports without gating: its scope is the PR's own changed lines, a red result is normally a
test-quality finding for the author rather than a broken build, and the per-source test mapping
is a heuristic that can legitimately find no test. It stays visibly informational even when
the [CONV-202 verdict](../spec/CONV-conventions.md#conv-202--pr-mutation-verdict-with-dispositions)
fails its analysis step. Once representative PRs meet that criterion, maintainers can set the
repository Actions variable
**`MUTATION_BLOCKING=true`** and require both `PIT changed-source mutation testing` and
`PIT changed-source mutation testing (REST with Keycloak)` in branch protection. That single switch removes job-level tolerance; the reporter already applies the
CONV-202 verdict. Revert the variable to restore informational rollout while investigating an
infrastructure failure.

Local reproduction (JDK 25; compile the selected modules' `classes testClasses` first):

```bash
python3 -B -m unittest discover -s .github/scripts/tests -p 'test_pr_mutation*.py'
python3 .github/scripts/pr_mutation.py select \
  --base "$(git rev-parse origin/main)" --head "$(git rev-parse HEAD)" --output /tmp/pr-mutation
python3 .github/scripts/pr_mutation.py run --output /tmp/pr-mutation --seconds 2400
# Add --blocking to enforce the clean-run criterion locally (CONV-202, CONV-204).
# Without --only/--skip one run analyses every module and judges every entry. The REST module
# needs Docker for its Keycloak; a machine without Docker can rerun REST's offline tests alone
# by adding -PprMutationOfflineOnly=true to a Gradle rerun as below. The lane never does that.
```

For a broader deterministic test selection, reuse the artifact's `targets.txt` and run:

```bash
./gradlew :sirix-core:pitest -PprMutationModule=sirix-core \
  -PprMutationTargetsFile=/tmp/pr-mutation/sirix-core/targets.txt \
  -PprMutationTests='io.sirix.utils.NamePageHashTest*' \
  -PprMutationReportDir=/tmp/pr-mutation-expanded
```

That rerun passes no `-PprMutationChangedLinesFile`, so it mutates every line of its targets.
Omitting the map is the sole control for unrestricted analysis. Add
`-PprMutationMaxMutations=<n>` to sample such a rerun per class; the lane itself passes the map
and applies no per-class limit.

The opt-in [Gradle configuration](../gradle/pr-mutation.gradle) uses the existing
[Gradle PIT plugin](https://gradle-pitest-plugin.solidsoft.info/) and versions, and adds
`tools/pit-changed-lines` to PIT's own `pitest` tool classpath. The existing query/Kotlin CI job
executes `:sirix-pit-changed-lines:test`, including its adversarial tests and ordering proof
against the pinned PIT release, without allocating another runner.

Each module is analysed by one PIT invocation per part, collecting coverage over its own target
classes with the complete module test selection each time. In the joined-format analysis at
[the storage-format pull request](https://github.com/sirixdb/sirix/pull/1740), run 52847654406,
all finished core parts collected coverage in 898–1,239 seconds and exhausted the 4 GiB
controller before running a mutant. They each still targeted 413 classes with 420 test patterns.
PIT 1.30.2 derives its coverage agent's filter from `targetClasses`, independently of the
changed-line interceptor. `CoverageData` holds sets of tests per covered block plus class coverage,
then materialises an additional list of block and test-name associations for export after logging
that coverage has completed. Partitioning the mutant lines alone leaves that cost intact.
The lesson is to bound both the mutation domain and the instrumentation domain when dividing an
analysis, and retain every selected test so that a test chosen for another source can still kill
a mutant of this part. A deadline or an exhausted heap is always an incomplete analysis. The single-use daemon described [above](#pr-mutation-testing) uses the heap
limit owned by [CONV-207](../spec/CONV-conventions.md#conv-207--a-mutation-analysis-divided-over-jobs),
rather than the workstation-sized heap in `gradle.properties`.
The PR mutation job uses the Build job's Error Prone compiler
inputs and restores its compiled output plus project-local Gradle task history. The existing
output cache remains shared as before; a separate PR-only history archive supplies `.gradle`
and `**/.gradle` only to the mutation consumer, so the other restores remain unchanged. Matching
inputs and history keep compilation up to date; this pull request's own CI task outcomes provide
the evidence of reuse and its effect, with no measured saving claimed here.

Follow-up outside this change: the core/query test, Sonar and REST output-cache consumers still
omit the producer's Error Prone setting, so their compiler inputs differ. Their restores and
compiler policy are unchanged. Platform lanes also keep their existing compiler/cache policy;
they currently compile cold rather than restore the Linux output archive. The scheduled mutation
job compiles its own output with matching inputs in the same job and restores no Build archive.

Minions reuse each module's final `test` task `opens`/`exports` and system properties, including
late native-image properties and values containing commas or whitespace. The
[Gradle configuration](../gradle/pr-mutation.gradle) owns the encoding for PIT's comma-separated
CLI and Java launcher argument file; those arguments remain intact across both transports.

## Private text gate

`Private text gate` in [gradle.yml](../.github/workflows/gradle.yml) refuses private text in what
a pull request **adds**. Work done with local tooling leaves traces that belong to the machine a
change was written on rather than to the repository: absolute user directories, pooled worktree
paths, task data directories, and the vocabulary of the tooling itself. Published history is
permanent, so the cheapest place to stop them is the pull request that would add them.

[`private_text_gate.py`](../.github/scripts/private_text_gate.py) owns the rules as requirements
**PTG-101 to PTG-109** in its module docstring, and
[`tests/test_private_text_gate.py`](../.github/scripts/tests/test_private_text_gate.py) has one
test class per ID. In short: an added line may not hold an absolute user directory followed by a
name (`/home/<name>`, `/Users/<name>` and the drive-letter `Users` spelling, `file://` URLs
included); a change may not add a file under the top-level `data/` directory; and an added line
may not hold a term of [`.github/private-text-terms.txt`](../.github/private-text-terms.txt),
matched case-folded with every non-alphanumeric character dropped - whitespace included - so no
hyphenated, underscored, capitalised or spaced spelling slips through while another is refused. The pull request's own title
and body are scanned as added text as well.

What the gate does **not** do is relitigate history: it reads only the lines added against the
merge base with the target branch, the paths the change creates, and the title and body. An
occurrence already in the repository, and a line the change does not touch, never fail. Removing
what is already there is a separate, reviewed change. What is judged is committed content, not the
working tree, and a file that moves is new at its new path - the conservative reading, because the
check then cannot miss a line that moves into a new file, and the allow-list is the escape when a
move really carries old text. Angle brackets keep documentation readable:
`/home/<name>` is a placeholder, not a path. The vocabulary normalization, by contrast, is
deliberately aggressive: it drops whitespace too, so one term covers every spelling of it and a
new line that writes a term as two words is refused like the term itself. The allow-list is the
escape for the false positive that aggression can produce.

The gate fails **closed**. A base commit that is not a full lowercase commit ID, a git invocation
that fails, an unresolvable merge base, a diff or title/body file that is not valid UTF-8, a
missing or empty term file, and a malformed allow-list line each exit 2 with a message naming the
cause, because a check that cannot read its input has not cleared it. A file git reports as binary
has no scannable lines: it is skipped explicitly and listed by path. Every run prints the surface
it saw - files, added lines, added paths, skipped binaries - so a scan that saw nothing cannot be
mistaken for a clean result. That mistake is the one this design is built against: a gate that
scans an empty diff passes everything, which is why PTG-109 plants every shipped term and every
path shape into the scanned surface and requires the check to fail.

Each hit is reported as `<path>:<line>: <rule ID> <reason> (matched: <token>)` and as a GitHub
annotation on that file and line; only the matched token is echoed, never the rest of the line.
The one escape is [`.github/private-text-allowlist.txt`](../.github/private-text-allowlist.txt):
exact `<path> <token>` pairs, one occurrence each, reviewed in the pull request that needs them.
There is no pattern, no directory and no rule-wide skip, and an entry that suppresses nothing is
reported. The term file and the allow-list file are the rule rather than content, so their own
lines are not scanned - change them and a reviewer sees a rule change, which is the point.

The job runs on `pull_request` events only, with `contents: read`, no secrets and no persisted
checkout credentials. Its tests run in the `Python mutation tooling` lane with every other
repository Python suite, and the script is itself mutation-tested with mutmut under the rules of
[CONV-201](../spec/CONV-conventions.md#conv-201--mutation-disposition-record); the per-mutant record
is [`MUTATION_DISPOSITIONS_PRIVATE_TEXT_GATE.md`](../.github/scripts/tests/MUTATION_DISPOSITIONS_PRIVATE_TEXT_GATE.md).
Locally:

```bash
python3 -B -m unittest discover -s .github/scripts/tests -p 'test_private_text_gate.py'
python3 .github/scripts/private_text_gate.py check --base-sha "$(git rev-parse origin/main)"
```

## Specification traceability

`Specification traceability` in [gradle.yml](../.github/workflows/gradle.yml) runs
[`spec_trace.py`](../spec/tools/spec_trace.py) on every pull request and every push to `main`
([CONV-401 to CONV-406](../spec/CONV-conventions.md#conv-401--requirement-references)). A test
cites the requirement it verifies, and code may cite the requirement it implements:

```java
@Test
@Verifies("TXN-307")          // io.sirix.spec.Verifies; repeat it for a second requirement
void aFailedCleanupIsNoFailedCommit() { ... }
```

In Kotlin the form is the same. In a Python test it is the comment line `# @Verifies("CONV-402")`
above the class or method; in code, `spec: TXN-307` inside any comment. The citation has to carry a
test - a test method, or a type that declares or nests one, and for a Java or Kotlin type one it
inherits - because nothing else ever runs; anywhere else it is reported as a malformed reference.
A test annotation of this repository that carries `@Test` counts as one.

The report has four parts, in the job summary and in the `spec-trace` artifact:

- **Unmapped:** every MUST no test cites.
- **Partial:** requirements whose tests run only in an opt-in lane (scheduled, dispatched or
  release), or in none, with the reason: disabled, a system property no lane sets, a condition no
  static reading decides. They are not `enforced`. The classes are defined in
  [CONV-403](../spec/CONV-conventions.md#conv-403--lane-classification-of-a-mapped-test).
- **Defects:** a citation of an ID no chapter defines, or a retired or malformed one, a duplicate
  ID, a requirement without one of its fields, a dead link or ID in a document, a status that
  contradicts the trace table, an `enforced` claim without a default-lane test, a broken waiver.
  A defect makes the check exit 1.
- **Touched requirements:** the full text of each requirement the changed files belong to, so that
  a review has the contract next to the diff.

The report reads sources only. A test in a default lane is not proof that it passed. The reading
of a lane is static: of an `if` only a comparison `github.event_name == '<event>'` is read.
Every other condition - `github.event_name != '<event>'`, a job output such as
`needs.Build.outputs.sonar-enabled`, an input, a repository variable - counts as unconditional, so
a step or job it guards still reads as a default lane even though a pull request from a fork skips
it ([CONV-403](../spec/CONV-conventions.md#conv-403--lane-classification-of-a-mapped-test)).

**Report-only, and the switch.** A failing check shows as a failed step and as annotations; the job
stays green. The repository variable `SPEC_TRACE_BLOCKING=true` makes it blocking, and then every
unmapped MUST without a waiver fails too. The maintainer sets it once every unmapped MUST is in
[`spec/waivers.yml`](../spec/waivers.yml) with the issue that will close it, that file says
`backlog: closed` on `main`, and `check --blocking` passes there
([CONV-405](../spec/CONV-conventions.md#conv-405--report-only-rollout-and-the-switch-to-blocking)).
The waiver file may only shrink after that: a new requirement arrives with its test.

```bash
python3 spec/tools/spec_trace.py check                                  # the whole report
python3 spec/tools/spec_trace.py check --base-sha "$(git rev-parse origin/main)" --output /tmp/trace
python3 -B -m unittest discover -s spec/tools/tests -p 'test_*.py'      # needs PyYAML and Hypothesis
```

The tool is mutation-tested with mutmut; the record is
[`MUTATION_DISPOSITIONS.md`](../spec/tools/tests/MUTATION_DISPOSITIONS.md).

## Document references

The last step of the `Specification traceability` job runs
[`doc_references.py`](../.github/scripts/doc_references.py) over every Markdown document at the root
of the repository and below `docs/`, `spec/` and `changelog.d/`. It blocks, and it has no list of
exceptions. It refuses:

- a line number after a source file ([CONV-106](../spec/CONV-conventions.md#conv-106--documents-cite-code-by-symbol)):
  write the symbol, `path/File.java#member`; name code that has been removed as `File.member`;
- a cited file or symbol that does not exist, or a path that fits more than one file;
- a link to a file or a heading that does not exist
  ([CONV-107](../spec/CONV-conventions.md#conv-107--links-between-documents-lead-somewhere)).

```bash
python3 .github/scripts/doc_references.py check      # needs PyYAML; `just doc-references` does the same
```

The check proves that a symbol exists, not that the sentence about it is still true. The record of its
mutation test is
[`MUTATION_DISPOSITIONS_DOC_REFERENCES.md`](../.github/scripts/tests/MUTATION_DISPOSITIONS_DOC_REFERENCES.md).

## Frozen format corpus

The corpus is a set of small stores that a later release has to read as 1.0 did. The requirements are
[FMT-208](../spec/FMT-disk-format.md#fmt-208--composite-formats-and-codecs) and
[FMT-405](../spec/FMT-disk-format.md#fmt-405--inventory-of-the-frozen-corpus) to
[FMT-408](../spec/FMT-disk-format.md#fmt-408--the-freeze-and-the-frozen-files). It is not frozen yet:
until then the test writes the stores with the current code and reads them back.

- **You add a form to the format** (a page kind, a codec, a setting, an index kind): the test names
  it. Add a row to the [inventory](../spec/FMT-corpus-inventory.md), and when no member holds the
  form yet, a script to `CorpusMembers`.
- **You change the bytes of a form before the freeze**: nothing to do. The scripts state operations.
- **After the freeze**, a failure of the test means that the change breaks stores of an earlier
  release. The archives are never regenerated; the job *Frozen format corpus* refuses it.

```bash
# The corpus: inventory against code and stores, answers against the recorded ones, two runs compared
./gradlew :sirix-core:test --tests 'io.sirix.format.corpus.*'
# The digests of every generated file, to compare two machines; format-corpus.yml does it weekly
./gradlew :sirix-core:formatCorpusDigest -PcorpusDigests=/tmp/corpus.txt
# Once, by the maintainer, when the format is final and no row of the inventory is open
./gradlew :sirix-core:freezeFormatCorpus -Prelease=1.0
# The guard of the frozen files
BASE_SHA="$(git rev-parse origin/main)" python3 .github/scripts/frozen_corpus.py check
```

A second reader in Python, [`tools/format-reader`](../tools/format-reader/README.md), shares no code with
the engine. The `Python mutation tooling` job runs its test on the compatibility store of FMT-403, without
counting its coverage. Run it over generated members when a form is added: it refuses what it does not know.

```bash
python3 -B -m unittest discover -s tools/format-reader/tests -p 'test_*.py'
FORMAT_CORPUS=<directory of members> python3 -B -m unittest discover -s tools/format-reader/tests -p 'test_*.py'
```

[`tools/record-page-decoder`](../tools/record-page-decoder/README.md) tests the text of FMT-250 to FMT-259 and FMT-292 to FMT-297: its author
saw only that text. Run it over the members when the text or the inside of a record page changes.

```bash
python3 -B -m unittest discover -s tools/record-page-decoder/tests -p 'test_*.py'
python3 tools/record-page-decoder/compare.py <directory of members>
```

## Evidence manifest

`Evidence manifest` in [gradle.yml](../.github/workflows/gradle.yml) binds evidence that is not a
CI check to the commit it was produced on. A pull request may carry manifests under
`.github/evidence/`: JSON files whose entries each name a command (with its exit status), a timed
run of the results ledger, or a fail-before proof, and the full commit it ran on. The job judges
the manifests the pull request adds or changes against the pull request's **head** (not the merge
revision): an entry is fresh when it was produced on the head, or on a commit that differs from it
only in neutral paths - `docs/`, `changelog.d/`, `.github/evidence/`, Markdown outside source
trees, and Java or Python files whose tokens without comments are unchanged. Anything else makes
the entry stale and the job red, naming every path that is not neutral. A pull request without a
manifest passes.

[`evidence_manifest.py`](../.github/scripts/evidence_manifest.py) implements
[CONV-307](../spec/CONV-conventions.md#conv-307--evidence-manifest-and-its-freshness-check), and
[`fail_before.py`](../.github/scripts/fail_before.py) implements
[CONV-308](../spec/CONV-conventions.md#conv-308--mechanical-fail-before-proof): a named regression
test must pass at the head and fail at the merge base with only the head's test sources applied, and
a run that leaves no JUnit results (a compile failure, a filter that matches nothing) is no
failure. The job executes nothing from a manifest; cheap commands are re-run by `check --rerun` on
the operator's machine - it executes the commands the manifest names, so run it only where you
would build the change itself - and timed runs are never re-run, only compared by commit and, where the
ledger is readable, against its run row. Both scripts fail closed (exit 2) on input they cannot
judge, and treat their command line as untrusted
([CONV-309](../spec/CONV-conventions.md#conv-309--command-line-input-of-the-evidence-scripts)): a
revision must be a commit ID or an allow-listed ref name and reaches git after `--end-of-options`, a
manifest must lie inside the repository, and a ledger inside the repository or the ledger state
directory `${XDG_STATE_HOME:-$HOME/.local/state}/sirix-bench/`, each judged after links resolve. Their tests run in the `Python mutation tooling` lane, and both are mutation-tested with
mutmut; the record is
[`MUTATION_DISPOSITIONS_EVIDENCE.md`](../.github/scripts/tests/MUTATION_DISPOSITIONS_EVIDENCE.md).
The workflow for contributors is in
[DEVELOPMENT.md](DEVELOPMENT.md#evidence-that-is-not-a-ci-check). Locally:

```bash
python3 -B -m unittest discover -s .github/scripts/tests -p 'test_evidence_manifest.py'
python3 -B -m unittest discover -s .github/scripts/tests -p 'test_fail_before.py'
python3 .github/scripts/evidence_manifest.py check --base-sha "$(git rev-parse origin/main)"
```

## Public API manifest

`:sirix-api-manifest:test` runs in the `Test query, Kotlin, and PIT tooling` job. It reads the class
files of `sirix-core` and `sirix-query` and fails when
[`JAPI-stable-api-manifest.md`](../spec/JAPI-stable-api-manifest.md) differs from them, naming each
type and member
([JAPI-119](../spec/JAPI-java-api.md#japi-119--the-inventory-is-generated-from-the-compiled-classes)).
After a change to a listed type, or a new public type in a package that users import from:

1. Ask whether the member is meant to be public API. If the maintainer has decided, give it a tier in
   [`JAPI-api-tiers.txt`](../spec/JAPI-api-tiers.txt), whose header explains the format. If not, leave
   it out, and the manifest shows it as `undecided`, or propose a tier with the remark "proposed" and add
   its price to the [list of proposals](../spec/JAPI-stable-api-manifest.md#proposed-tiers-japi-109).
2. Run `./gradlew :sirix-api-manifest:updateApiManifest` and commit the result.

A merge conflict in the generated part needs no reading: take either side and run the command again.

The same test compares the build with each release frozen in `spec/api-baseline`
([JAPI-120](../spec/JAPI-java-api.md#japi-120--freezing-a-release-and-comparing-later-ones-with-it)),
with japicmp and the tiers of that release. There is none before 1.0, so it compares nothing. The
maintainer freezes a release with

```bash
./gradlew :sirix-api-manifest:freezeApiBaseline -PapiBaseline=1.0.0
```

and commits `spec/api-baseline/1.0.0`. The command refuses while a declaration is undecided or a stable
signature exposes a type without a tier. An approved break is one line of `approved.txt` in that
directory: the line the check reports, ` -- ` and the reason. The PR mutation lane does not mutate
`tools/`; mutate the tool with `:sirix-api-manifest:pitest` and the properties of
[PR mutation testing](#pr-mutation-testing).

## DCO sign-off check

`DCO sign-off` in [dco.yml](../.github/workflows/dco.yml) requires every commit of a pull request
to carry a `Signed-off-by: Name <email>` trailer whose email is the commit's author email, compared
case-insensitively. The sign-off certifies the [Developer Certificate of Origin](../DCO) for that
commit; [Sign your work](../CONTRIBUTING.md#sign-your-work) explains it to contributors. The rules
are DCO-2 to DCO-8 in the docstring of
[`dco_signoff.py`](../.github/scripts/dco_signoff.py).

The check reads every commit reachable from the pull request's head and not from its base, with
git's own trailer parser, so a sign-off counts only where `git commit -s` puts it: in the trailer
block at the end of the message. Merge commits are skipped and counted. Commits by the maintainer
and by the dependency and automation bots are exempt: by author email, or by the GitHub account the
API attributes the commit to, which is looked up only for a commit that is otherwise failing.
Exemption follows attribution, which whoever writes a commit controls, so it spares the
maintainer's and the bots' own work and is not a security boundary; review decides who wrote a
commit, and a `.mailmap` in the pull request is never applied. Each failing commit is reported as an
annotation with its short SHA, subject and reason, followed by the commands that fix it. Input the
check cannot judge - a malformed commit ID, a failing git call, an unanswered account lookup - fails
closed with status 2, and every run prints how many commits it checked and how each was judged.

The job runs on `pull_request` only, never `pull_request_target`, with `contents: read` and no
persisted checkout credentials; its read-only token is used only for the account lookup. Like every
check that runs on `pull_request`, a pull request can change the check itself: such a change is a
change to the rule and is reviewed as one. Its tests run in the `Python mutation tooling` lane with
every other repository Python suite, and the script is mutation-tested with mutmut under the rules
of [CONV-201](../spec/CONV-conventions.md#conv-201--mutation-disposition-record); the per-mutant
record is [`MUTATION_DISPOSITIONS_DCO_SIGNOFF.md`](../.github/scripts/tests/MUTATION_DISPOSITIONS_DCO_SIGNOFF.md).
Locally:

```bash
python3 -B -m unittest discover -s .github/scripts/tests -p 'test_dco_signoff.py'
python3 .github/scripts/dco_signoff.py check --base-sha "$(git rev-parse origin/main)" \
  --head-sha "$(git rev-parse HEAD)" --repository sirixdb/sirix
```

## HOT leaf encoding release acceptance

Use the [paired read and allocation gate](../bundles/sirix-benchmarks/scripts/HOT_LEAF_CODEC_GATE.md)
for a change to FMT-210, FMT-211, FMT-217 or FMT-233 through FMT-236. Score the leaf read endpoints
individually against the recorded main baseline. Apply the zero-allocation criterion on
the JVM and native image. Record which paths the allocation counters cover.
Run the existing [work budgets](#running-the-layers) with their existing bounds.

Once the leaf endpoints pass, run the SH1 t250k and t1M read legs
with warm reads, a fresh process with a warm OS cache, and device-cold
reads. Follow with JSONBench and ClickBench read legs at 10M. Assess
each projection payload category proposed for default outer compression.
Record the category, its paired result and the writer setting in the
change review before enabling the policy. On equivalent datasets and
revision histories, total stored bytes must fall below main. Report
bytes and percentage changes for the whole store and by page kind. Count the lanes of the leaves with
the [leaf census](../bundles/sirix-query/bench/hot-leaf-bytes/README.md).

Run the HOT eviction reconstruction sweeps with keys that give both key forms
([FMT-234](../spec/FMT-disk-format.md#fmt-234--hot-leaf-key-section)). Compare stable
historical reads and reconstructed keys, values and postings with
an independent non-evicting oracle.

## Running the layers

The normal core test task also runs `ValidTimeDisabledLookupCacheTest` in a separate JVM with
`sirix.hotLookupCache.maxEntries=0`, since the buffer manager reads that setting once at startup.
It checks fresh interval roots and all companion postings after truncation reuses a revision number,
and the surviving historical revision, under all four versioning types. Run it alone with
`./gradlew :sirix-core:validTimeDisabledLookupCacheTest`; enabled-cache tests retain their usual settings.
The normal core task also runs the allocation suites selected by
[`dictionaryReadViewAllocationTest`](../bundles/sirix-core/build.gradle) in a separate JVM so
inline Mockito mocks in other suites cannot affect their allocation measurements. Run that fork
alone with `./gradlew :sirix-core:dictionaryReadViewAllocationTest`. It carries the bounded
allocation budgets: the dictionary read view, the HOT bound seek, the name-index
recheck and the page envelope, with blocking compilation (`-Xbatch`) so warmup completes before
their bounds are measured on slower ARM runners.

The XML load budget and the paired HOT sibling-read and unchanged-put budgets run in `zeroAllocationBudgetTest` instead:
their exact arm equality must exclude one-off top-tier compile-request allocations as well as mocks.

The exact-zero allocation budgets of [CONV-306](../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets)
run in two further forks, both also started by the normal core task:
`./gradlew :sirix-core:zeroAllocationBudgetTest` has no top compilation tier
(`-XX:TieredStopAtLevel=1`), and `./gradlew :sirix-core:topTierAllocationBudgetTest` keeps a top tier
that compiles in the requesting call, for the suites whose zero, or whose sibling budget in the same
JVM, holds only in top-tier code. CONV-306 carries the inventory of which suite is in which fork and
why, and its instrument refuses any other JVM, so a suite run outside its fork fails and says so.
`:sirix-query:topTierAllocationBudgetTest` is the same for the scans of row pages (FMT-279).
For only the HOT commit allocation checks, add
`:sirix-core:topTierAllocationBudgetTest --tests 'io.sirix.index.hot.HOTCommitAllocationBudgetTest'`;
the [HOT specification §2.6](HOT_INDEX_SPECIFICATION.md#26-partial-keys-and-routing) owns their
allocation contract. The zero-allocation fork also selects the MEM allocation suite; the
[MEM chapter](../spec/MEM-memory-pool.md) owns its evidence status and
[MemSteps](../bundles/sirix-core/src/test/java/io/sirix/cache/MemSteps.java) owns its enablement.
Both forks' JVM arguments pin the object layout required by
[`FrameReuseAllocationBudgetTest`](../bundles/sirix-core/src/test/java/io/sirix/cache/FrameReuseAllocationBudgetTest.java)'s
fixed handle allowance; keep those arguments when running that suite separately.

The normal core task also runs `:sirix-core:hotLeafNarrowVectorAllocationTest`, a clean
HotSpot C2 fork with `-XX:MaxVectorSize=16`. Its JVM arguments unlock experimental
options before disabling JVMCI; verify this fork on the CI Temurin JDK as well as
the workstation JDK, since invalid ordering prevents any test from running.
It holds leaf writing, loading and selection to
the bytes the former slot form allocated, and checks both cached lookup overloads against unsigned key ordering
and zero allocation for byte, short and int partial keys. It holds the routing through an indirect
page to the same zero (`HOTNodeLookupAllocationTest`) and runs the commit budgets of
`HOTCommitAllocationBudgetTest`, whose folded graph is 64 bytes smaller at this width because the
page owns no gather shuffle; its arguments therefore pin the object layout as both forks above do.
The normal-width clean fork also runs those lookup cases, so narrower-vector coverage does not
replace wider-vector coverage.

A processor without 256-bit vectors runs another form of the HOT kernels
([CONV-310](../spec/CONV-conventions.md#conv-310--kernels-with-a-pinned-vector-width)).
`:sirix-core:hotNarrowVectorEquivalenceTest`, also started by the normal core task, runs the suites
that define the kernels' answers with 16-byte vectors; `test` runs them at the machine's width.
`python3 .github/scripts/pinned_vectors.py` checks the sources: a file that pins a vector species uses
the shared decision, and no guard compares the size of a pinned species with a constant. Its unit
tests run it over the repository in the Python tooling job, and
[`MUTATION_DISPOSITIONS_PINNED_VECTORS.md`](../.github/scripts/tests/MUTATION_DISPOSITIONS_PINNED_VECTORS.md)
records its surviving mutants.
`HotPartialKeyKernelBenchmark` holds the forms of these kernels side by side, and the workflow
`hot-kernel-bench.yml`, started by hand, prints their ratios to the plain loop on hosted AArch64 and
x86-64 machines.

The normal core task also runs `StorageEpochStoreIdentityTest`,
`StorageEpochDifferentialTest` and `StorageEpochFsstInlineDecisionTest` in a separate JVM
with deterministic codec selection (`sirix.codecBakeoff.probeInterval=1`). Run them alone with
`./gradlew :sirix-core:storageEpochStoreIdentityTest`. They compare rotating and
never-rotating transactions, including persisted page bytes in the identity suite
and seeded edits across storage, compression and dictionary lanes in the differential
suite, with cold-reopen checks. The inline-decision suite pins the hash kind and checks that
FSST-encodable values make the same inline-or-carrier decision and keep the same table binding
across spilling epochs and the async-flush import mode; `-Dsirix.test.inlineDecision.seed=<n>`
adds one exploratory seed. The identity suite inherits the JVM hash default, so also run it with
`-Dsirix.hashType=ROLLING` when touching epoch or FSST code to cover the hashed configuration.

```bash
# Generative + oracle + regression tests (fast, part of the normal test task)
./gradlew :sirix-core:test --tests 'io.sirix.property.*' \
                           --tests 'io.sirix.diff.JsonDiffSerializerStaleTupleRegressionTest'

# Concurrency invariant harnesses
./gradlew :sirix-core:test --tests 'io.sirix.access.trx.RevisionEpochTrackerWatermarkSafetyTest' \
                           --tests 'io.sirix.cache.ShardedPageCacheInvariantStressTest'

# HOT structural property test, default lane: runs with the normal test task, one test per index
# kind, every seed's stream under all four versioning types. A step is one operation of the stream,
# so a bulk posting run (the M and X operations) is checked once it has written every node key, not
# between them. After every operation it runs the structural validator, the full ordered slot walk
# against the reference and compares every one of the reference's keys with what the index answers.
# For CAS/VALIDTIME, the slot walk checks physical order but compares base chunks with the reference:
# delta slots must belong to a reference chunk or a base proven empty through the public posting
# view. Such empty bases can remain physical until a fold. The validator reuses resolved pages and
# decoded leaf keys only within one read-only pass; every later pass resolves current pages again.
# These representation and reuse rules apply to both lanes without changing their check cadence.
# A revert is followed by those same checks of the writer it rebound to the earlier revision, every
# commit checks the new revision that way through the reader, and every cold reopen re-checks every
# historical revision from disk. Nothing else is sampled;
# -Dsirix.hot.property.ops=N / .seeds=N / .seed=N resize or pin it.
./gradlew :sirix-core:test --tests 'io.sirix.index.hot.HOTStructuralPropertyTest.pathIndex'
# Heavy lane: every index kind with a longer seeded budget (each seed again under all four versioning
# types), sampling for reach instead. A mutation whose last handler merged or removed in place checks
# its touched key alone, except at zero-based stream positions divisible by 32. At those positions,
# after every other mutation handler, and after every successful revert, it also runs the structural
# validator, full ordered slot walk and a sampled lookup pass. The position counts all operations,
# including commit/revert/reopen; a bulk run still checks only after its last node key.
# Sampled writer and reader lookup passes target 16 keys using stride max(1, floor(size / min(16,
# size))) for a nonempty reference, rotating the offset modulo that stride each pass. Rounding can
# select more than 16 keys; stride 1 checks all keys. Every commit checks structure and slot order for
# the new revision, plus three rotating older-revision checks when an older revision exists (these
# can repeat). Every 8th commit requests exhaustive new-revision values and its logical iterator,
# where provided; other revision checks sample values. A cold reopen checks structure and
# slot order for every revision, all values for the newest, and sampled values for older revisions.
# Records each shrunk failure with its case configuration, including eviction and frame poisoning
# (-Dsirix.hot.property.kinds=CAS,PATH,NAME,VALIDTIME,PROJECTION narrows it)
./gradlew :sirix-core:test --tests 'io.sirix.index.hot.HOTStructuralPropertyTest.extendedBudgetAcrossEveryKind' \
                           -Dsirix.hot.property.collect=true -Dsirix.hot.property.heavy.seeds=8 \
                           -Dsirix.hot.property.heavy.ops=15000 -Dsirix.hot.property.failureDir=/tmp/hot-property
# Replay one recorded failure under its recorded checks and adversarial settings. The CaseConfig
# header parser in HOTStructuralPropertyTest owns the format and legacy defaults.
# -Dhot.diag.validationDump=true makes the writer's post-publication validator describe the node
./gradlew :sirix-core:test --tests 'io.sirix.index.hot.HOTStructuralPropertyTest.replayRecordedFailure' \
                           -Dsirix.hot.property.replayFile=/tmp/hot-property/hot-property-failures/failure-cas-1-full.txt \
                           -Dhot.diag.validationDump=true

# Work budgets (includes TemporalAggregateCatchUpWorkBudgetTest for lag 0, 1, 8, 16, 17 and folded lag 64)
# Add -Dsirix.workBudget.print=true -i to print every captured counter table
# The query test task also runs BitemporalLoaderBudgetTest in a clean JVM without a top-tier
# compiler (CONV-306), via :sirix-query:bitemporalLoaderAllocationTest, and
# StoredDateTimeAllocationBudgetTest and GroupTableAllocationBudgetTest (QRY-206) the same way via
# :sirix-query:zeroAllocationBudgetTest; run either task alone to isolate it. See CONV-306 for the lane each budget names and checks.
# It also runs the planned QRY-502 RegionPredicatedAggregateAllocationBudgetTest in a clean JVM
# with escape analysis and the Graal JIT off, via :sirix-query:regionPredicatedAggregateAllocationTest.
# The core test task runs the TXN-907 clause 5 DescendantCountAllocationBudgetTest the same
# way, via :sirix-core:descendantCountAllocationTest, and DescendantCountWorkBudgetTest with the
# other count tests. StreamingImportReReadBudgetTest (TXN-904) is planned until step 3 of
# CountSteps lands; -Dsirix.counts.planned=run runs it now.
# The classes named one by one assert engine work from outside the budget packages (CONV-301).
./gradlew :sirix-query:test --tests 'io.sirix.query.budget.*' \
  --tests 'io.sirix.query.json.IndexedArrayPositionTest' \
  --tests 'io.sirix.query.scan.RowScanWorkBudgetTest' \
  --tests 'io.sirix.query.TemporalAggregateBoundPresenceTest' \
  --tests 'io.sirix.query.scan.WhereConditionWorkBudgetTest' \
  --tests 'io.sirix.query.scan.MaskedColumnsOfArraysWorkBudgetTest' \
  --tests 'io.sirix.query.bench.bitemporal.BitemporalTemporalAggregateTimestampTest' \
  --tests 'io.sirix.query.compiler.translator.BucketedSideReuseInterleavingTest' \
  --tests 'io.sirix.query.function.jn.temporal.ValidTimeAdmissionTest' \
  --tests 'io.sirix.query.function.jn.temporal.ValidTimeContainerMoveQueryTest'
./gradlew :sirix-core:test --tests 'io.sirix.budget.*' \
                           --tests 'io.sirix.index.hot.HOTStoredRouteWorkTest' \
                           --tests 'io.sirix.index.hot.page.HOTFragmentMergeWorkTest' \
                           --tests 'io.sirix.index.projection.*WorkBudgetTest' \
                           --tests 'io.sirix.page.*WorkBudgetTest' \
                           --tests 'io.sirix.index.interval.ValidTimeScanWorkTest' \
                           --tests 'io.sirix.access.trx.node.WriterCatalogueHandoffTest' \
                           --tests 'io.sirix.access.trx.node.*AllocationBudgetTest' \
                           --tests 'io.sirix.access.trx.page.RefusedOverflowLeafTableTest' \
                           --tests 'io.sirix.index.projection.ProjectionOpenRowGroupTailTest' \
                           --tests 'io.sirix.index.projection.RecordKeySetPredicateTest'
# To run all exact-zero allocation forks directly, including the narrow-vector lane (CONV-306):
# the standard core and query `test` tasks already depend on their respective forks.
./gradlew :sirix-core:zeroAllocationBudgetTest :sirix-core:topTierAllocationBudgetTest \
          :sirix-core:hotLeafNarrowVectorAllocationTest :sirix-query:zeroAllocationBudgetTest \
          :sirix-query:bitemporalLoaderAllocationTest :sirix-query:topTierAllocationBudgetTest \
          :sirix-rest-api:queryRightsAllocationBudgetTest
./gradlew :sirix-mcp:test --tests 'io.sirix.mcp.*WorkBudgetTest' \
                          --tests 'io.sirix.mcp.BoundedSerializationAllocationBudgetTest'
./gradlew :sirix-rest-api:offlineTest --tests 'io.sirix.budget.*'

# Timed acceptance verdict, results ledger, nightly trend and the kits' run record (CONV-302 to
# CONV-304). Standard-library Python, nothing timed; the `Benchmark protocol tooling` CI job runs it.
(cd bundles/sirix-query/bench/common && python3 -B -m unittest discover -p 'test_*.py')
# TXN-908's write-path gate definition (descendant counts); see its README for the timed run.
(cd bundles/sirix-query/bench/descendant-counts && python3 -B -m unittest discover -p 'test_*.py')
# The reports of the cursor move gate (JAPI-121); its stages are in CURSOR_MOVE_GATE.md.
(cd bundles/sirix-benchmarks/scripts && python3 -B -m unittest test_cursor_move_report)

# Mutation testing (report: bundles/sirix-core/build/reports/pitest/index.html)
./gradlew :sirix-core:pitest

# JUnit framework consistency (part of the normal query test task)
./gradlew :sirix-query:test --tests 'io.sirix.query.JUnitFrameworkConsistencyTest'

# Derived-resource crash boundaries (source publication, before/after derived beacon)
./gradlew :sirix-core:test --tests 'io.sirix.index.aggregate.DerivedIndexCrashRecoveryTest' \
                           -Dsirix.crash.run=true

# Static bug detection (same source sets as deep verification)
./gradlew :sirix-core:compileJava :sirix-core:compileTestJava \
          :sirix-mcp:compileJava :sirix-mcp:compileTestJava -PerrorProne
```

CI: the `Deep verification` workflow (`.github/workflows/verification.yml`) runs PIT and Error
Prone weekly and on demand; the soak workflow (`stress.yml`) runs the bitemporal leak-detecting
soak weekly and on demand. Crash recovery has a separate
[durability release gate](#durability-release-checklist).

## Bugs found by these layers (evidence they work)

* **Stale diff tuples after subtree removal** — updating a node and then removing one of its
  ancestors in the same transaction left an UPDATED tuple whose node key no longer resolves;
  `JsonDiffSerializer` then read from an unpositioned cursor and threw an NPE during commit (or
  silently wrote corrupt diff files for other node kinds). Found by `JsonModelBasedOracleTest`
  (seed `987654321`) on its first run; fixed in `JsonNodeTrxImpl.remove()` (descendant-tuple
  purge) and hardened in `JsonDiffSerializer` (unresolvable tuples are skipped). Regression
  coverage: `JsonDiffSerializerStaleTupleRegressionTest`.
* **Cache weight-accounting drift** — `ShardedPageCache.evictUnderPressure()` and `removePage()`
  subtracted page weight directly instead of releasing the recorded charge in `insertedWeights`;
  the next insert under the same reference then computed a zero delta and was never charged, so
  the tracked weight drifted toward zero and budget eviction stopped firing (unbounded memory
  growth under pressure). Found by `ShardedPageCacheInvariantStressTest` on its first run.
* **Error Prone first-run findings** — `ValueNodeDelegate` violated the equals/hashCode contract
  (equals compared the value array by content, hashCode hashed its identity);
  `EditScript.mChangeByNode` used an `IdentityHashMap` with boxed `Long` keys, so every
  `containsKey`/`get` for node keys beyond the autobox cache silently missed;
  `JsonNodeTrxImpl.moveToParentObjectKeyArrayOrDocumentRoot` tested the same node kind twice;
  `HOTTrieWriter.walkLeavesUntilFalseInstance` ignored its visitor's stop-verdict (visited every
  leaf regardless); `ConXPathAxisTest` swallowed XPath failures with no-op `getStackTrace()`
  calls.

## Checklist for new (AI-generated) changes

1. State the invariants first; review them in English before reviewing the diff.
2. If the change touches shred/serialize/mutate paths — extend or at least run the property and
   oracle tests; a new operation belongs in the oracle's operation mix.
3. If it touches concurrent structures — add an invariant harness with a provable claim window,
   not just "run it on 8 threads and hope".
4. Run `:sirix-core:pitest` scoped to the changed classes; a low kill rate means the new tests
   are decorative.
5. If it touches a read, load or query path — run the work-budget tests, and treat a broken budget
   as a regression until shown otherwise. A bound changes only with the evidence its README asks for.
6. A green build is weak evidence when one author (human or model) wrote both the code and its
   tests: check that every test traces to a requirement and would fail on a plausible wrong
   implementation. The oracle and property layers exist precisely because they are independent of
   that author. See the
   [development strategy](DEVELOPMENT.md#independence-without-mandatory-separate-authorship).
