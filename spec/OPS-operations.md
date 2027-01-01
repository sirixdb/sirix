# OPS — Operations

Spec target: **1.0.0**. Chapter status: **Draft; distribution scope only**. Code baseline:
`f74cd3c2f440a21485e0b4defed8fc5c844f38cf` (22 December 2026).
[Conventions](CONV-conventions.md) define requirement status, evidence and conformance.
Existing test links are evidence inventories, not assertions that tests passed in this task.

## Scope

What a release publishes, on which platforms, and what must be true of a published artifact before anyone can download it (OPS-101 to OPS-106). Only a release is in scope: what the `Deploy` job of [gradle.yml](../.github/workflows/gradle.yml) pushes from `main` is not. The database lock and process ownership, backup and restore, and the command-line and shell contracts belong to this chapter too and are not written yet ([issue 1373](https://github.com/sirixdb/sirix/issues/1373)); until they are, the [operations guide](../docs/operations.md) and the [backup guide](../docs/BACKUP.md) describe them without normative force. The C library has its own chapter, [NATIVE](NATIVE-embedded-c-api.md).

**Terms.** A *published artifact* is one of the three things a release makes public: a native archive attached to the GitHub release; the version-tagged container image on Docker Hub; a jar on Maven Central. Nothing else this repository pushes is one. In particular `sirixdb/sirix:latest`, which the `Deploy` job of [gradle.yml](../.github/workflows/gradle.yml) builds and pushes from `main` on every push and on the schedule, is public and is what `docker pull sirixdb/sirix` resolves to, is smoke-tested by nothing and gated by no release, and is outside OPS-101 to OPS-106. A *staged* artifact is the same bytes in a place the public is not pointed at: a draft GitHub release, an image pushed without a tag, a Maven Central deployment that is validated and not released. *Promotion* makes a staged artifact public without building, repacking or uploading it again.

## Requirements

### OPS-101 — Supported platforms

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [release.yml](../.github/workflows/release.yml); [package-native.sh](../tests/release/package-native.sh); `nativeImageCpuArgs` of [build.gradle](../build.gradle)
- **Verified by:** [test_release_scripts.py](../.github/scripts/tests/test_release_scripts.py) `PackageTest`; [`cpu_features.py`](../tests/native/cpu_features.py), run by [`check_executable.py`](../tests/native/check_executable.py) on every pull request and by `package-native.sh` on the release; [`test_check_executable.py`](../tests/native/test_check_executable.py) `CpuFeaturesTest`, `CommandTest`; [gradle.yml](../.github/workflows/gradle.yml) `TestPlatforms`, `NativeImageTest`.
- **Evidence class:** code+test
- **Gap/note:** Linux x64 is the first native platform; macOS arm64 and Windows x64 binaries are later work. Nothing measures a build on the "built, not supported" row. The x86-64-v3 floor is the default CPU level of the [pinned GraalVM](../docs/NATIVE_IMAGE.md#toolchain) image builder: neither `sirix-kotlin-cli` nor `sirix-rest-api` passes `-march`. The check of the packed binary asks for SSE4.2 and CLMUL only, so a toolchain update that raised the default would not be noticed.

Each published artifact MUST be listed here with the platforms it is supported on. *Supported* means that a release does not appear unless the artifact passed OPS-104 there; a jar is also supported on a platform the release does not run on, but only for as long as that module's own tests gate every pull request there. *Built, not supported* means that the source builds and starts there today, nothing published is checked there, and it can break in any release. A platform in neither column is not claimed.

| Artifact | Supported | Built, not supported |
|---|---|---|
| `sirix-cli` and `sirix-rest-api` native archives | Linux x64: glibc 2.34 or later, a processor, or a virtual machine, that shows the x86-64-v3 instructions (AVX2) and CLMUL (`pclmulqdq`): Intel Haswell, AMD Excavator or later | Linux arm64, macOS arm64 and Windows x64, built from source with the [pinned GraalVM](../docs/NATIVE_IMAGE.md#toolchain); no binary is published |
| Container image `sirixdb/sirix:<version>` | Linux x64 | Linux arm64, built from the [Dockerfile](../Dockerfile) |
| Jars on Maven Central | JDK 25 on Linux x64: every published module, each one smoke-tested by the release (OPS-104). JDK 25 on Linux arm64, macOS arm64 and Windows x64: `sirix-core`, `sirix-query`, `sirix-kotlin-api` and `sirix-kotlin-cli`, the modules whose tests the `TestPlatforms` lanes of [gradle.yml](../.github/workflows/gradle.yml) run there on every pull request, without the `heavy`-tagged suites | `sirix-rest-api`, `sirix-mcp`, `sirix-benchmarks` and `sirix-example` on Linux arm64, macOS arm64 and Windows x64 |

The packaging step MUST refuse a native binary that needs a newer glibc than the table says.

An x64 native binary MUST be compiled for the processor's own CRC32C instruction, which takes SSE4.2 and CLMUL together: the image builder's default target leaves CLMUL out and then compiles `java.util.zip.CRC32C` as a table loop, with equal results and about 15 times the time. The image does not choose at run time. It names the features it requires, and on a processor without one of them it MUST end before it opens a store. The check MUST read the built binary, not the build's options, and the packaging step MUST refuse a binary that does not name both. Nothing is asked of an arm64 binary: the default target there holds the instruction.

The table is the whole set. [Dockerfile.native](../Dockerfile.native), which packs a locally built native REST server into an image tagged `sirixdb/sirix:native`, is a developer convenience that no workflow builds, tests or publishes, so that image is not a published artifact and is in neither column.

### OPS-102 — Native archives of a release

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [release.yml](../.github/workflows/release.yml) `native`, `stage-binaries`; [package-native.sh](../tests/release/package-native.sh)
- **Verified by:** [test_release_scripts.py](../.github/scripts/tests/test_release_scripts.py) `PackageTest`; the smoke test of the staged archives (OPS-104).
- **Evidence class:** code+test (local execution); no release has run the workflow yet
- **Gap/note:** The archives are not signed; the checksum protects against a damaged download, not against a replaced one.

Every release MUST attach to its GitHub release, for the command-line tool and for the REST server, `<binary>-<version>-linux-x64.tar.gz` and `<archive>.sha256` in the format of `sha256sum`. An archive MUST hold one directory named like the archive, with the executable, every shared library the image build wrote beside it, and the licence. It MUST run without a JDK and from any directory.

### OPS-103 — Profile-guided release binaries

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [release.yml](../.github/workflows/release.yml) `native`; [train-profile.sh](../tests/release/train-profile.sh)
- **Verified by:** [test_release_scripts.py](../.github/scripts/tests/test_release_scripts.py) `TrainTest`; [test_release_workflow.py](../.github/scripts/tests/test_release_workflow.py) `ProfileTest`.
- **Evidence class:** code+test (local execution)
- **Gap/note:** The profile's effect on latency is not claimed here; tuning it is [issue 1406](https://github.com/sirixdb/sirix/issues/1406).

A published native binary MUST be compiled with a profile that the same workflow run collected from an instrumented build of the same commit. A profile MUST NOT be stored in the repository, a cache or an earlier run's artifact and reused. The training workload MUST be a script in the repository that generates its own input deterministically, and the [native image guide](../docs/NATIVE_IMAGE.md#release-binaries) MUST say what it exercises. A training step that fails, or that leaves no profile, MUST fail the build; there is no fallback to an unprofiled binary.

### OPS-104 — Every published artifact is smoke-tested

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [smoke.sh](../tests/release/smoke.sh); [release.yml](../.github/workflows/release.yml) `smoke`
- **Verified by:** [test_release_smoke.py](../.github/scripts/tests/test_release_smoke.py); [test_release_workflow.py](../.github/scripts/tests/test_release_workflow.py) `CoverageTest`; [release_build_contract.py](../.github/scripts/tests/release_build_contract.py), which compares the modules the smoke test resolves with the modules Gradle publishes; the smoke run itself.
- **Evidence class:** code+test (local execution)
- **Gap/note:** `sirix-benchmarks` and `sirix-example` have no entry point that stores data, so for them only the last paragraph applies. Pull requests run the test on the REST server's fat jar only. The `latest` image of the `Deploy` job is no published artifact (Scope), and nothing smoke-tests it.

One script tests every published artifact, given its path, image reference or Maven coordinates, and exits 0 only when every step below held. The release runs it against the staged artifact **as downloaded from where it is staged**, never against the build output it came from.

1. **Start.** The artifact starts as its documentation says a user starts it. The server answers `GET /health` with `{"status":"UP"}`.
2. **Store** a JSON resource as revision 1.
3. **Query** it, and read one selected value back.
4. **Change** it as revision 2, and **diff** revisions 1 and 2.
5. **Revert** to revision 1, which appends revision 3; the head equals revision 1, and revision 2 still reads as it was committed.
6. **Clean shutdown.** A command exits 0. A server that receives SIGTERM reports its graceful shutdown and ends with status 143 within 30 seconds. Started again on the same data, it returns the same three revisions and the same history.

Each step's output MUST equal the expected text exactly. Only commit timestamps may vary: they MUST be ISO 8601 instants in UTC and increase strictly over the revisions. In the structured results of the MCP server the order of object members is unspecified and not compared. An unexpected status, extra output, a missing step or a hang (every step has a time limit) MUST fail the test and name the step, the expected and the actual output.

For jars, every published module MUST also resolve from the staged repository together with its dependencies, from Maven Central and nowhere else, and every class in it MUST load with exactly the dependencies its metadata declares.

### OPS-105 — A failing smoke test blocks the release

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [release.yml](../.github/workflows/release.yml) `stage-binaries`, `stage-jars`, `stage-image`, `smoke`, `publish`, `discard`; [maven_central.py](../.github/scripts/maven_central.py)
- **Verified by:** [test_release_workflow.py](../.github/scripts/tests/test_release_workflow.py) `BlockingTest`, which runs the staging and promotion steps against recording stand-ins; [release_build_contract.py](../.github/scripts/tests/release_build_contract.py) for the staged, unreleased deployment and for the sentence the publishing plugin reports it in; [test_maven_central.py](../.github/scripts/tests/test_maven_central.py); the rehearsal (OPS-106).
- **Evidence class:** code+test (local execution)
- **Gap/note:** Promotion is three calls to three services and cannot be atomic. Maven Central goes first because it is the one that cannot be undone and the one that can still refuse. Every step-level `uses:` in [release.yml](../.github/workflows/release.yml) is pinned to a full commit, checked by [test_release_workflow.py](../.github/scripts/tests/test_release_workflow.py) `BlockingTest.test_every_action_is_pinned_to_a_commit`, and that rule covers `release.yml` alone, not the other workflows.

A release MUST pass the [durability gate](TXN-transactions-durability.md#txn-302--revision-record-commit-point-and-acknowledgement) before it signs or stages anything, MUST stage and smoke-test every artifact, and MUST promote only after every smoke test succeeded. A failed, cancelled, skipped or timed-out smoke test MUST leave nothing promoted: no public release or tag created by the workflow, no versioned image tag, nothing on Maven Central. Promotion MUST NOT rebuild: the image tag MUST have the digest that was tested, the draft release and the Maven Central deployment MUST be the ones that were tested. A promotion that failed after its first step MUST be completable by running it again, with the same artifacts.

### OPS-106 — Rehearsal

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [release.yml](../.github/workflows/release.yml) input `rehearse`, `rehearsal`; [break-artifact.sh](../tests/release/break-artifact.sh)
- **Verified by:** [test_release_workflow.py](../.github/scripts/tests/test_release_workflow.py) `RehearsalTest`, and `CoverageTest.test_only_a_rehearsal_adds_a_repository_for_a_snapshot` for the snapshot repository below, which runs the jars leg of a rehearsal and of a release and compares the repositories each hands to the smoke test; [test_release_scripts.py](../.github/scripts/tests/test_release_scripts.py) `BreakTest`.
- **Evidence class:** code+test (local execution); the first rehearsal on GitHub is recorded in the release checklist
- **Gap/note:** A rehearsal stages inside the workflow run, so it does not exercise the services' own staging.

The release workflow MUST offer a manual rehearsal that runs the same build, smoke and promotion jobs, publishes nothing, and uses no publishing credential. It MUST be possible to break one chosen artifact on purpose after it is built, and the rehearsal MUST then report whether the promotion job was skipped; a rehearsal in which it ran is itself a failure.

A rehearsal, and only a rehearsal, MAY resolve the dependencies of a rehearsed jar from the Central snapshots repository, and only while a staged pom names a snapshot version; it MUST then warn that a release would be blocked. A release MUST NOT add that repository, so the resolution step of [OPS-104](#ops-104--every-published-artifact-is-smoke-tested) still blocks a release whose jar depends on a snapshot. This is a decision, not an oversight: while a published jar depends on a snapshot, no rehearsal could pass without the extra repository, which would leave a deliberately broken artifact indistinguishable from an unresolvable one. No published jar does at present, and [release-dependencies.gradle](../gradle/release-dependencies.gradle) already refuses to publish a release that does.

## Traceability

| Requirement | Existing or planned verification | Status |
|---|---|---|
| OPS-101 | `PackageTest` glibc bound; `TestPlatforms` and `NativeImageTest` in `gradle.yml`. | partial |
| OPS-102 | `PackageTest`; smoke test of the staged archives. | partial |
| OPS-103 | `TrainTest`, `ProfileTest`. | partial |
| OPS-104 | `test_release_smoke.py`; `CoverageTest`; `release_build_contract.py`; the smoke run in each release. | partial |
| OPS-105 | `BlockingTest`; `release_build_contract.py`; `test_maven_central.py`; the rehearsal. | partial |
| OPS-106 | `RehearsalTest`, `BreakTest`, `CoverageTest`; the recorded rehearsal. | partial |
