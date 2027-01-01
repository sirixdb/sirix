# Core CI headroom

## Measurement and plan (2026-10-05)

Baseline: [main run 37338714391, Test sirix-core](https://github.com/sirixdb/sirix/actions/runs/37338714391/job/111861076345),
commit `bb2881586062dbac0112a692e3ea5c54ad80db37`. Measurements come from the
GitHub job's step timestamps and full `gh-axi` log, rather than local laptop timing.

| Phase | Time |
| --- | ---: |
| Job start through checkout, JDK, Gradle setup and build-output restore | 29 s |
| Gradle invocation through test executor start | 59 s |
| Test executor | 29 m 42 s |
| Reports and Gradle invocation completion | 3 s |
| Action cleanup through job completion | 30 s |
| Whole job | **31 m 43 s** |

Despite restoring build output, Gradle recompiled core Java (~17 s) and test Java
(~10 s). Configuration, task preparation and other resources occupy the remaining
pre-test time. Setup and compilation cannot explain the 30-minute run.

`HOTStructuralPropertyTest` reports these workload times directly:

| Kind | 2 seeds × 4 versionings × 1600 ops | 3 seeds × 4 versionings × 5000 ops |
| --- | ---: | ---: |
| CAS | 21.574 s | 80.595 s |
| PATH | 69.418 s | 114.117 s |
| NAME | 36.661 s | 121.651 s |
| VALIDTIME | 18.776 s | 105.048 s |
| PROJECTION | 46.924 s | 381.116 s |
| Total | 193.353 s | 802.527 s |

These reported workloads total **16 m 36 s**; the class occupies approximately
16 m 40 s including startup. Remaining test execution is approximately 13 m 02 s.
The next longest visible class windows are `ConcurrentAxisTest` (~139 s),
`DatabaseOwnershipTest` (~64 s), `HOTFormalVerificationTest` (~63 s),
`HOTBulkBuilderTest` (~50 s), `StraddleCanonicityProbe` (~28 s), and
`HOTVersionedLeafStressTest` (~27 s). These are intervals between successive
class stdout headers, **not exact class durations**: silent tests and buffering can
contribute to a window. The baseline did not upload successful XML reports.

The full core log contains 17,994 lines / 3.42 MB. Its timestamps do not establish
an independent logging cost: stdout logging overlaps test execution. Retain
`--info --stacktrace` and test diagnostics; do not claim a speedup from suppressing
logs without an A/B measurement.

Linux CI first put the HOT structural property class and its nested classes in one
job and all remaining classes in another (the `remaining` set, still a valid `coreTestLane`
value; it is now cut again, see [the next cuts](#macos-and-linux-arm64-core-cut-linux-remaining-cut-2026-11-23)).
For that initial split, expected baseline-equivalent job times were approximately 18 and 15 minutes
including setup/compilation/cleanup, giving both jobs substantial margin under the unchanged
35-minute timeout. Keep one serial test fork per job to avoid multiplying the existing heap budget or
introducing shared test-database races. Preserve the HOT property workload
parameters, seeds, versioning types and assertions; oracle checks and cadence are
specified in [Verification](VERIFICATION.md#running-the-layers).

## Linux storage lane (2026-12-29)

The Linux x86 [non-index job](https://github.com/sirixdb/sirix/actions/runs/52483369820/job/162366730661)
reached its 35-minute limit during `VersioningTest`. Split that lane in two. The two index lanes
stay as they were. The single list in [build.gradle](../bundles/sirix-core/build.gradle) selects
package trees for `storage`. The Linux `non-index` filter excludes exactly those trees and the
index tree, so new packages land there. Only `non-index` runs the isolated prerequisites.

The old job spent 87 s reaching the first test executor, 200 s on isolated tasks and 5 s
starting discovery. From the first class header to cancellation, 1,821 s elapsed. Summing
successive log windows once per package gives about 532 s in settings, 200 s in format,
162 s in axis, 105 s in service, 65 s in cache, 44 s in page, 42 s in io and 8 s in node.
These windows include setup and can charge silent tests to their neighbours. The format
window includes writing the corpus. Counting the duration of a suite across two JUnit
engines can count other classes twice.

| Linux x86 lane | Observed main test task | Estimated unfinished work | Isolated tasks | Projected test workload |
| --- | ---: | ---: | ---: | ---: |
| `storage` | 1,158 s | 67 s | 0 s | 20 m 25 s |
| `non-index` | 663 s | 90 s | 200 s | 15 m 53 s |

The [completed main run](https://github.com/sirixdb/sirix/actions/runs/52389314690)
took 68 s from the start of `testIncremental()` to the end of `VersioningTest` and 77 s
afterwards. Scale those intervals by the observed median slowdown of 1.19, subtract the
16 s already observed and assign about 2 s of the tail to storage. Allowing another six
minutes for write-failure cases in the access tree brings `non-index` to 21 m 53 s.
These estimates exclude runner setup, discovery and cleanup. Each job still has 35 minutes.
No savings are assumed for shortening the four decoder diagnostic loops to 10 warmups and
100 samples each. Dispatch and round-trip checks still run.

## Test-task timeouts (2026-12-30)

The Linux x86 `TestCore` job is 35 minutes. The [non-index hang](https://github.com/sirixdb/sirix/actions/runs/52424755584/job/162171560095)
ran past that with no failing test: the log stopped in
`CacheSizeMetricsIntegrationTest` during BufferManager reinit (ClockSweeper start/interrupt),
then ~27 minutes of silence. The exact lock is not known; the change is diagnostics, not a
product hang fix. `CacheSizeMetricsIntegrationTest` has a 60-second JUnit timeout with
`TimeoutThreadDumpExtension`. `:sirix-core:test` itself is also capped so a hang fails the
task instead of GitHub cancelling the job.

Overhead from the [storage-lane split](#linux-storage-lane-2026-12-29): about 87 s to the first
executor plus about 200 s of isolated prerequisite tasks, ~4.8 minutes. A 30-minute task
timeout would leave almost no margin inside 35 minutes. Healthy non-index is about 20–22
minutes. The Linux x86 cap is therefore **27 minutes** (~3 minutes of job margin after
overhead; ~5–7 minutes above a healthy non-index run). Isolated prerequisite tasks are
separate Test tasks (`copyTo` does not copy `timeout`); each is capped at **8 minutes** when
`coreTestLane` is set. Together they were ~200 s.

That 27-minute cap must **not** apply when `coreTestLane` is set on the cross-platform jobs
(Windows, macOS, Linux arm64). Those jobs pass `-PexcludeHeavyTests` and have a 60-minute
limit. A healthy [Windows core-non-index](https://github.com/sirixdb/sirix/actions/runs/52424755584/job/162171560278)
run spent about 30 m 36 s in `:sirix-core:test`. Cross-platform lanes (`excludeHeavyTests`)
get **50 minutes**. Unpartitioned local runs (no `coreTestLane`) stay uncapped.

```bash
./gradlew -q :sirix-core:printCoreTestTimeout
./gradlew -q :sirix-core:printCoreTestTimeout -PcoreTestLane=non-index
./gradlew -q :sirix-core:printCoreTestTimeout -PcoreTestLane=hot-property
./gradlew -q :sirix-core:printCoreTestTimeout -PcoreTestLane=non-index -PexcludeHeavyTests=true
./gradlew -q :sirix-core:printCoreTestTimeout -PcoreTestLane=index -PexcludeHeavyTests=true
```

prints `core-test-timeout=none`, `27m`, `27m`, `50m`, `50m`.

## Coverage and gating

All Linux x86 lanes invoke the existing `:sirix-core:test` task, with all of its existing
JUnit engines, JVM flags, diagnostic properties and test resources:

```bash
./gradlew :sirix-core:test -PcoreTestLane=hot-property --info --stacktrace
./gradlew :sirix-core:test -PcoreTestLane=remaining-index --info --stacktrace
./gradlew :sirix-core:test -PcoreTestLane=storage --info --stacktrace
./gradlew :sirix-core:test -PcoreTestLane=non-index --info --stacktrace
```

The class-file pattern is `io/sirix/index/hot/HOTStructuralPropertyTest*.class`.
The [current partition](#linux-storage-lane-2026-12-29)
covers every class selected by `:sirix-core:test` exactly once under the same test configuration.
Future classes automatically enter exactly one lane; nested property classes stay with their
enclosing class.
An unrecognized lane fails configuration instead of silently skipping coverage.
Without the property, `:sirix-core:test` retains its existing test selection:
the default runs the complete suite, while `-PexcludeHeavyTests` still excludes
heavy-tagged tests in the cross-platform jobs.

The `TestCore` matrix has no `continue-on-error` or tag exclusions. All
lanes run on every main push, release branch push and scheduled run, and on every pull request
except one whose files cannot affect them
([CONV-501](../spec/CONV-conventions.md#conv-501--the-jobs-a-pull-request-runs)). `fail-fast: false` lets all lanes finish after a failure.
`Deploy` still depends on `TestCore`, which requires all matrix jobs to
succeed. The cross-platform jobs are cut separately, below.

## Verification

Run `./gradlew :sirix-core:verifyCoreTestLanes` to check compiled class ownership before
common exclusions. The build uses the same class filters as the test task and fails on an
empty lane, a missing class or a class selected twice in either partition. Independently of the
selection filters, CONV-504 ownership assertions require every cross-platform class in the index,
axis, diff and settings trees to belong to `index`, and all other classes to `non-index`.
A complementary partition with a package assigned to the wrong lane must also fail.

Use Gradle's `--test-dry-run --info` on the unpartitioned task and on each lane,
saving each invocation's log. Check Linux x86 with `hot-property`, `remaining-index`, `storage` and
`non-index`; check the cross-platform configuration with `index` and `non-index`, passing
`-PexcludeHeavyTests` to both the partitioned and unpartitioned invocations.
Count the test cases Gradle reports as `SKIPPED` within `:sirix-core:test` only,
excluding output from its isolated prerequisite
test tasks. Those tasks are outside the partition and run in the `non-index` lane only.
Each lane count must be nonzero and their sum must equal
the unpartitioned count at the same commit with the same test configuration.
Together with the complementary class filters documented here, this establishes an empty
intersection and a lane union equal to the unpartitioned discovery.
This exercises Gradle/JUnit discovery and the real include/exclude behavior.
A discovery pass skips execution and is coverage evidence, not a correctness run.

The PR's CI must execute every lane successfully. Read each job's start/end times
from GitHub and compare them with the workflow's caps: 35 minutes for Linux x86 core
and 60 minutes for the cross-platform jobs.

## Windows core cut (2026-11-22)

The Linux hot-property cut does not help the cross-platform jobs. They pass `-PexcludeHeavyTests`, which
removes the long `HOTStructuralPropertyTest` workloads, so in
[run 45062256488](https://github.com/sirixdb/sirix/actions/runs/45062256488) (Windows core,
24 m 47 s Gradle time) that class took about 259 s of about 1,400 s of test output. Cutting there
would leave one lane with 4 minutes of work.

The Windows core job splits on the `io.sirix.index` package tree instead, with two more values of the
same `coreTestLane` property:

```bash
./gradlew :sirix-core:test -PcoreTestLane=index     -PexcludeHeavyTests=true
./gradlew :sirix-core:test -PcoreTestLane=non-index -PexcludeHeavyTests=true
```

In this initial cut, `index` includes `io/sirix/index/**/*.class`, `non-index` excludes it, so their intersection
is empty and their union is the unpartitioned set. Summing the
interval between successive test classes' first output lines in run 45062256488 (the same
imprecise measure as above) gives 714 s for `index` and 689 s for `non-index`.

The same task-only partition guarantee applies here: isolated prerequisite test tasks are not
split by `coreTestLane`; the `non-index` lane runs all of them.

## macOS and Linux arm64 core cut, Linux remaining cut (2026-11-23)

After the Windows cut the workflow was bound by two other jobs: macOS core (a cache-miss
run takes 21-42 min; a `--build-cache` hit takes about one minute) and Linux `remaining`
(18-35 min, 31 min in the last two main runs). Both are cut the same way.

**macOS** runs `core-index` and `core-non-index` exactly as Windows does, replacing the single
`core` lane. **Linux arm64** (`ubuntu-24.04-arm`) is a new first-class platform and runs the same
three lanes as macOS and Windows (`core-index`, `core-non-index`, `query`) with the same
`-PexcludeHeavyTests`; Linux x86 keeps the heavy suites. The lanes install their own JDK and
build, like the other cross-platform jobs, because the restored Linux x86 build output contains
an x86 `libsirix_lz77.so`.

The following Linux x86 partition predates the [storage lane](#linux-storage-lane-2026-12-29).

**Linux x86 `remaining`** cannot use `index` and `non-index` unchanged, because the HOT property
classes sit in the index tree. The new `remaining-index` value and the existing `non-index`
value cut the set that `remaining` already selects:

| Lane | Selects |
| --- | --- |
| `hot-property` | `HOTStructuralPropertyTest*` |
| `remaining-index` | `io/sirix/index/**` except `HOTStructuralPropertyTest*` |
| `non-index` | everything outside `io/sirix/index/**` |

The property classes are outside `non-index`, and
`remaining-index` ∪ `non-index` = `remaining`. So `hot-property`, `remaining-index`
and `non-index` have an empty pairwise intersection and their union is the
unpartitioned set. The measure used above, applied to the log of the
[last pull-request run's `remaining` job](https://github.com/sirixdb/sirix/actions/runs/45271088107),
gives about 875 s for `remaining-index` and 915 s for `non-index` (plus about 4 minutes
of compile and isolated tasks in each), against 1,820 s together. The coverage handoff and
missing-data checks are documented in [SonarCloud analysis](VERIFICATION.md#sonarcloud-analysis).

Cross-platform job names become `Cross-platform tests (macos-latest / core-index)`,
`(macos-latest / core-non-index)` and the `ubuntu-24.04-arm` equivalents; on failure the jobs upload
`test-reports-<os>-<lane>`. Linux `TestCore` lanes upload `coverage-core-<lane>` with the new lane
names.

## Isolated tasks once per platform, fewer macOS lanes (2026-12-25)

The isolated prerequisite test tasks of `sirix-core` used to run in every core lane: three times on
Linux x86 and twice on each other platform, about 2.5 minutes a lane, always the same tests. They now
run in the `non-index` lane alone, and in the unpartitioned task
([CONV-504](../spec/CONV-conventions.md#conv-504--what-each-platform-runs)). `coreTestLane` disables
the tasks in the other lanes, so the task graph is unchanged. With the storage lane added, enabled test tasks of
`:sirix-core:test` per lane, read from the task graph with `--dry-run`:

| `coreTestLane` | `test` | Isolated tasks enabled | Isolated tasks disabled |
| --- | ---: | ---: | ---: |
| none, `non-index`, `remaining` | 1 | 18 | 0 |
| `hot-property`, `remaining-index`, `storage`, `index` | 1 | 0 | 18 |

`jacocoMergedReport` accordingly requires the isolated suites' coverage from the `non-index` lane and
the coverage of `test` from all four Linux x86 lanes.

On a pull request macOS runs `core-non-index` only; `core-index` and `query` run on macOS for `main`,
release branches and nightly. The measurement is the last 300 runs of the workflow up to 2026-12-25:

| macOS lane | Median minutes | Median wait for a runner | Runs of the last 100 that found no runner | Failures only macOS found |
| --- | ---: | ---: | ---: | --- |
| `core-non-index` | 31.4 | 49 | 33 | all of macOS's |
| `core-index` | 20.2 | 47 | 39 | none |
| `query` | 18.9 | 55 | 40 | none |

## Cross-platform core rebalance (2027-01-01)

The macOS non-index lane reached the 50-minute core test-task limit while its last class,
`io.sirix.settings.VersioningTest`, was still progressing. The preceding
[main run](https://github.com/sirixdb/sirix/actions/runs/53095571363) had already spent
50m39s in the test step, including setup and isolated tasks. The
[interrupted run](https://github.com/sirixdb/sirix/actions/runs/53168474478) spent 54m12s
in that step. Small additions to a nearly full lane can exhaust its budget even when every
completed test passes. Balance the workload across lanes and retain each test's full workload.

The cross-platform `index` filter now includes the `io.sirix.index`, `io.sirix.axis`,
`io.sirix.diff` and `io.sirix.settings` trees; `non-index` excludes the same trees.
The compiled class inventory used for the cut contains 3,021 classes, including nested and
helper classes. The move transfers 208 classes (57 axis, 123 diff, 28 settings) and changes
the lane counts from 1,128 / 1,893 to 1,336 / 1,685. Their union still contains all 3,021
classes, with an empty intersection. The Linux x86 partition and isolated task ownership
are unaffected.

The compiled class timing records from the interrupted run account for 15m09s in the three
moved trees, including the interrupted portion of `VersioningTest`. Applying that transfer to
the main run's test-step durations gives the following estimates. Windows and arm64 use the
same transfer scaled by their respective main-run non-index step durations relative to macOS.
The estimates include step overhead and are subject to runner variability; actual CI runs must
confirm the headroom against the 50-minute core test-task and 60-minute job limits.

| Platform | Previous index | Previous non-index | Projected index | Projected non-index |
| --- | ---: | ---: | ---: | ---: |
| macOS | 25m41s | 50m39s | 40m50s | 35m30s |
| Windows | 22m02s | 28m37s | 30m35s | 20m04s |
| Linux arm64 | 19m14s | 38m01s | 30m36s | 26m39s |

The coverage schedule follows CONV-504. The moved classes run on every eligible pull request
on Linux x86, Linux arm64 and Windows, and on macOS for `main`, release branches and nightly.
The macOS pull-request lane remains `core-non-index`, including the isolated tasks. The 2026-12-25
measurement found that 39 of the last 100 macOS index jobs never got a runner. A read-only audit
of 400 runs through that date (covering the earlier 300-run measurement) and subsequent failed or
cancelled runs through 2027-01-01 found no recorded failure assertion in the three moved trees.
The audit checked available failed-job test reports and prior recorded failure diagnoses where
reports had expired. The retained macOS pull-request lane includes all classes with recorded
macOS-only test failures. Test-task interruptions in `VersioningTest` motivated the rebalance.
