# Bug: HOT nightly allocation included database disposal

- Fix / issue: [#1596](https://github.com/sirixdb/sirix/issues/1596), introduced by #1592
  (871ff97a1ab5). The correction restores the allocation measurement boundary without changing the engine or any fence.
- Symptom: the nightly median of pointGetHotKeys rose from 105.64296 to 109.24772 B/op.
  The first two measured batches were unchanged; the last rose from 106.27508 to
  117.08784 B/op on 2026-12-15 (10 fresh JMH processes), and 117.08812 on 2026-12-16.
  pointGet and lowerBoundSeek also gained approximately 10.8 B/op in their last batch.
- Trigger: run the nightly allocation leg (JMH 1.37, Temurin 25.0.5.1+2, single shot,
  batch 100000, two warmup and three measured iterations, Epsilon, EA and JVMCI off).
- Root cause: JMH's BenchmarkGenerator emits trial teardown inside the final iteration
  worker. BenchmarkHandler stops GCProfiler after the workers return. Consequently the
  allocation snapshots count the newly added Databases.removeDatabase call (including
  opening configuration and resource removal, directory traversal, cache invalidation)
  although those operations are not point lookups. The approximate 1.081 MB one-time
  disposal cost is averaged over three batches. No hot-path change was needed.
- Why tests missed it: the smoke verified removal and correctness, not ownership across
  the allocation profiler's boundary.
- Regression tests: HotFixtureLifetimeTest tests recorder-scoped ownership, successful
  and failed execution, exception unwinding and rejection on cleanup failure; the
  Java verifyHotSmallCorpus smoke also checks the explicit managed-directory mode and
  normal/failure cleanup and invalid root arguments. All four Python lifetime tests fail on the
  original recorder and pass with the fix. The base-arm
  proof is an in-memory substitution of the original recorder (four assertion failures,
  no test errors), not a Gradle `src/test` proof: CONV-308's `fail_before.py` excludes
  benchmark tasks and cannot run Python tests.

- Lesson: for disposable trial fixtures keep handle closure and failure cleanup, but
  give expensive file disposal to the invocation owner beyond the profiler interval.
  See [LESSONS.md](../LESSONS.md).

## Controlled allocation verification, 2026-12-18

Local Linux x86_64, AMD EPYC 9V74, Temurin 25.0.5.1+2-LTS, Gradle 9.9.4, the
checked-in movies corpus (SHA-256 `8d9311c57b1fcfbec906e475c4e2191d3e9de58d0622ad41605ed0121a6b889f`).
The experiment is allocation-only: it does not assert host timing or manufacture nightly ledger rows.
Using the `nightly_run.allocation_command` and `bench_ledger.jmh_rows` logic, run ten fresh
single-fork processes per arm with alternating AB/BA order, single-shot, batch 100000,
two one-call warmup iterations and three measured batches, Epsilon GC, 3 GiB heap,
escape analysis and JVMCI compiler disabled. All processes must be successful and have
zero collections; no samples are filtered. The only diagnostic launcher difference is
`-Djava.io.tmpdir` pointing at an owner-disposed private root in *both* arms.

| Contrast | A median B/op | B median B/op | Delta B/op | Last iteration A → B (B/op) |
| --- | ---: | ---: | ---: | ---: |
| `1ec0a07e132c` (before #1592) vs `871ff97a1ab5` (original, no patch) | 105.64604 | 109.27736 | +3.63132 | 106.28576 → 117.17896 |
| Fixed code on `28f1cbed3e52`, same JAR, immediate vs recorder-owned disposal | 109.2767467 | 105.6460133 | −3.6307333 | 117.17712 → 106.28520 |
| `1ec0a07e132c` vs `871ff97a1ab5` with the fixture correction and managed root | 105.6462400 | 105.6462267 | −0.0000133 | 106.28576 → 106.28512 |
| Exact source commit `6a8e70e57ca8`, same JAR, immediate vs recorder-owned disposal | 109.2765600 | 105.6459733 | −3.6305867 | 117.17656 → 106.28500 |

The unchanged historical cleanup reproduces the excess independently: both earlier iterations
remain unchanged (105.35328/105.29936 vs 105.35360/105.29936) and the last batch gains
1,089,320 bytes. Both historical arms use the same Gradle distribution and cached runtime dependencies. The
third comparison restores the pre-cleanup median (rounded delta 0 B/op) and the last batch
(within 64 bytes out of 100,000 operations). The fourth contrast is a repeat on the exact source commit, recorded by CONV-307,
with the same result. In total 80 fresh processes completed successfully with no discarded
samples or collections. The [per-process samples and raw JSON digests](2026-12-hot-nightly-teardown-allocation-samples.json)
are retained for all four contrasts. The [evidence manifest](../../.github/evidence/hot-nightly-teardown-allocation.json)
binds the final run and repeated tooling/smoke checks to the source commit.

Same-JAR trial SHA-256 `d9c960c6b406a609566ab57cf619d225f560901d50919eb3fc050c091b1171c7`.
First and second iteration medians were 105.35440 and 105.29872 (immediate) vs
105.35400 and 105.29892 (recorder-owned). In the third iteration, the removed
one-time excess was 1,089,192 bytes per trial. The fixed median is within
0.00306 B/op of the Dec 14 published good median, so the existing zero whole-byte
allocation budget is satisfied. No threshold, importer, warmup, sample count or
measurement iteration changed. A further real `nightly_run.execute_entry` invocation
returned 105.64632 B/op and confirmed its managed root existed during JMH execution,
contained the trial database after exit, and was removed before the recorder returned
success. The identical-JAR control separates fixture
ownership from Java compiler/bytecode and build-tool differences.

Reproduce the same-JAR experiment from the patched checkout (Temurin 25.0.5.1+2 on `PATH`):

```sh
./gradlew :sirix-benchmarks:jmhJar :sirix-benchmarks:verifyHotSmallCorpus
python3 -m unittest discover -s bundles/sirix-query/bench/nightly -p 'test_*.py'
```

For the executable local comparison use [compare-hot-fixture.py](../bench/compare-hot-fixture.py).
It uses the canonical nightly command builder and ledger importer, verifies the returned JMH
settings, fork flags and allocation units, records the corpus and JAR SHA-256, preserves every
raw result, and refuses a verdict on process or cleanup failures. It does not publish to the ledger.

```sh
python3 docs/bench/compare-hot-fixture.py --a . --b . --managed b \
  --java "$JAVA_HOME/bin/java" --benchmark pointGetHotKeys --out /tmp/hot-fixture-ab
```

For the historical comparison substitute worktrees at `1ec0a07e132c` and `871ff97a1ab5`,
built with the same JDK and Gradle distribution, and omit `--managed` for the original
cleanup comparison. Apply this fixture correction to the latter and use `--managed b`
for the restoration comparison. The script defaults to all three HOT nightly methods;
`--benchmark` restricts the run to the named stable series. Use new output directories
and compare the three raw batches to locate the final-iteration signature.
Local evidence establishes the measurement defect and its correction; real post-merge
nightly observations remain necessary to confirm restoration in the hosted trend.

### Focused mutation re-proof

Four recorder lifetime tests detect six focused in-memory mutations (no repository
sources were changed): omit the managed property, apply ownership to non-HOT
benchmarks, bypass cleanup on exit, accept a failed cleanup, allow an unrepresentable
path, and invoke JMH with the original rather than augmented command. All six were
killed by behavior assertions. This is not a new whole-module mutation count. The
Java smoke exercises both ownership modes, a failed setup and invalid root arguments.
Compiling that smoke against the original benchmark JAR fails its recorder-owned-directory
assertion; against the corrected fixture it passes. Six focused Java fixture mutations were
detected: ignore the managed root, remove the owned DB on successful trial teardown, skip
unmanaged cleanup, omit the failed-setup reset, allow relative roots, or skip the existing-root
guard. Mutants were compiled in disposable directories, not into the repository. The
close-failure branch was not fault-injected; PIT does not cover the JMH source set. No
storage-engine class changed. All 385 nightly tests (including the hash-pinned Otava
dependencies), 262 common benchmark tooling tests, `jmhJar`, `verifyHotSmallCorpus` and
`spotlessCheck` passed locally.
