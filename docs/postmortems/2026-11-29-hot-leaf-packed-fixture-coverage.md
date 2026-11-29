# Bug: packed reader gates measured mode-zero frames

- Fix / issue: review R1; FMT-210, FMT-215 and FMT-217 on the S1 leaf-codec branch.
- Symptom: allocation tests and fast-path benchmarks could pass while exercising no packed
  projection readers; the sparse ownership regression could pass without shared values.
- Trigger: FMT-217 keeps projection keys of at most eight bytes in mode zero. The allocation
  fixtures used one-byte keys, the sparse fixture used seven-byte keys, and the fast-path gate
  selected the one-byte benchmark cohort.
- Root cause: the fixtures treated key shape as proof of representation, without checking the
  serialized envelope. A writer-policy change removed packed eligibility while leaving the
  checks green. Testing ownership without a shared-value mode likewise did not establish
  that an alias existed.
- Why tests missed it: narrow-directory assertions apply equally to mode-zero and packed
  frames. The sparse assertion inspected the page-key byte at offset three, where a mode byte
  exists only when the envelope selects one.
- Regression test: `HOTLeafCodecAllocationTest#encodedPathsAddNoAllocation` retains the
  one-byte cohort and adds nine-byte keys sharing an eight-byte prefix, with independent raw
  control bytes of identical logical content. It checks FMT-210 envelope and mode bytes before
  all eight measured operations and verifies every fixture key/value against its input.
  `HOTLeafBodyEncodingTest#sparseAliasesReferOnlyToTheirOwnFramesAndCopiesDoNotAlias`
  retains seven-byte keys and adds the packed cohort, requiring FMT-215 sharing before testing
  reconstruction and mutation isolation. A mistaken short-key packed fixture now fails the
  envelope assertion before measurement. No pre-fix test run was made during this review round.
- Benchmark contract: both benchmark classes add `keyBytes=9` while retaining their mode-zero
  cohorts. Setup requires packed u8 lengths, sharing and a one-byte suffix for nine-byte keys.
  The fast-path script runs a non-timed packed preflight and selects the new cohort; its earlier
  counterfactual record needs renewal in a granted timing slot with the existing margin.
- Verification: passed focused body-encoding and codec-allocation tests, benchmark compilation
  and non-timed packed preflight for ZERO and REPEATED values. The review-only Gradle init
  script registered isolated test tasks selecting these two classes, plus a JavaExec task invoking
  `HOTLeafCodecBenchmark --verify-packed`; command:
  `./gradlew --no-daemon --max-workers=2 -I build/review-packed.init.gradle :sirix-core:reviewPackedBodyTest :sirix-core:reviewPackedAllocationTest :sirix-benchmarks:reviewPackedPreflight`.
  Evidence: `build/review-packed-verification.log` and the two test tasks' XML reports under
  `bundles/sirix-core/build/test-results/`. Shell syntax validation also passed for the gate script.
  The outer pipeline owns remaining validation. No timed run was made in this review phase.
- Vision check: restores evidence for the engine's bytes, results and allocation cost without
  changing production policy, defaults or work bounds.
- Lesson: assert the serialized representation before measuring a representation-specific
  contract, and retain both sides of a writer-policy boundary. See
  [lesson fragment](../lessons.d/hot-leaf-packed-fixture-coverage.md) and [LESSONS.md](../LESSONS.md).
