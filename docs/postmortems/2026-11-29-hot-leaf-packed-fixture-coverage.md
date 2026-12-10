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

## 2026-11-30 follow-up: mode-zero production policy

- Fix / issue: review R1 and R2; FMT-210, FMT-211, FMT-212, FMT-214 and FMT-217.
- Symptom: the composite golden and nine-byte allocation benchmark rejected valid default
  output, while packed key-bit and posting-delta tests exercised only ordinary leaves.
- Trigger: the 1.0 production writer now emits mode zero for every leaf; sharing and group
  prefix bits were retired before adoption. The preceding benchmark contract describes the
  earlier policy, not the current default.
- Root cause: writer policy and reader format were treated as the same contract. Fixtures
  either pinned an obsolete writer choice or relied on that choice to reach a packed reader.
- Why tests missed it: the key-bit and posting tests checked results without first establishing
  their representation; golden and benchmark expectations were not reconciled with FMT-217.
- Regression oracles: the production golden is hand-written from FMT-210/211: flags `04`, no
  mode byte, three u16 offsets `0,16,31`, and 47 slot bytes with u16 lengths. The existing
  mode-`03` literal remains a reader golden for the same three keys and values. Key-bit tests
  use the explicit packing policy and retain their independent zero-padding oracle; posting
  length checks require actual frames. Posting reconstruction tests combine a packed base of
  ordinals `1..40` with ordinary add-41/remove-40 deltas, expecting `1..39,41` in CAS and
  VALIDTIME across all three merging versioning strategies. A 44-byte frame must retain its
  322-byte ordinary length and hot classification. Engine commits remain covered for every
  versioning type, explicitly requiring mode-zero leaves.
- Benchmark contract: both default-writer key-width cohorts require flags `04`; the retired
  i32 RAW controls and logical contents are unchanged. No packed performance claim follows
  from these mode-zero benchmark cohorts.
- Verification: all 14 tests passed in `GoldenCompositePageTest`, `HOTLeafPagePackedKeyBitsTest`
  and `HOTPackedPostingDeltaTest`. Untimed allocation-benchmark setup and all eight operations
  passed for ZERO/REPEATED values at key widths 1/9. Command:
  `TMPDIR="$PWD/build/review-leaf-fixtures/tmp" ./gradlew --no-daemon --max-workers=2 -PtestHeapMin=256m -PtestHeapMax=2g -I build/review-leaf-fixtures/verify.init.gradle :sirix-core:reviewHOTPolicyFixtures :sirix-benchmarks:reviewHOTAllocationFixtures`.
  The isolated test task selects only these three classes. Evidence:
  `build/review-leaf-fixtures/focused-verification.log` and
  `bundles/sirix-core/build/test-results/reviewHOTPolicyFixtures/`.
  The initial filtered standard test invocation was interrupted after its task dependencies
  started unrelated auxiliary suites. No pre-fix run, complete suite or timing was performed.
- Vision check: restores format and read-correctness evidence without changing production
  policy or widening any work or allocation bound.
- Lesson: distinguish the production writer policy from every format its readers must support;
  see the updated [lesson fragment](../lessons.d/hot-leaf-packed-fixture-coverage.md).
