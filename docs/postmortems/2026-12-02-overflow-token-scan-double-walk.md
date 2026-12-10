# Bug: every valid compressed overflow payload was walked twice on read

- Fix / issue: this change on `fm/sirix-fp-s1-leaf-codec`,
  [PR 1454](https://github.com/sirixdb/sirix/pull/1454); found by the native+PGO gate of
  2026-12-02. Specified by
  [FMT-216](../../spec/FMT-disk-format.md#fmt-216--projection-overflow-envelope-and-codecs).
- Symptom: the branch read slower than `main` on the four short cold queries of the bitemporal
  benchmark, in both profile-guided builds of the gate: cold Q1 +3 to +10 %, Q2 +4 to +11 % at the
  larger tier, Q3 +4 to +8 %, Q5 +2 to +7 %. Every answer was exact and no other read endpoint
  moved, so only the timed layer saw it. Hardware counters over the timed region of fresh processes
  (250,000-contract tier, `main` against the branch, each on its own store) named the kind of cost:
  user instructions +2.99 M on Q1 (74.3 M, +4.0 %), +1.71 M on Q2, +2.99 M on Q3 and +39.3 M on Q5,
  the same in every process; branch misses +9 to +16 %; kernel cycles and page faults equal.
- Trigger: any read of a compressed overflow page (kind 9): a projection column segment, a HOT
  overflow value or a record above the inline limit. Cold Q1 reads 101 of them, all LZ77, 152,617
  stored bytes; Q5 reads 1,451. Each payload decodes to at most 16 KiB.
- Root cause: FMT-216 forbids reserving a destination of the declared decoded length before the
  stored token stream is known to produce it. The
  [fix of 2026-11-28](2026-11-28-overflow-token-preallocation.md) met that by scanning the tokens of
  every compressed payload ahead of its decode. The requirement constrains a reservation, not the
  order of passes, and the decoders already enforce every bound the scan checks: the fix of
  2026-11-26 had put the input bounds inside the native LZ77 loop and into both run decoders. A
  valid frame was therefore walked twice on every read, once by `PageKind.validateOverflowLz77Tokens`
  and once by the decoder. An exact instruction trace of the timed region (Intel PT, symbol-keeping
  rebuilds of the gate images) put 2.88 M of Q1's 3.10 M extra instructions in that scan, more than
  the native decode of the same frames costs (2.56 M), and 0.29 M in the bounds of the guarded
  decoder; the index leaf code this branch is about read 0.29 M instructions *fewer* than `main`.
  The scan is a token-by-token loop with data-dependent branches, which is where the branch misses
  came from.
- Why tests missed it: nothing counted the work of an overflow read. The evidence asked of the
  2026-11-28 fix was refusal and heap allocation, and its write-up deferred latency to the outer
  pipeline; the leaf read benchmarks of this branch decode kind 12, not kind 9; and the work budgets
  had no counter for a token scan. A second pass that produces the same bytes is invisible to every
  result-checking test.
- Fix: a payload declaring at most 65,472 bytes is verified by its bounded decode. It decodes into
  a 64 KiB landing borrowed from the allocator at one fixed size, so no stored length sizes
  anything, and the payload array is allocated only after the decode has produced exactly the
  declared length. A payload beyond the landing keeps the scan ahead of any reservation. FMT-216
  now states this way of verifying beside the two it already allowed.
- Regression test: `OverflowPayloadDecodeWorkBudgetTest` reads valid payloads of 64, 16,320 and
  65,472 bytes on every codec and both overflow routes, and the page writer's own compressed output,
  and requires zero token scans; a payload of 65,473 bytes must be scanned once per read, which
  keeps the zero from being vacuous. With the scan ahead of every decode restored it fails all six
  cases with `overflow.tokenScans = 16, budget is exactly 0`.
  `HOTLeafRefusalAllocationTest.refusingAPayloadWithinTheDecodeLandingAllocatesIndependentlyOfItsDeclaredSize`
  holds the other half of the rule: a malformed frame declaring 65,472 bytes may allocate no more
  than the same frame declaring 64. With the payload array allocated before the decode it fails
  with `allocated 65408 more bytes`. `PageKindOverflowFrameBoundsTest` now reads every accepted and
  refused fixture on both routes and requires the same answer from each, and
  `payloadsOnEitherSideOfTheDecodeLandingReadBackOnEveryCodec` reads payloads one byte below, at
  and one byte above the landing. Commands:
  `./gradlew :sirix-core:test --tests 'io.sirix.budget.OverflowPayloadDecodeWorkBudgetTest'
  --tests 'io.sirix.page.PageKindOverflowFrameBoundsTest' --tests 'io.sirix.page.ProjectionOverflowEncodingTest'`
  and `./gradlew :sirix-core:dictionaryReadViewAllocationTest`.
- Measured effect: one native image carrying the fix and a run-time switch that restores the scan,
  against the gate's `main` image, eight fresh processes each. With the scan: +2.97 M user
  instructions on Q1, +1.71 M on Q2, +2.97 M on Q3, +39.2 M on Q5. With the fix: +0.08 M, −0.03 M,
  +0.08 M and +1.54 M (+0.1 %), with branch misses and user cycles back within the run-to-run spread
  of `main`. The remainder is the guarded decoder's input bounds. Counters, not timings: the paired
  native gate decides latency.
- Lesson: a requirement to verify before reserving is met by where the first reservation sits, not
  by an extra pass; when the decoder already enforces the bounds, let it be the verification and
  count the work of the read path in a budget. See the
  [lesson fragment](../lessons.d/overflow-token-scan-double-walk.md), collected into
  [LESSONS.md](../LESSONS.md) (see the [fragment convention](../../changelog.d/README.md)).
- Vision check: corrupt stored bytes are still refused before publication and before any
  reservation a stored length sizes, on both routes; a valid read does the work `main` does plus the
  guarded decoder's bounds. No default and no stored byte changes.
