# Bug: overflow token validation followed destination allocation

- Fix / issue: review R1 and R2 on `fm/sirix-fp-s1-leaf-codec`, implementing
  [FMT-216](../../spec/FMT-disk-format.md#fmt-216--projection-overflow-envelope-and-codecs).
- Symptom: agreeing decoded sizes in corrupt overflow headers could reserve large heap and native
  destinations before the token stream was rejected. The operations guide also attributed LZ4
  decoding to a bundled adapter absent from the source.
- Trigger: `09 00 03 00 00 00 40 0c 00 00 00 02 fe 80 80 80 80 04 00 00 00 00 00 00`
  declares a gibibyte but its six token bytes contain only three one-byte literals.
- Root cause: a maximum expansion inferred from token-byte count was treated as evidence that the
  actual token stream produced its declared length. That necessary condition cannot establish
  token validity. Both ordinary and projection routes allocated from it before dispatching any of
  the three codecs. The documentation retained a removed LZ4 adapter design instead of describing
  the direct system-library call in `FFILz4Compressor.decompressSegment`.
- Why tests missed it: empty bodies and five-byte bodies failed the size ceiling; none exercised
  six bytes of tokens that passed it while still producing far less than declared. A native refusal
  test assumed malformed pages must reach the decoder, overlooking the earlier allocation contract.
- Regression test: `HOTLeafRefusalAllocationTest.tokenValidationRejectsForgedLengthsBeforeAllocatingDestinations`
  feeds the reported frame and zero-run/LZ77 equivalents through `PagePersister` on both routes,
  requiring every call to throw `IllegalStateException` within 16 KiB of thread allocation.
  The old path reserved at least a mebibyte for LZ77 or a gibibyte for either run codec before refusal;
  a counterfactual run is omitted to avoid those reservations.
  `PageKindOverflowFrameBoundsTest` derives malformed and accepted token forms from FMT-216,
  including overlapping matches, final literals, empty payloads and unread LZ77 terminal tokens.
  `ProjectionOverflowEncodingTest` retains writer/read round trips and checks native dispatch for
  valid output, and exercises native malformed-frame refusal directly through `decodeChecked`.
  Focused verification passed all 24 tests without skips on 2026-11-28. Command:
  `./gradlew --max-workers=2 --console=plain -I .gradle/review-overflow.init.gradle :sirix-core:reviewOverflowTest`.
  The worktree-local init script registers an isolated test task selecting only the three suites
  above and copying the core test JVM settings. Results:
  `bundles/sirix-core/build/test-results/reviewOverflowTest/`.
  The operations prose was checked against the LZ4 call and the exported native LZ77 symbols.
- Lesson: validate actual token production before allocating from untrusted decoded lengths;
  theoretical expansion bounds cannot replace validation. See the
  [lesson fragment](../lessons.d/overflow-token-preallocation.md), collected into
  [LESSONS.md](../LESSONS.md).
  Review R1 later found the broader HOT codec lesson still recommending the retired ceiling
  and deferring exact production to the decoder. That guidance now requires the actual-token
  scan before both destinations and limits the shared-grammar advice to decoder specialisations.
  Its documentation check follows the reported six-byte body and valid-frame path against
  FMT-216 and the shared reader's scan-before-reservation ordering; no prose-matching test is added.
- Follow-up: scanning ahead of every decode walked each valid frame twice and cost the short cold
  reads of the native gate 2 to 11 %. Since the
  [double walk fix](2026-12-02-overflow-token-scan-double-walk.md) the scan runs only for a payload
  beyond the reader's fixed decode landing; a smaller one is verified by its bounded decode, and the
  regression test above still holds on both routes.
- Vision check: corrupt stored bytes are refused before publication or decoded-size reservation;
  the bounded native decoder and kind-12/warm lookup paths remain intact. No default changes.
  End-to-end latency and mutation verification belong to the outer pipeline.
