# Bug: full HOT reads retained their packed wire representation

- Fix / issue: S1 unchanged decoded-cache acceptance failure (`test-2`).
- Symptom: a full cold read followed by a real `ShardedPageCache` hit retained
  766 packed slot bytes instead of the original 17,024 ordinary slot bytes.
  Values were correct, but warm lookups executed the packed search path.
- Trigger: serialize 128 one-byte projection keys with identical 128-byte values,
  deserialize the complete leaf, and publish it in the page cache.
- Root cause: full materialization and compact fragment reading shared a packed-body
  retention path. `copyForCache` also deliberately preserved that body. Neither
  boundary restored the ordinary slot grammar required by S1. Wire compression had
  consequently become a change to the cached representation.
- Why tests missed it: round-trip tests checked logical values; other assertions
  explicitly expected retained packed bodies and shared value references after full
  reads. They encoded the implementation's representation choice instead of S1's
  ordinary-cache contract. The live SDK probe exposed the missing boundary assertion.
- Regression test: `HOTLeafDecodedCacheTest`, run with
  `./gradlew --no-daemon --max-workers=2 :sirix-core:test --tests io.sirix.page.HOTLeafDecodedCacheTest`.
  All four cases failed before the fix (766 or 16,768 bytes versus 17,024).
  They pass after direct expansion into ordinary allocator-owned slots. The oracle
  is FMT-211's ordinary slot grammar and independently created source slot bytes;
  it also checks cache hits, input reuse, values, revision, completeness and side references.
- Repair: full reads decode into their own frame without transferring the input
  decompression frame. Compact fragments remain packed until copied for ordinary
  cache publication. Both boundaries share the existing ordinary-slot expansion
  logic, including group prefixes, aliases and frame-of-reference postings. A full
  decoder reuses synchronous thread-local body scratch and clears its borrowed input
  on success and failure. Empty byte-handler pipelines skip the redundant staging
  copy for packed full HOT reads, which already acquire their own destination frame; this
  preserves the existing allocation bound rather than widening it. Side-reference
  database/resource IDs are still fixed before the leaf is published.
- Focused verification: 130 functional/ownership/work-budget cases and 11 clean-JVM
  allocation cases passed. The changed-line PIT run covered all 44 mutants: 41 were
  killed in lane; the three allocation-only survivors were independently injected
  and killed by `HOTLeafCodecAllocationTest#encodedPathsAddNoAllocation`, with
  passing baselines, failing injections and restored source hashes recorded in
  `.github/mutation-dispositions.toml`. No work or allocation bound was widened.
- Vision check: restores the promised cold-to-warm boundary and preserves the
  existing counted-cost contracts in [STRATEGY.md](../../STRATEGY.md#vision).
- Limits: this repair proves the decoded-cache contract, not bytecode identity or
  latency parity with the baseline. Paired timing remains the outer validation
  executor's acceptance work.
- Lesson: assert the representation promised at the cold-to-warm boundary as well
  as returned values; see the [lesson fragment](../lessons.d/hot-leaf-decoded-cache.md)
  for collection into [LESSONS.md](../LESSONS.md).
