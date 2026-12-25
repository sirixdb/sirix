# Bug: HOT node search on processors with 128-bit vectors

- Fix / issue: part of [#1482](https://github.com/sirixdb/sirix/issues/1482);
  [CONV-310](../../spec/CONV-conventions.md#conv-310--kernels-with-a-pinned-vector-width).
- Symptom: on a processor whose vectors have 128 bits (AArch64 NEON: Apple Silicon, Graviton), and on
  x86-64 with `-XX:MaxVectorSize=16`, the indirect HOT pages that a lookup passes allocated on the
  heap. With one byte per partial key and nine or more children it was 304 bytes: three byte arrays,
  two boolean arrays, three vectors and a mask. With two bytes per key it was 272 or 480 bytes, with
  four bytes 256 to 832, for two children as well. A page that gathers its discriminative bits from
  distant key bytes allocated 640 bytes more. With 256-bit vectors the same searches allocate nothing.
  All results were correct on every machine.
- Trigger: a point lookup, a range start or an insert through any HOT index on such a processor. The
  JVM's compiler tier does not matter: the code stays the Vector API's Java code when it is compiled.
- Root cause: `SparsePartialKeys` pinned `SPECIES_256` and chose between vector and scalar form with
  `BYTE_SPECIES.length() >= MAX_ENTRIES`. A pinned species reports its own number of lanes, 32, on
  every machine. The comparison was a constant and the scalar form was unreachable. `HOTIndirectPage`
  built a 256-bit shuffle for its gather with no guard at all. Neither asked the processor.
- Why tests missed it: the results are the same in both forms, so no functional test could see it. The
  same fault in `HOTLeafPage` was found in November
  ([write-up](2026-11-17-hot-leaf-vector-width.md)) and got an allocation budget in a JVM with 16-byte
  vectors, but that budget covers only the search inside a leaf. Nobody looked for the same guard in
  the page above it. The budgets that descend through indirect pages run at the machine's width, and the
  Linux runners have 256-bit vectors.
- Regression test: `HOTNodeLookupAllocationTest`, an exact-zero budget for one, two and four bytes per
  partial key, 2, 8, 9, 16, 17 and 32 children, with and without a gather. It runs in
  `:sirix-core:hotLeafNarrowVectorAllocationTest` (16-byte vectors), where 34 of its 36 cases failed
  before the change, and in `:sirix-core:topTierAllocationBudgetTest` (normal width), where its cases
  passed before and after. At normal width it measures the gather for eight discriminative bits only.
  With more of them the result depended on what the JVM had compiled before: run alone, 10 of those 12
  cases allocated 64 bytes per lookup, on the unchanged code too, because C2 passed the gathered vector
  to a call as an object. CONV-310 names that as its open part. `HOTNodeRoutingPropertyTest` holds each form to a plain reference at both
  widths. `pinned_vectors.py` refuses the constant guard in the sources: it reported the three guards and
  the three undecided files before the change. Its first version knew only the names `SPECIES_256` and
  alike. It now also finds a species built from a pinned shape, a renamed species or size and an unused
  import of the decision, and it no longer refuses a comparison with a computed value such as
  `last - first + 1`.
- Choice of the other form: a loop over 128-bit vectors is the fastest form once the top compiler tier has
  compiled it, but before that it allocates in Java code, for an int node of 32 children more than the
  old form did (1,480 bytes against 920). The form taken uses no vectors, so it allocates nothing in any
  tier. `NarrowSubsetSearchAllocationTest` holds that in a JVM without the top tier.
- Side effect: a node without the shuffle is 64 bytes smaller. `HOTCommitAllocationBudgetTest` pinned the
  size of the larger one and failed on macOS only. It now states both sizes (352 and 288 bytes) and runs
  in the JVM with 16-byte vectors as well.
- Lesson: when a guard turns out to be a constant, search the whole source tree for the same expression
  before closing the bug, and let a check keep searching. See the
  [lesson fragment](../lessons.d/hot-node-vector-width.md).
