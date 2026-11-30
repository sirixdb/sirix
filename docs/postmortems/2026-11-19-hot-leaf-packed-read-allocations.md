# Packed HOT readers allocated transient wire views

- The normal-width clean fork of `HOTLeafCodecAllocationTest.encodedPathsAddNoAllocation`
  recorded 168 extra bytes per packed borrowed projection lookup. Compact packed fragments
  allocated 44 to 48 extra bytes per read across the two fixtures.
- The borrowed selector constructed a body descriptor, a heap segment wrapper and a
  segment slice even though only the selected value escaped. The compact reader created
  a descriptor and slice for the input, then a second descriptor for the copied frame.
  Eliminating the redundant int directory did not cover those wrappers.
- A synchronous borrowed selector now uses confined scratch and clears its backing
  before returning the independent result. Array-backed frames use the array directly.
  A materializing reader adopts native input when it owns the frame, or rebases the
  existing unpublished descriptor to its independent copy.
- The existing clean-fork gate compares the same raw and packed operations and reports
  all eight allocation deltas. The documented 128-bit fork runs the same assertion.
- See [the ownership lesson](../LESSONS.md#reuse-unpublished-packed-wire-views).

## GraalVM image-copy follow-up (2026-11-30)

- Fix / issue: local test finding T1 on `fm/sirix-fp-s1-leaf-codec`.
- Symptom: on Oracle GraalVM 25.0.3, both packed nine-byte-key cohorts exceeded
  the unchanged raw allocation budget in `copyIfFits` and `copyVerifiedFrame`.
  Over 4,096 copies, raw allocated 18,153,472 bytes and packed 18,219,008 bytes:
  16 extra bytes per page.
- Trigger: 32 projection keys sharing an eight-byte page prefix, with 128-byte
  values, read under the explicit KEY_U8/VALUE_U8 packing policy. The production
  mode-zero writer policy is unaffected.
- Root cause: passing the image constructor's temporary `ByteArrayBytesIn` to
  the generic packed-body reader prevented GraalVM from eliminating that
  24-byte cursor. Together with the retained body descriptor, its allocation
  outweighed the smaller packed frame. The raw constructor eliminated its cursor.
  The descriptor now receives the owned array and directory offset directly;
  both entry points share dimension, region-size and initial-offset validation.
- Why tests missed it: the C2 narrow-vector allocation fork passed; that result
  did not establish the budget on GraalVM. The existing normal allocation fork
  caught the regression when run on that supported runtime.
- Regression test: the existing
  `HOTLeafCodecAllocationTest.encodedPathsAddNoAllocation` failed before the fix
  (exit 1, two failing cohorts) and passed afterward (exit 0, all four cohorts),
  with identical fixtures and bounds. Packed image copies now allocate
  18,120,704 bytes over 4,096 copies, eight bytes per page below raw. Command:

  ```sh
  ./gradlew --no-daemon --max-workers=2 -PtestHeapMin=256m -PtestHeapMax=2g \
    -Dorg.gradle.jvmargs=-Xmx2g :sirix-core:dictionaryReadViewAllocationTest \
    --tests io.sirix.page.HOTLeafCodecAllocationTest
  ```

- Focused follow-up: all 61 cases in `HOTProjectionImageTest`,
  `HOTProjectionImageSelectBoundsTest`, `HOTLeafBodyEncodingTest` and
  `ProjectionSortedGroupRoutingWorkBudgetTest` passed (exit 0), covering owned
  bytes, packed lookup, rejection and unchanged selective-read work bounds.
  All four allocation cohorts also passed in the separate
  `hotLeafNarrowVectorAllocationTest` C2 fork (exit 0).
- Lesson: keep temporary cursors local when retaining a wire descriptor, and
  check allocation on each supported compiler; see the
  [lesson fragment](../lessons.d/hot-leaf-codec.md#reuse-unpublished-packed-wire-views).
