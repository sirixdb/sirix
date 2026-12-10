# Cache publication and writable HOT copies need different representations

- The compact-file reader suite found two crossed contracts. Its offset
  oracle still expected an allocated int array for the packed image.
  The test that exercised writable copies stopped at that stale assertion.
  The cache-charge test also counted the slot bytes without the on-frame
  directory.
- An independent read image is useful in the complete cache, but the older
  `copyForRead` API also provides writable capacity. Reusing it to preserve
  the packed body would make those copies reject mutation.
- At the time of this fix, the complete cache used a separate read-only
  copy operation. That packed-cache design was later removed; the current
  copy and cache-admission contract is owned by
  [HOT leaf copies](../HOT_INDEX_SPECIFICATION.md#34-leaf-copies).
- `HOTCompactFragmentReadTest.compactImageRejectsMutationAndCopiesRestoreWritableCapacity`
  checks the compact source, its writable copies and their independent
  mutations. The adjacent cache-charge test asserts the directory's extra
  retained bytes explicitly.
- See [the copy-contract lesson](../LESSONS.md#distinguish-writable-copies-from-cache-images).
