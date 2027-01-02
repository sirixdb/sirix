# Bug: a scan allocates an array for each key

- Fix / issue: found on 2027-01-02 while looking for the cache misses that packed gaps had added to a scan of a whole CAS index.
- Symptom: the scan took fewer instructions than before packed gaps, but had 11 % more misses of the first-level cache. Nearly all of the added ones missed the last level too.
- Trigger: a list of keys that a reader turns into a bitmap, either because it is longer than 512 keys or because the caller asks for `NodeReferences#getNodeKeys`.
- Root cause: `Roaring64Bitmap#add` takes `long...`. Each call with one key makes an array of one `long`, 24 bytes. The compiler removes the array where it inlines the whole call. Packed gaps changed what is inlined,
  so in `NodeReferences#getNodeKeys` and `ChunkAccumulator#spillToBitmap` the arrays stayed. New memory is not in any cache, so each 64 bytes of it is a miss. Neither the stored list, the decode buffer nor the page header was the cause.
- Why tests missed it: allocation was counted without escape analysis, where the new code allocates less in total. The budget for long lists covers the test of one key, the read into an array of the caller and the fold, but not a read into a bitmap.
- Repair: `addLong`, which takes one key and makes no array, in all places of the index readers and writers that add a single key.
- Regression test: `LongPostingListAllocationBudgetTest#aBitmapOfTheKeysCostsOnlyWhatItsKeysCost` compares a read with a bitmap to which the same keys are added directly. Three of its five rows fail without the repair: 74,440 bytes where the bitmap alone takes 50,128.
- Lesson: [one value and a method for many](../lessons.d/an-array-for-each-key-of-a-scan.md)
