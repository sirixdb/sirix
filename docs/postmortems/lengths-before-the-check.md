# Bug: a damaged length ended in an out-of-memory error

- Fix / issue: finding S5 of the
  [format audit](../FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze); repaired by
  [FMT-246](../../spec/FMT-disk-format.md#fmt-246--a-length-is-compared-with-the-bytes-that-remain).
- Symptom: `OutOfMemoryError` or `NegativeArraySizeException` when a revision root, name page or path summary page with
  one flipped bit was read. A server reports that as a lack of memory, not as damage.
- Trigger: a flipped high bit in the length of the commit message or the user name or in the number of maximum
  node keys, levels or live-key bitmaps, with a checksum that matches or is switched off.
- Root cause: these readers predate the strict readers of the HOT and record pages. They read a length and
  allocated by it; the page size was known but not compared.
- Why tests missed it: the damage tests ran with checksums on, which find accidental damage first.
- Regression test: `MetadataPageLengthsConformanceTest`; the cases for each field fail before the change.
- Lesson: compare first, allocate second; see [LESSONS](../LESSONS.md). The counts inside a live-key bitmap belong to
  the RoaringBitmap library and stay unchecked.
