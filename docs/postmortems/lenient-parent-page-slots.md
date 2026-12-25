# Bug: a damaged parent page could be read as an empty one

- Fix / issue: `SerializationType.deserializeReferencesPage4` and `deserializeBitSet`; found while the
  parts of the 1.0 format were joined, before any release.
- Symptom: a four-slot parent page whose reference count was stored as 128 to 255 was read as a page
  without references, so everything below it was absent instead of refused. A count of 5 to 127 was
  read as that many references. A presence bitmap with zero bytes at its end was accepted; a negative
  length and a slot behind the last one of a full body failed with an exception of the JVM.
- Trigger: change the first byte of a four-slot body to `0x80`, or append a zero byte to a bitmap and
  raise its length. The checksum of the page has to match, so a changed byte on disk alone does not
  get this far; a faulty writer does.
- Root cause: the count was read as a signed byte, and a loop over a negative count runs zero times.
  FMT-207 forbids that a corrupt pointer becomes an empty subtree, but named the count of no body.
- Why tests missed it: the strict tests of FMT-207 and FMT-229 change the reference block and compare
  what follows the count. None changed the count itself or the length of the bitmap.
- Regression test: `ParentPageSlotsStrictTest`, for heap and segment input. Nine of its cases failed
  before the change and all pass after it.
- Lesson: see the fragment `lenient-parent-page-slots.md` in [lessons.d](../lessons.d/README.md).
