# Bug: a large row page could be read only by the thread that loaded it

- Fix / issue: the commit that adds this file; no issue. Requirement
  [FMT-272](../../spec/FMT-disk-format.md#fmt-272--row-pages-are-read-in-place). In no release: it needs row pages in a store.
- Symptom: `WrongThreadException` for every read of the page by another thread, and for giving it back. The page is in the cache
  that all threads share, and a page is often loaded by a thread that reads ahead, so already the first reader can fail. No
  wrong value was returned.
- Trigger: a page whose memory is larger than 256 KiB. Three ways lead there: texts that are written out behind the body (FMT-278),
  for example objects with a text of 1,000 bytes and eight of 128 letters; the bodies of several fragments, which may have 32 MB together; and a
  body of more than about 174,000 bytes, because it is read to a place with half as much room again. The last two are older than packed
  columns.
- Root cause: page frames have at most 256 KiB. What is larger comes from the allocator as memory of the calling thread alone, which its
  documentation says and which fits its other callers, who give it back on the same thread. A slotted page never has more than the largest
  frame, so the rule "a cached page belongs to no thread" was never written down for whoever allocates one.
- Fix: `RowFrames` gives row pages their memory: a page frame up to 256 KiB, above that a slab, which every thread can use and give back.
- Why tests missed it: the test of the largest merge opened, read and closed it on one thread. The histories have small texts, and
  their pages stay far below the limit.
- Regression test: `LargeRowPageConformanceTest`, one test for each way. Before the fix all three failed with
  `WrongThreadException`; each also checks that the memory comes back.
- Lesson: see [LESSONS](../LESSONS.md); its text is in `docs/lessons.d/row-page-larger-than-a-frame.md`.
