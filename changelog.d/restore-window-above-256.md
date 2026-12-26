---
section: Fixed
---
- **A restore window above 256 works.** `maxNumberOfRevisionsToRestore` accepted it, but under
  `INCREMENTAL` and `SLIDING_SNAPSHOT` a page could not be changed any more after 256 commits, and a very
  large window made reads run out of memory. Such a window now works like a window of 256.
