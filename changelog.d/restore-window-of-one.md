---
section: Fixed
---
- **A restore window of 1 works with every versioning type.** With
  `maxNumberOfRevisionsToRestore(1)`, a resource under `INCREMENTAL` or `SLIDING_SNAPSHOT` could be
  written but not read back; without assertions its third revision silently missed most records. Each
  changed page is now stored in full, as under `FULL`. What larger windows store is unchanged. A
  resource that an earlier build wrote this way may have lost records already, so reading or changing
  its affected pages fails with an error that names the restore window: create it again from its
  source with this build.
