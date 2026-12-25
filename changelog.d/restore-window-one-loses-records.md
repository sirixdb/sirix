---
section: Fixed
---
- **A restore window of one no longer loses records.** With `maxNumberOfRevisionsToRestore(1)` and
  `INCREMENTAL` or `SLIDING_SNAPSHOT`, the third commit of a page dropped the records it did not
  change. Every commit now writes the whole page, as that window asks for. Other windows were not
  affected ([VER-302](spec/VER-versioning-bitemporal.md#ver-302--restore-window-is-not-retention)).
