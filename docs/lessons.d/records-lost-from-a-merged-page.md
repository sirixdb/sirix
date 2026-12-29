---
kind: row
---
| Combining the fragments of a page moved records out of it that no longer fitted. The page written next copied slots only, so those records were lost without an error. | When a record can be stored in several forms, let the copy handle each of them, and fail on a source that holds none. Test values that fit alone but not together, and write a page again after its fragments were combined. Switch off features that rewrite the whole page, such as the diff log, or they hide the loss. | [Records lost from a merged page](postmortems/2026-12-25-records-lost-from-a-merged-page.md), `RestoreWindowConformanceTest`, `RestoreWindowPropertyTest`, `SlotCopyRefusalTest` |
