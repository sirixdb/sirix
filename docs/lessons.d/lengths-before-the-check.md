---
kind: row
---
| Readers of the metadata pages allocated for a stored length before they compared it with the page, so one flipped bit ended in an `OutOfMemoryError`. | A stored length is compared with the bytes that remain before it is used. Overwrite every four bytes of each page kind with extreme values, not only the fields somebody thought of. | [Lengths used before the check](postmortems/lengths-before-the-check.md), `MetadataPageLengthsConformanceTest` |
