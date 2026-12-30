---
kind: row
---
| A record was written with a mark that did not describe its bytes, because reading the bytes changed the value the mark was taken from. | Write a mark and its bytes from one read, and test a setting with values on both sides of every size at which the storage changes. | [Compressed text](postmortems/compressed-text.md), `CompressedTextRoundTripTest` |
