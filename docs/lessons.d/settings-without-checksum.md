---
kind: row
---
| The settings files and index catalogues had no checksum, so one flipped bit changed a restore window, a path or an index definition and with it query answers, without a message. | Every file a reader takes a decision from ends with a checksum that is always verified. Test damage by flipping every bit of every file of a store, not only of the page file. | [Settings without a checksum](postmortems/settings-without-checksum.md), `TextFileChecksumConformanceTest` |
