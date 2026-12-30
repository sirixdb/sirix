---
kind: row
---
| A list of checksums was put in front of the header of a page. A scan that finds the column table from the first 256 bytes then read whole pages when the list was long. | Before a field of variable length goes in front of others, look for every read of a fixed length that has to reach behind it, and count the reads with the longest field. A silent fallback needs a test that counts it. | [Checksum list in front of a bounded read](postmortems/2026-12-30-checksum-list-in-front-of-a-bounded-read.md), `OlderFragmentChecksumsColumnReadTest` |
