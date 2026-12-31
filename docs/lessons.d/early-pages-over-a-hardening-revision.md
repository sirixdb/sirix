---
kind: row
---
| Every caller that writes a page before its commit had to remember to wait for the commit in the background. The bulk importer did not, and its values landed on the pages of the revision that was being synced. | The code that chooses the position in the file checks that the position is known. To test an overlap, hold the sync back and count the writes of everybody else. | [Early pages over a hardening revision](postmortems/2026-12-early-pages-over-a-hardening-revision.md), `SuccessorOfHardeningCommitTest` |
