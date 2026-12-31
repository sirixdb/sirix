---
kind: row
---
| Recovery repaired the revision records that did not read as intact. After a failed force the page cache shows intact bytes that the device does not hold, and no later force writes them. | After a failed force, list everything that this force should have covered, and write all of it again before you force. Do not decide by reading. A test of such a recovery must lose the power after enough further commits that the redundant copy is gone. | [Revision records after a failed force](postmortems/2026-12-revision-records-after-failed-force.md), `RevisionRecordsAfterFailedForceTest` |
