---
kind: row
---
| Failed imports closed their database before removal, permitting a later user's commit to be deleted; constructor failures bypassed rollback entirely. | Hold ownership until rollback finishes, and test a user at ownership release plus failed initialization followed by retry. | [Shredder rollback ownership](postmortems/2026-12-29-shredder-rollback-ownership.md), `TakenShredderTargetTest` |
