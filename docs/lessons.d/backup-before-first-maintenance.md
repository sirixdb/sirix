---
kind: row
---
| A backup asked whether a companion's history had to go back. Until the maintenance had looked for the first time the flag said no, and the revision was removed during the copy. | A flag that one thread finds out and another one reads has three states: yes, no, and not known yet. The reader must not get "no" for "not known": it finds out itself, under the same lock. Test the order in which the reader comes first. | [Write-up](postmortems/backup-before-first-maintenance.md), `BackupBeforeFirstMaintenanceTest` |
