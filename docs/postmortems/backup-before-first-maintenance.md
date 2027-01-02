# Bug: a backup right after an opening fails

- Fix / issue: case 31 of the [loss search](../../LOSS-SEARCH.md); TXN-613, TXN-614.
- Symptom: `Copy of resource x$derived at revision n failed`, `Revision n was removed from ... while it was copied`. The next backup mostly succeeds.
- What is lost: nothing. The backup removes its target and says that it failed.
- Trigger: a resource with a hidden companion for temporal aggregates, part of whose history no longer belongs to the resource: after a
  crash, and whenever no temporal aggregate is declared. The backup starts before the maintenance has looked at the companion for the first
  time since the database was opened. A backup of a closed database opens it and is always that early: 3 of 120 failed.
- Root cause: "nothing has to go" and "nobody has looked yet" were the same answer. The backup asks under the right lock, but the field that it reads is set by
  the first pass of the maintenance.
- Repair: the question looks first if nobody has, and removes what has to go. This is the work which the first pass would do, under the same lock, so it is done once
  either way. If somebody reads the part that has to go, the answer is yes and the backup does not start, as before.
- How it was found: random histories of whole resources with backups between their calls (`ResourceLossSearch`).
- Since when: 30 December, when backups stopped to hold the companion during the copy. In main it is locked until the copy is done.
- Why tests missed it: they let the maintenance catch up before the backup, or stop it.
- Stored bytes: the form is unchanged.
- Regression test: `BackupBeforeFirstMaintenanceTest`: the first pass runs in the middle of the copy, and a reader that holds the part which has to go.
- Lesson: a flag that is set late has three states ([lesson](../LESSONS.md), fragment `backup-before-first-maintenance`).
