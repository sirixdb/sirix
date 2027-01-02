# Bug: an interrupted restore passes for a database

- Fix / issue: case 33 of the [loss search](../../LOSS-SEARCH.md); TXN-614, clause 7.
- Symptom: after a power loss during a restore the target counts as a database, and opening it fails with "the file does not end with a
  last member 'checksum'".
- What is lost: nothing. The backup is whole, and opening the target is refused.
- Trigger: the power fails after the settings file was made in the target and before its contents were forced.
- Root cause: that the settings are the last file is not enough. A name can be durable before its contents. The backup renames a finished
  file into place, the restore copied into place.
- Repair: the restore writes its settings with the method of the backup.
- How it was found: random histories of whole resources with power losses, once they took backups and restored them (`ResourceLossSearch`):
  2 of some 60 histories, with 40 power losses each.
- Since when: 30 December, when the settings became the last file. In main they are copied in place as well, and among the other files.
- Why tests missed it: they end the process between two steps. A process that ends leaves what it wrote; a power loss does not.
- Stored bytes: the same.
- Regression test: `UnfinishedRestoreTest`, for the backup and the restore.
- Lesson: last is not enough ([lesson](../LESSONS.md), fragment `restore-settings-in-place`).
