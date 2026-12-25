---
section: Changed
---
- **A backup copies the resources and revisions that were current when it started, and writers go on
  while it copies (TXN-614).** `BackupManager.backupDatabase` used to pick each resource's head when it
  reached that resource and blocked its writers for as long as the copy took, so two resources could
  come from different moments. It now pins all resources and their heads at one instant and copies
  exactly those; later commits and later resources are not in the backup. Until it ends, dropping or
  replacing a pinned resource and `Databases.removeDatabase` fail at once with a "backup in progress"
  error and change nothing, where the removal of a database used to break the backup and the drop of a
  resource it was not copying at that moment used to succeed. `truncateTo` below
  a pinned revision is refused like below any other open reader (TXN-404). See [`docs/BACKUP.md`](docs/BACKUP.md).
