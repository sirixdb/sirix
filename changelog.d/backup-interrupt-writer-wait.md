---
section: Fixed
---
- **Interrupting a backup that waits for a writer lock keeps the thread's interrupt status.** The
  backup failed as it should, but the caller's interrupt was lost, although it was kept when the backup
  waited for a derived resource.
