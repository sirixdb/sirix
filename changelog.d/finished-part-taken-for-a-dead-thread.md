---
section: Fixed
---
- A transaction with `KEEP_OPEN_ASYNC_COMMIT` no longer refuses everything but its close when the background part of a
  commit finishes at the moment another call waits for it. The revision was durable, and changes made after it were lost.
