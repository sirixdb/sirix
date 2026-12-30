---
kind: row
---
| An import opened, committed and closed a write transaction for its caller. When the commit failed, `close` refused the changes that were left, and the transaction stayed open with nobody who could end it. | Who opens a transaction ends it on every path: after a failure roll back, then close. Test a call that owns its transaction with a commit that fails, and require that the next call works. | [Failed import keeps the writer](postmortems/failed-import-keeps-the-writer.md), `JsonNewVersionFailureTest` |
