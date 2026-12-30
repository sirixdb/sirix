---
kind: row
---
| A call that commits and closes for its caller threw when only the close failed. The revision was stored, and a caller who tried again stored the content twice. | After the commit returned, a failure is logged and never thrown (`CommittedWriter.close`). Fail the close of the writer that follows the commit, through every interface. | [Import close hides the stored revision](postmortems/import-close-hides-the-stored-revision.md), `ImportCloseFailureTest` |
