---
kind: row
---
| An analyzer may miss a resource closed through a method reference in `finally`. | Trace all exits through the shared cleanup helper before changing ownership. Keep TXN-307's successful commit visible even if cleanup fails; scope any justified analyzer suppression to the allocation. | [XML import CI findings](postmortems/xml-import-ci-findings.md), `ImportCommitFailureTest` |
