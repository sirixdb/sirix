---
kind: row
---
| Two imports closed their staged document by hand, because its `close` could throw and hide a stored revision. An analyzer saw a leak, and the obvious repair, try-with-resources, would have reported a stored import as failed. | Give the rule to the class that is closed: a `close` that runs after the outcome is decided logs its failure and throws nothing. Prove it with a removal that does fail after the commit. | [XML import CI findings](postmortems/xml-import-ci-findings.md), `ImportStagingRemovalTest` |
