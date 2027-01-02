---
kind: row
---
| A test mocked a node class. The inline mock rewrote the methods of its superclass for the whole process, so that a later test counted 48 allocated bytes for each record written by real nodes. | Use a real object where the class lies on a hot path; where a mock is needed, count allocation in a process of its own. Look for a mock before noting an allocation test as one that comes and goes. | [Write-up](postmortems/mocked-node-made-every-node-allocate.md), `NamedUnreadablePageTest`, `DocumentRootHeapEncodingTest` |
