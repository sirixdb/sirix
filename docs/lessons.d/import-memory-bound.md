---
kind: row
---
| Replacing the intermediate commits of an import by one transaction made it atomic and took away the only thing that bounded its memory. | Before you take away a mechanism, list everything it does, not only what it is called after. What bounds the memory of a bulk operation is a requirement of its own, tested in the engine's unit (changed pages held) with two input lengths. | [Write-up](postmortems/2027-01-import-memory-grew-with-the-input.md), `ImportMemoryBoundTest` |
