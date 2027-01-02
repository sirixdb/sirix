---
kind: row
---
| A transaction that built a projection and then edited a record could not commit when a column needed more than 512 bytes: the page of the build still waited in the append batch, and the storage refused to replace it. | A refusal that guards an internal invariant must not be reachable by a legal sequence of user steps; settle the state instead. Test every sequence on both sides of each size that changes how a value is stored. | [Write-up](postmortems/projection-build-then-edit.md), `ProjectionBuildThenEditTest` |
