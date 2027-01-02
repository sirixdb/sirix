---
kind: row
---
| Index maintenance inside a rename waited for the background flush, whose end gives back the record pages it wrote; the rename went on with a record in memory that was no longer its own. | A wait for background work is a change of state when the end of that work releases memory. Do not add one below an operation that holds a record. Test with released memory overwritten, otherwise the old bytes hide the fault. | [Write-up](postmortems/rename-during-background-flush.md), `ProjectionBuildThenEditTest` |
