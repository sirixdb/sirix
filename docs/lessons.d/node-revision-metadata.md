---
kind: row
---
| Independent write paths skipped revision stamps or linked a record to its own revision. | Model the changed keys from edits, including direct membership and neighbour links. Check each predecessor after several edits in one commit and a cold reopen. | [Node history](postmortems/node-revision-metadata.md), `NodeRevisionPropertyTest` |
| A field write that resizes a record can unbind its write singleton, so every later write of the same fixup is dropped. | End each prepared-record sequence with an install rather than relying on the record staying bound; it costs nothing while it is. | [Node history](postmortems/node-revision-metadata.md) |
| Synthetic document identity was given newly persisted history that was outside the requested stored-node metadata. | Distinguish key 0 from the ordinary root element/object; verify unchanged compact bytes and slotted placeholders against base golden vectors before extending stored state. | [Node history](postmortems/node-revision-metadata.md) |
| A class-specific record test does not exercise the history contract through the cursor or its independent write paths. | Associate the history and replay behavior suites with the affected representations and writers, and check cursor getters against operation-derived revisions before materialization. | [Node history](postmortems/node-revision-metadata.md), `NodeRevisionTest` |
