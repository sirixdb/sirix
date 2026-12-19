---
kind: row
---
| A timestamp range opened two readers for a single revision, one sentinel carried two meanings, and a second range implementation behind the decorator kept the old answer. | Resolve both bounds before allocating readers, verify active counts on success and failure, keep "this revision holds no document" distinct from "the resource did not exist yet", and give an operation one implementation on the interface the decorator delegates rather than branching on the concrete class. | [JSON range sessions](postmortems/json-range-session.md), `OpenRevisionsTest` |
