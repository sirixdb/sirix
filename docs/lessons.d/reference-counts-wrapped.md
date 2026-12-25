---
kind: row
---
| The count of values of a path was an `int` with an unchecked `++`; the writer stored a negative number in silence and the next reader refused the store. | A persisted counter is as wide as what it counts and grows with `Math.incrementExact`. Test it by setting it to the limit of its field and adding one, through a commit and a reopen. Let the model of a property test count with exact integers, not with the type under test. | [Reference counts](postmortems/reference-counts-wrapped.md), `ReferenceCountLimitTest`, `ReferenceCountPropertyTest` |
