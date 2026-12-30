---
kind: row
---
| A page got a new field that owns memory. `close()` released it, `reset()` did not, because each of them lists the fields by itself. | Whoever adds a field to an object that can be used again looks for each method that empties it, and lets them share the step. | [Rows of a page that is used again](postmortems/rows-of-a-page-that-is-used-again.md), `RowLeafConformanceTest.aPageThatIsUsedAgainHasNoneOfItsRows` |
