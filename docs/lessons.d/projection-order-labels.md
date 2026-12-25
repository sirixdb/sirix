---
kind: row
---
| A projection's commit failed after 50 batches at the front of an array: the step that shortens order labels looked at a fixed number of siblings, and a batch was larger. Moves could store two rows in the wrong order without an error. | When a repair step has a fixed bound, test it with inputs beyond the bound, and derive its cost from what was added since it last ran. Compare the order of an index with the document after random moves, not only its values. | [Order labels](postmortems/projection-order-label-exhaustion.md), `ProjectionOrderLabelTest`, `ProjectionOrderHistoryPropertyTest` |
