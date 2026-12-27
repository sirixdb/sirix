---
kind: row
---
| A projection's commit failed after 50 batches at the front of an array: the step that shortens order labels looked at a fixed number of siblings, and a batch was larger. Moves could store two rows in the wrong order without an error. | When a repair step has a fixed bound, test it with inputs beyond the bound, and derive its cost from what was added since it last ran. Compare index order with the document after random moves. Exercise a batch that crosses a limit midway and check that the repair visits the item that crossed it. Defer label repair until every batch of the owning logical operation has consumed its saved labels. | [Order labels](postmortems/projection-order-label-exhaustion.md), `ProjectionOrderLabelTest`, `ProjectionOrderHistoryPropertyTest` |
