---
section: Fixed
---
- A query over a projection no longer returns values of a revision that `truncateTo` removed.
- `XmlNodeReadOnlyTrx.getValueNode()` returns the node; it threw a `ClassCastException` for every node with a value.
