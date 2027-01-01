---
section: Fixed
---
- **Equality of stored arrays and objects.** Two items of a stored document are equal if they are the same array or
  object of the same revision. Before, arrays of different revisions, resources and databases were equal if their node
  keys were, and two readings of one object were not. An object keeps showing the revision it was read from after an
  update.
