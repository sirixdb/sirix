---
section: Fixed
---
- **A refused XML move or rename changes nothing during a projection load.** While a projection index is built by
  the running load, `moveSubtreeTo...` and `setName` of an XML writer are refused. They counted as a mutation
  before that, so the refused call could commit the changes before it. JSON already asked first.
