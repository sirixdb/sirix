---
section: Fixed
---
- **An import keeps the identity of what did not change (JAPI-309).** `xn:import` gave each entry the
  node key of its left neighbour when one entry was inserted before them, so the history of a text
  ended in another text. `jn:import` gave new keys to entries that were only renumbered. Equal parts
  are matched first now, then similar ones, position last; the script for one change is one operation.
  JSON field identity follows [JAPI-308](spec/JAPI-java-api.md#japi-308--a-new-version-keeps-the-identity-of-its-fields).
  Histories already written keep their keys. The Java API loses `NodeComparisonFactory`, its default
  and the classes of the old matching: `FMSE.createInstance()` and `FMSE.createWithIdentifier(name)`
  take no factory any more.
