---
section: Fixed
---
- A crash while a resource with temporal aggregates is removed no longer leaves its hidden companion behind. It blocked the name for
  a store in one step, and after a second crash the database could not be opened.
