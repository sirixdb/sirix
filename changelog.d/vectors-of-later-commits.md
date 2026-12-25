---
section: Fixed
---
- **Vector indexes keep what later commits change.** Vectors inserted or deleted after the commit that created
  the index were lost although the commit succeeded; they are stored now. A resource written before this fix
  does not hold the lost vectors, so they have to be inserted again.
