---
section: Fixed
---
- **Vector indexes keep what later commits change.** Vectors inserted or deleted after the commit that created
  the index were lost although the commit succeeded; they are stored now. An index whose number leaves a gap
  below it, such as 2 without 0 and 1, lost its highest key at the commit, so that the next vector replaced
  the description of the index; it keeps the key now. A resource written before this fix does not hold the
  lost vectors, so they have to be inserted again. An index stored without its highest key refuses further
  vectors; create one with another number for them.
