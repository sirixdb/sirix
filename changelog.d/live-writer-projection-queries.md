---
section: Fixed
---
- Queries through an executor over an open write transaction no longer fail when a projection cannot
  answer them. Comparisons, and columns with values that a projection does not represent, are answered
  from the document over the same transaction. The first query is safe beside a timed commit.
