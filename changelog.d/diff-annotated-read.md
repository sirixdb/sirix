---
section: Added
---
- **Diff-annotated JSON resource reads.** Compare two revisions using
  `withMetaData=all&diffAgainst=<old revision>` on the existing resource GET.
  Inspect change types, old values, deleted ghosts and exact per-type change totals.
  Depth and change budgets group hidden changes; unchanged sibling runs compress
  wide levels. Side-qualified subtree and child-range requests let clients drill
  into either revision without retrieving an entire document. Existing flat diff
  and ordinary resource reads remain available.
