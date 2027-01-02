---
section: Added
---
- **The changes between two revisions of a JSON resource as a tree**, on
  `GET /{database}/{resource}/diff?format=tree`.
  Inspect change types, old values, deleted ghosts and exact per-type change totals.
  Depth and change budgets group hidden changes; unchanged sibling runs compress
  wide levels. Side-qualified subtree and child-range requests let clients drill
  into either revision without retrieving an entire document. The flat list remains the default.
