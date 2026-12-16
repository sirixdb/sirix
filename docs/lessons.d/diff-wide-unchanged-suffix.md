---
kind: note
---
- Preserve unchanged child-order evidence through diff run construction. Once the union
  of affected direct children has been processed, stored parent totals minus the prefix
  give an exact unchanged-suffix run without visiting every sibling, even for heterogeneous
  subtree sizes. Check both old and new ancestor edges so nested deletes remain visible.
  ([Postmortem](postmortems/2026-12-diff-wide-unchanged-suffix.md))
