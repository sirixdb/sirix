---
section: Changed
---
- **A diff of a subtree no longer compares the whole subtree when little changed.** A diff read of
  two revisions without recorded operations now finds the changes of a selected subtree from the
  changed pages, as it already did for the whole document (REST-309).
