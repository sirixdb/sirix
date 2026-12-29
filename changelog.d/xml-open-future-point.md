---
section: Fixed
---
- **`xn:open` at a point after the last commit follows later commits** - an XML collection kept the
  document it had opened for a point in time, so a store that stayed open answered the same future
  point from the old revision after a commit. A point is now resolved to the revision it selects and
  read through the same kept document as that revision number, so a lookup by time opens no reader of
  its own and later commits are visible.
