---
section: Fixed
---
- **`xn:open` at a point after the last commit follows later commits** - an XML collection kept the
  document it had opened for a point in time, so a store that stayed open answered the same future
  point from the old revision after a commit. The kept document is now used only while its revision is
  still the one the point selects.
