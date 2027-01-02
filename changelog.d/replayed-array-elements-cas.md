---
section: Fixed
---
- **A copied history finds the elements of a renamed array.** When a JSON resource was copied with its
  revisions into one with a CAS index over all paths, and an array got a name that another field had
  already, a lookup under the new path missed the array's values and one under the old path found
  them.
