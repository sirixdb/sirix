---
section: Fixed
---
- **Updates of objects with many members.** An update of one member read the names of all members, each with a walk from
  the first one. Inserting into an object of 8,000 members took 2 seconds and takes 0.3 now.
