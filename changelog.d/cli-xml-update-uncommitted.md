---
section: Fixed
---
- **The command line can replace XML nodes, and refuses a node id that does not exist.** `update` with insertion mode `replace`, or without a mode, failed on every XML resource. For JSON and XML a missing node id silently changed the first child of the root; it is now an error and nothing is written.
