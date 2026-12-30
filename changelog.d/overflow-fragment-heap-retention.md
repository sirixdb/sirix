---
section: Fixed
---
- **Histories of large XML and JSON values use less Java heap.** Cached revision fragments
  share a bounded heap budget for written overflow values, and FSST preparation leaves unchanged,
  already-stored overflow values on disk. A history of 1,100 large XML records with a commit
  every three changes now fits a 1 GiB heap.
