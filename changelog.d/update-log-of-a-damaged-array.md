---
section: Fixed
---
- **A JSON resource that has lost records can be changed again.** With the default settings, a commit that
  changed an array element behind a lost one used up all memory and ended the transaction. The update log
  now leaves the position of such an element open, as `[]`. It does the same when the lost record is an
  array element that an inner array sits in: the positions on and above that level stay open instead of
  reporting the index of another level.
