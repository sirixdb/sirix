---
section: Fixed
---
- **The number of values of a path and of a name no longer wraps at 2^31.** Both counts were a signed
  32-bit field that was incremented without a check. The value after the 2,147,483,647th of one path
  stored a negative count, and the store could not be opened normally afterwards. Both are now
  unsigned variable-length numbers up to 2^63 - 1 with an exact increment, one byte instead of four for
  a count below 128. `getNameCount` returns a `long`. Development stores written before have to be
  exported and imported (FMT-502).
