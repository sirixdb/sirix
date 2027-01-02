---
section: Fixed
---
- **Functions over stored items.** `sdb:path`, `sdb:select-parent`, `sdb:child-count`, `sdb:descendant-count`,
  `sdb:hash` and `sdb:level-order` answer for the item they are given, whichever item was read before. `sdb:path`
  gives every array element its path: `/[0]` for the first element of a root array, `/[]` for that array itself and
  `/t/[4]/[]` for an array at `t[4]` (before `/t/[]/[4]`). An index scan or `sdb:level-order` bound to a variable
  gives its items each time it is used.
